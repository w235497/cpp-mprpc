#include "connection_pool.h"
#include "controller.h"
#include "mprpc_channel.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <poll.h>
#include <chrono>
#include <future>
#include <iostream>
#include <string>

namespace
{
using namespace mprpc;
using namespace std::chrono_literals;

bool TestCapacity()
{
    ConnectionPool pool;
    using Lease = ConnectionPool::Lease;
    const auto end = IoClock::now() + 2s;
    Lease a(pool, end), b(pool, end), c(pool, end);
    std::future<bool> waiter;
    {
        Lease d(pool, end);
        if (!a.Acquired() || !b.Acquired() || !c.Acquired() || !d.Acquired())
            return false;

        // 四个名额已全部借出，第五次借用必须等到截止时间。
        const auto deadline = IoClock::now() + 40ms;
        Lease fifth(pool, deadline);
        if (fifth.Acquired() || IoClock::now() < deadline)
            return false;

        waiter = std::async(std::launch::async, [&pool, end] {
            Lease next(pool, end);
            return next.Acquired();
        });
        if (waiter.wait_for(10ms) != std::future_status::timeout)
            return false;
    } // d 归还名额，让等待线程继续执行。
    return waiter.get();
}

Socket AcceptOne(Socket& listener)
{
    pollfd pfd{listener.Fd(), POLLIN, 0};
    if (::poll(&pfd, 1, 2000) <= 0 || !(pfd.revents & POLLIN))
        return {};
    return listener.Accept();
}

bool Reply(int fd, const std::string& response)
{
    // 按长度字段读完整请求，避免依赖样例账号的字节数。
    const auto end = IoClock::now() + 2s;
    std::uint32_t net_len = 0;
    if (RecvExact(fd, &net_len, sizeof(net_len), end).status != IoStatus::kOk)
        return false;
    const auto len = ntohl(net_len);
    if (len < 4 || len > 4096)
        return false;
    std::string request(len, '\0');
    return RecvExact(fd, request.data(), len, end).status == IoStatus::kOk
        && SendAll(fd, response, end).status == IoStatus::kOk;
}

std::string LoginReply(bool success)
{
    demo::LoginResponse response;
    response.set_success(success);
    response.mutable_result()->set_errcode(success ? 0 : 1);
    const auto body = response.SerializeAsString();
    const auto length = htonl(static_cast<std::uint32_t>(body.size()));
    return std::string(reinterpret_cast<const char*>(&length), sizeof(length)) + body;
}

bool Serve(Socket& listener)
{
    // 第一条连接只返回 14 字节正文中的前 6 字节，然后断开。
    auto first = AcceptOne(listener);
    if (!first.Valid() || !Reply(first.Fd(), std::string("\0\0\0\x0e", 4) + "123456"))
        return false;
    first.Close();

    // 第二条连接先返回业务失败，再返回成功。两次请求必须使用同一条连接。
    auto second = AcceptOne(listener);
    return second.Valid() && Reply(second.Fd(), LoginReply(false))
                          && Reply(second.Fd(), LoginReply(true));
}

bool TestChannelReuse()
{
    auto listener = Socket::CreateTcp();
    if (!listener.BindAndListen("127.0.0.1", 0))
        return false;
    sockaddr_in addr{};
    socklen_t size = sizeof(addr);
    if (::getsockname(listener.Fd(), reinterpret_cast<sockaddr*>(&addr), &size) != 0)
        return false;

    auto server = std::async(std::launch::async, [&listener] { return Serve(listener); });
    MprpcChannel channel("127.0.0.1", ntohs(addr.sin_port));
    demo::UserServiceRpc_Stub stub(&channel);
    MprpcController ctl;
    ctl.SetTimeoutMs(1000);
    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    demo::LoginResponse resp;
    auto login = [&] { stub.Login(&ctl, &req, &resp, nullptr); };

    login();
    if (!ctl.Failed() || ctl.ErrorText() != "read body after 6 bytes: peer closed")
        return false;
    login();
    if (ctl.Failed() || resp.success() || resp.result().errcode() != 1)
        return false;
    login();
    return !ctl.Failed() && resp.success() && server.get();
}
}

int main()
{
    const bool capacity = TestCapacity();
    const bool reuse = TestChannelReuse();
    std::cout << "pool capacity and wakeup: " << capacity
              << "\ndiscard and reuse: " << reuse << '\n';
    return capacity && reuse ? 0 : 1;
}
