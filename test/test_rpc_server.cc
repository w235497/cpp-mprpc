// 回环 TCP 回归测试。Release 下同样运行带副作用的断言。
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "rpc_server.h"
#include "controller.h"
#include "mprpc_channel.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <dirent.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <cerrno>
#include <map>
#include <string>
#include <thread>
#include <stdexcept>

namespace
{
    using namespace mprpc;
    using namespace std::chrono_literals;

    // 给慢请求装一个可控开关。主线程确认它开始后再投递快请求。
    class TestService : public demo::UserServiceRpc
    {
    public:
        std::promise<void> started;
        std::promise<void> release;
        std::atomic<bool> second_started{false};

        void Login(google::protobuf::RpcController*, const demo::LoginRequest* request,
                   demo::LoginResponse* response, google::protobuf::Closure* done) override
        {
            const auto& name = request->name();
            if (name == "Slow1111")
            {
                started.set_value();
                release.get_future().wait();
            }
            if (name == "Fast2222")
                second_started = true;
            if (name == "Throw")
                throw std::runtime_error("intentional test exception");
            response->mutable_result()->set_errmsg(name);
            response->set_success(true);
            done->Run();
        }
    };

    // 比较 fd 编号及其目标，跳过 .、.. 和本次 opendir 自己打开的目录。
    using Snapshot = std::map<int, std::string>;
    Snapshot OpenFds()
    {
        DIR* dir = ::opendir("/proc/self/fd");
        assert(dir);
        Snapshot result;
        for (;;)
        {
            errno = 0;
            auto* entry = ::readdir(dir);
            if (!entry)
            {
                assert(errno == 0);
                break;
            }
            if (entry->d_name[0] == '.') continue;
            const int fd = std::stoi(entry->d_name);
            if (fd == ::dirfd(dir)) continue;
            char target[4096];
            const auto n = ::readlinkat(::dirfd(dir), entry->d_name, target, sizeof(target));
            if (n < 0 && errno == ENOENT) continue; // 对端的 fd 可能刚被 I/O 线程关闭。
            assert(n >= 0 && static_cast<std::size_t>(n) < sizeof(target));
            result.emplace(fd, std::string(target, n));
        }
        ::closedir(dir);
        return result;
    }

    // 客户端先关闭，给 epoll 线程一点时间处理 EOF，正常回收后立即返回。
    void ExpectFds(const Snapshot& expected)
    {
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        for (;;)
        {
            const auto current = OpenFds();
            if (current == expected) return;
            if (std::chrono::steady_clock::now() >= deadline)
            {
                for (const auto& [fd, target] : current)
                    std::cerr << "fd=" << fd << " -> " << target << '\n';
                assert(false && "fd snapshot did not return to baseline");
            }
            std::this_thread::sleep_for(1ms);
        }
    }

    std::string Request(const std::string& tag)
    {
        demo::LoginRequest req;
        req.set_name(tag);
        req.set_pwd("123456");
        return Codec::Encode("UserServiceRpc", "Login", req.SerializeAsString());
    }

    Socket Connect(std::uint16_t port)
    {
        Socket client = Socket::CreateTcp();
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);
        assert(::connect(client.Fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
        timeval timeout{4, 0};
        assert(::setsockopt(client.Fd(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
        return client;
    }

    void Send(int fd, const std::string& data)
    {
        std::size_t offset = 0;
        while (offset < data.size())
        {
            auto n = ::send(fd, data.data() + offset, data.size() - offset, MSG_NOSIGNAL);
            assert(n > 0);
            offset += static_cast<std::size_t>(n);
        }
    }

    void Expect(int fd, const std::string& tag)
    {
        std::uint32_t net_len = 0;
        assert(::recv(fd, &net_len, sizeof(net_len), MSG_WAITALL) == sizeof(net_len));
        auto size = ntohl(net_len);
        assert(size > 0 && size < 1024 * 1024);
        std::string body(size, '\0');
        assert(::recv(fd, body.data(), size, MSG_WAITALL) == static_cast<ssize_t>(size));
        demo::LoginResponse response;
        assert(response.ParseFromString(body));
        assert(response.success() && response.result().errmsg() == tag);
    }

    void ExpectEof(int fd)
    {
        char ch;
        assert(::recv(fd, &ch, 1, 0) == 0);
    }

    void TestPool()
    {
        std::promise<void> started, release;
        std::string order;
        {
            WorkerPool pool(1, 2);
            assert(!pool.TrySubmit({}));
            assert(pool.TrySubmit([&] {
                started.set_value();
                release.get_future().wait();
                order += 'A';
            }));
            assert(started.get_future().wait_for(2s) == std::future_status::ready);
            assert(pool.TrySubmit([&] { order += 'B'; }));
            assert(pool.TrySubmit([&] { order += 'C'; }));
            assert(!pool.TrySubmit([] {}));
            release.set_value();
        }
        assert(order == "ABC");
        std::cout << "[PASS] bounded queue and join\n";
    }

    void TestInit()
    {
        RpcProvider provider;
        const auto before = OpenFds();
        for (int i = 0; i < 20; ++i)
        {
            RpcServer server(provider, i % 2, (i + 1) % 2);
            try
            {
                server.Init("127.0.0.1", 0);
                assert(false);
            }
            catch (const std::invalid_argument&) {}
            assert(OpenFds() == before);
        }
        std::cout << "[PASS] invalid initialization, fd count unchanged\n";
    }

    void TestFdLifecycle()
    {
        const auto base = OpenFds();
        TestService service;
        RpcProvider provider;
        provider.NotifyService(&service);
        std::cout << "round,base,init,login,reuse,disconnected,stopped,destroyed\n";
        for (int round = 1; round <= 100; ++round)
        {
            std::cout << round << ',' << base.size();
            {
                RpcServer server(provider, 2);
                assert(server.Init("127.0.0.1", 0));
                const auto idle = OpenFds();
                assert(idle.size() == base.size() + 3); // listen、epoll、eventfd
                std::cout << ',' << idle.size();
                std::thread loop(&RpcServer::Run, &server);
                {
                    MprpcChannel channel("127.0.0.1", server.LocalPort());
                    demo::UserServiceRpc_Stub stub(&channel);
                    MprpcController ctl;
                    demo::LoginRequest req;
                    demo::LoginResponse resp;
                    req.set_name("weisihao");
                    req.set_pwd("123456");
                    auto login = [&] {
                        stub.Login(&ctl, &req, &resp, nullptr);
                        assert(!ctl.Failed() && resp.success() && resp.result().errmsg() == req.name());
                    };
                    login();
                    const auto live = OpenFds();
                    assert(live.size() == idle.size() + 2); // 回环两端同属本进程
                    std::cout << ',' << live.size();
                    login();
                    const auto reused = OpenFds();
                    assert(reused == live); // 两端 socket 的 inode 也必须相同
                    std::cout << ',' << reused.size();
                }
                ExpectFds(idle);
                std::cout << ',' << idle.size();
                server.Stop();
                loop.join();
                const auto stopped = OpenFds();
                assert(stopped.size() == base.size() + 2); // epoll 和 eventfd 等析构关闭
                std::cout << ',' << stopped.size();
            }
            const auto after = OpenFds();
            assert(after == base);
            std::cout << ',' << after.size() << '\n';
        }
        std::cout << "[PASS] 100 cycles, 200 logins, fd snapshots restored\n";
    }

    void TestNetwork(bool stop_during_request)
    {
        TestService service;
        RpcProvider provider;
        provider.NotifyService(&service);
        RpcServer server(provider, 2, 2);
        assert(server.Init("127.0.0.1", 0));
        const auto port = server.LocalPort();
        assert(port != 0);
        std::thread loop(&RpcServer::Run, &server);
        Socket a = Connect(port);
        const auto slow = Request("Slow1111");
        assert(slow.size() == 51);
        if (stop_during_request)
        {
            Send(a.Fd(), slow);
            assert(service.started.get_future().wait_for(2s) == std::future_status::ready);
            server.Stop();
            service.release.set_value();
            Expect(a.Fd(), "Slow1111");
            ExpectEof(a.Fd());
            loop.join();
            std::cout << "[PASS] stop drains accepted request\n";
            return;
        }

        // A 的两个请求连发，随后半关闭。慢请求没有放行前，B 必须能收到响应。
        Send(a.Fd(), slow + Request("Fast2222"));
        assert(service.started.get_future().wait_for(2s) == std::future_status::ready);
        assert(::shutdown(a.Fd(), SHUT_WR) == 0);
        Socket b = Connect(port);
        Send(b.Fd(), Request("Other333"));
        Expect(b.Fd(), "Other333");
        assert(!service.second_started);
        pollfd check{a.Fd(), POLLIN, 0};
        assert(::poll(&check, 1, 0) == 0);
        service.release.set_value();
        Expect(a.Fd(), "Slow1111");
        Expect(a.Fd(), "Fast2222");
        ExpectEof(a.Fd());
        std::cout << "[PASS] concurrent clients, ordered pipeline, half-close\n";

        // 完整帧后粘半帧。第一份响应必须先回来，第二帧补齐后也不能卡住。
        const auto next = Request("Tail4444");
        Send(b.Fd(), Request("First555") + next.substr(0, 20));
        Expect(b.Fd(), "First555");
        Send(b.Fd(), next.substr(20));
        Expect(b.Fd(), "Tail4444");
        const std::string large(65536, 'z');
        Send(b.Fd(), Request(large));
        Expect(b.Fd(), large);
        std::string pipeline;
        for (int i = 0; i < 100; ++i)
            pipeline += Request(std::to_string(i));
        Send(b.Fd(), pipeline);
        for (int i = 0; i < 100; ++i)
            Expect(b.Fd(), std::to_string(i));
        std::cout << "[PASS] split frame, large frame, 100 ordered replies\n";

        // 让构建和回归测试都经过真实的 Channel。复用控制器，验证失败后能恢复。
        MprpcChannel channel("127.0.0.1", port);
        demo::UserServiceRpc_Stub stub(&channel);
        MprpcController ctl;
        demo::LoginRequest req;
        demo::LoginResponse resp;
        req.set_name("Throw");
        stub.Login(&ctl, &req, &resp, nullptr);
        assert(ctl.Failed() && ctl.ErrorText() == "read length after 0 bytes: peer closed");
        req.set_name("ChannelOK");
        stub.Login(&ctl, &req, &resp, nullptr);
        assert(!ctl.Failed() && resp.success() && resp.result().errmsg() == "ChannelOK");
        std::cout << "[PASS] channel reports EOF and recovers on next call\n";

        Socket bad = Connect(port);
        Send(bad.Fd(), Request("Throw"));
        ExpectEof(bad.Fd());
        Socket malformed = Connect(port);
        Send(malformed.Fd(), std::string(4, '\0'));
        ExpectEof(malformed.Fd());
        Send(b.Fd(), Request("StillOK"));
        Expect(b.Fd(), "StillOK");
        std::cout << "[PASS] exception and malformed input isolated\n";
        server.Stop();
        loop.join();
    }
}

int main(int argc, char** argv)
{
    if (argc == 2 && std::string(argv[1]) == "--fd-lifecycle")
    {
        TestFdLifecycle();
        return 0;
    }
    assert(argc == 1);
    TestPool();
    TestInit();
    const auto before = OpenFds();
    TestNetwork(false);
    TestNetwork(true);
    assert(before == OpenFds());
    std::cout << "[PASS] server teardown, fd count unchanged\n";
}
