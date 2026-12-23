#include "controller.h"
#include "mprpc_channel.h"
#include "rpc_server.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using namespace mprpc;

// 让两个服务端在响应中分别写回 A 或 B，直接验证实际收到请求的节点。
class TaggedService final : public demo::UserServiceRpc {
    const std::string tag;
public:
    explicit TaggedService(std::string name) : tag(std::move(name)) {}
    void Login(google::protobuf::RpcController*, const demo::LoginRequest*,
               demo::LoginResponse* out, google::protobuf::Closure* done) override {
        out->set_success(true);
        out->mutable_result()->set_errmsg(tag);
        done->Run();
    }
};

struct Server {
    TaggedService service;
    RpcProvider provider;
    RpcServer server{provider};
    std::thread io;

    explicit Server(const char* tag) : service(tag) {
        provider.NotifyService(&service);
        // 端口 0 让 Linux 选空闲端口，避免和正在运行的演示程序冲突。
        if (!server.Init("127.0.0.1", 0)) throw std::runtime_error("server init failed");
        io = std::thread([this] { server.Run(); });
    }
    ~Server() {
        server.Stop();
        io.join();
    }
};

void check(bool ok, const char* reason) {
    if (!ok) throw std::runtime_error(reason);
}
} // namespace

int main() try {
    Server a("A"), b("B");
    const std::string ip = "127.0.0.1";
    Endpoint A{ip, a.server.LocalPort()}, B{ip, b.server.LocalPort()};
    std::cout << "A=" << A.second << " B=" << B.second << '\n';
    MprpcChannel channel(ip, A.second);
    demo::UserServiceRpc_Stub stub(&channel);
    auto login = [&] {
        demo::LoginRequest req;
        req.set_name("weisihao");
        req.set_pwd("123456");
        MprpcController ctl;
        demo::LoginResponse resp;
        stub.Login(&ctl, &req, &resp, nullptr);
        if (ctl.Failed()) throw std::runtime_error(ctl.ErrorText());
        check(resp.success(), "Login failed");
        return resp.result().errmsg();
    };
    check(channel.UpdateNodes({A,B,A}), "valid list rejected");
    std::string order;
    for (int i=0; i<4; ++i) order += login();
    check(order=="ABAB", "round robin or dedup failed");
    std::cout << "round robin: " << order << '\n';

    check(!channel.UpdateNodes({}), "accepted empty list");
    check(!channel.UpdateNodes({B,{"bad-ip",8000}}), "accepted invalid IP");
    check(!channel.UpdateNodes({{ip+'\0'+"suffix",A.second}}), "accepted embedded NUL");
    check(!channel.UpdateNodes({{ip,0}}), "accepted port zero");
    check(login()=="A" && login()=="B", "lost cached list");
    std::cout << "cached list: AB\n";

    // 每次请求前都刷新同一列表，游标也应该继续推进。
    std::string refreshed;
    for (int i=0; i<4; ++i) {
        check(channel.UpdateNodes({A,B}), "same update failed");
        refreshed += login();
    }
    check(refreshed=="ABAB", "unchanged list reset round robin");
    std::cout << "repeated refresh: " << refreshed << '\n';

    check(channel.UpdateNodes({A,B}, Policy::Random), "random update failed");
    int countA = 0;
    for (int i=0; i<100; ++i) {
        auto tag = login();
        check(tag=="A" || tag=="B", "unexpected node");
        countA += (tag=="A");
    }
    std::cout << "random: A=" << countA << " B=" << 100-countA << '\n';
    check(channel.UpdateNodes({B}) && login()=="B", "remove A failed");

    // 绑定但不监听，让第一个地址稳定返回 ECONNREFUSED。只有授权重试的请求才会改选 B。
    Socket offline = Socket::CreateTcp();
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t length = sizeof(addr);
    check(::bind(offline.Fd(), reinterpret_cast<sockaddr*>(&addr), length)==0, "bind failed");
    check(::getsockname(offline.Fd(), reinterpret_cast<sockaddr*>(&addr), &length)==0, "getsockname failed");
    Endpoint down{ip, ntohs(addr.sin_port)};
    check(channel.UpdateNodes({down,B}), "unable to install retry list");
    MprpcController ctl;
    demo::LoginRequest req;
    demo::LoginResponse resp;
    ctl.EnableRetriesForNextIdempotentCall();
    stub.Login(&ctl, &req, &resp, nullptr);
    check(!ctl.Failed() && resp.success() && resp.result().errmsg()=="B", "retry missed B");
    stub.Login(&ctl, &req, &resp, nullptr);
    check(ctl.Failed(), "retried without authorization");
    std::cout << "retry: refused -> B; next call without authorization failed as expected\n";

    // 刷新时旧请求仍持有 A 的引用，B 则继续复用原来的池。
    bool invalidRejected = false;
    try { Registry invalid(ip, 0); }
    catch (const std::invalid_argument&) { invalidRejected = true; }
    check(invalidRejected, "invalid initial endpoint accepted");
    Registry registry(ip, A.second);
    auto holdA = registry.Pick();
    check(registry.Update({A,B}, Policy::RoundRobin), "update failed");
    check(registry.Pick()==holdA, "A pool replaced");
    auto holdB = registry.Pick();
    check(registry.Update({B}, Policy::RoundRobin), "remove A failed");
    check(registry.Pick()==holdB && holdA->port==A.second, "node lifetime failed");
    std::cout << "node reuse and removal: PASS\n";
    return 0;
} catch (const std::exception& e) {
    std::cerr << "FAIL: " << e.what() << '\n';
    return 1;
}
