#include "controller.h"
#include "mprpc_channel.h"
#include "rpc_server.h"
#include "user.pb.h"
#include <array>
#include <chrono>
#include <condition_variable>
#include <future>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>

namespace
{
using namespace mprpc;
using namespace std::chrono_literals;

// 测试线程主动放行响应，避免通过“跑得快”推断并发。
class GateService final : public demo::UserServiceRpc
{
    std::mutex mutex;
    std::condition_variable changed;
    int arrived = 0;
    bool released = false;
public:
    void Login(google::protobuf::RpcController*, const demo::LoginRequest* req,
               demo::LoginResponse* resp, google::protobuf::Closure* done) override
    {
        std::unique_lock<std::mutex> lock(mutex);
        ++arrived;
        changed.notify_all();
        const bool ok = changed.wait_for(lock, 4s, [this] { return released; });
        lock.unlock();
        resp->set_success(ok);
        resp->mutable_result()->set_errmsg(req->name());
        done->Run();
    }

    bool WaitFor(int count)
    {
        std::unique_lock<std::mutex> lock(mutex);
        return changed.wait_for(lock, 2s, [&] { return arrived >= count; });
    }

    int Release()
    {
        std::lock_guard<std::mutex> lock(mutex);
        released = true;
        changed.notify_all();
        return arrived;
    }
};

struct Call
{
    MprpcController ctl;
    demo::LoginRequest req;
    demo::LoginResponse resp;
    FutureDone done;
    std::future<void> ready = done.GetFuture();

    void Start(demo::UserServiceRpc_Stub& stub, const std::string& name, int ms = 3000)
    {
        ctl.SetTimeoutMs(ms);
        req.set_name(name);
        stub.Login(&ctl, &req, &resp, &done);
    }
};

bool FourInFlight(GateService& service, std::uint16_t port)
{
    std::array<Call,4> calls;
    MprpcChannel channel("127.0.0.1", port, 4, 64);
    demo::UserServiceRpc_Stub stub(&channel);
    for(std::size_t i = 0; i < calls.size(); ++i)
        calls[i].Start(stub, "user" + std::to_string(i));

    // 四次 Login 都已返回给主线程，服务端应收到四个请求，但没有一个完成。
    bool ok = service.WaitFor(4);
    for(auto& call : calls)
        ok &= call.ready.wait_for(0ms) == std::future_status::timeout;
    const int count = service.Release();
    for(auto& call : calls)
    {
        call.ready.get();
        ok &= !call.ctl.Failed() && call.resp.success()
           && call.resp.result().errmsg() == call.req.name();
    }
    std::cout << "requests before first reply=" << count << ", results matched=" << ok << '\n';
    return ok && count == 4;
}

bool QueueLimits(GateService& service, std::uint16_t port)
{
    Call first, queued, rejected;
    MprpcChannel channel("127.0.0.1", port, 1, 1);
    demo::UserServiceRpc_Stub stub(&channel);
    first.Start(stub, "first");
    bool ok = service.WaitFor(1);
    queued.Start(stub, "queued", 40);
    rejected.Start(stub, "rejected");
    ok &= rejected.ready.wait_for(0ms) == std::future_status::ready;

    // 第一条请求仍在等待响应，第二条请求在队列中耗尽预算。
    std::this_thread::sleep_for(60ms);
    ok &= service.Release() == 1;
    first.ready.get();
    queued.ready.get();
    rejected.ready.get();
    ok &= !first.ctl.Failed() && first.resp.success();
    ok &= queued.ctl.Failed() && queued.ctl.ErrorText() == "rpc timeout";
    ok &= rejected.ctl.Failed() && rejected.ctl.ErrorText() == "client queue full or stopped";
    std::cout << "queued=" << queued.ctl.ErrorText()
              << ", rejected=" << rejected.ctl.ErrorText() << '\n';
    return ok;
}

bool Run(bool (*test)(GateService&, std::uint16_t))
{
    GateService service;
    RpcProvider provider;
    provider.NotifyService(&service);
    RpcServer server(provider, 4);
    if(!server.Init("127.0.0.1", 0))
        return false;
    const auto port = server.LocalPort();
    std::thread io([&] { server.Run(); });
    const bool ok = test(service, port);
    server.Stop();
    io.join();
    return ok;
}
}

int main()
{
    return Run(FourInFlight) && Run(QueueLimits) ? 0 : 1;
}
