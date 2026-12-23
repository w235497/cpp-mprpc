#include "client_io.h"
#include "controller.h"
#include "mprpc_channel.h"
#include "socket.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <chrono>
#include <iostream>
#include <initializer_list>
#include <string>
#include <thread>

using namespace mprpc; //直接使用框架中的类和函数
using namespace std::chrono_literals; //允许使用300ms,2s等时间字面量

bool ServeOnce(Socket& listener,const std::string& bytes,bool hold)//模拟第一次响应
{
    pollfd pfd{listener.Fd(),POLLIN,0};//监听新连接到达
    if(::poll(&pfd,1,2000) <= 0 || !(pfd.revents & POLLIN))//最多等待2秒
    {
        return false;//没收到正常连接请求
    }

    Socket peer = listener.Accept();//接收客户端连接
    if(!peer.Valid())//检查连接是否有效
        return false;//Accept失败
    const auto end = IoClock::now() + 2s;//限制模拟服务端的等待时间
    const int fd = peer.Fd();//取得通信Socket的fd
    char request[51];//接收本次固定登陆请求
    if(RecvExact(fd,request,sizeof(request),end).status != IoStatus::kOk)//收齐固定的 51 字节登录请求
        return false;//接收请求失败
    if(SendAll(fd,bytes,end).status != IoStatus::kOk)//发送预先构造的响应部分
        return false;//模拟响应发送失败
    if(!hold)//检查是否要制造断连
        return ::shutdown(fd,SHUT_WR) == 0;//关闭发送方
    char ch;//准备观察客户端是否关闭连接
    return RecvExact(fd,&ch,1,end).status == IoStatus::kPeerClosed;//等待客户端超时后主动关闭
}

bool RunCase(const std::string& bytes,bool hold,const std::string& expected)//运行一个测试用例
{
    Socket listener = Socket::CreateTcp();//创建监听Socket
    if(!listener.BindAndListen("127.0.0.1",0))//绑定系统分配的临时端口
        return false;//监听失败
    sockaddr_in addr{};//保存实际绑定的地址信息
    socklen_t size = sizeof(addr);//设置地址缓冲区大小
    if(::getsockname(listener.Fd(),reinterpret_cast<sockaddr*>(&addr),&size) !=0)//查询实际端口
        return false;//地址查询失败
    MprpcChannel channel("127.0.0.1",ntohs(addr.sin_port));//创建真是客户端通道
    demo::UserServiceRpc_Stub stub(&channel);//创建客户端代理
    MprpcController ctl;//创建控制器
    ctl.SetTimeoutMs(300);//设置客户端超时300ms
    demo::LoginRequest req;//创建登陆请求
    req.set_name("weisihao");//固定用户名
    req.set_pwd("123456");//固定密码
    demo::LoginResponse resp;//创建响应对象
    bool server_ok = false;//记录模拟服务端是否按预期执行
    std::thread server([&]{server_ok = ServeOnce(listener,bytes,hold);});//启动服务端线程
    const auto start = IoClock::now();//记录调用开始时间
    stub.Login(&ctl,&req,&resp,nullptr);//发起真实同步RPC调用
    const auto elapsed = IoClock::now() - start;//计算实际RPC耗时
    server.join();//等待服务端线程退出
    const bool time_ok = !hold || (elapsed >= 300ms && elapsed < 1500ms);//检查超时时间
    const bool ok = server_ok && ctl.Failed() && ctl.ErrorText() == expected && time_ok;//综合判断结果
    std::cout << (ok ? "[PASS] " : "[FAIL] ") << ctl.ErrorText()
              << " | " << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count() << " ms\n";//输出实际耗时
    return ok;//返回本次测试结果

}

// 每个步骤表示一次 TCP 请求。hold 为 true 时服务端等待客户端超时并关闭连接。
struct ReplyStep
{
    std::string bytes;
    bool hold = false;
};

struct CountDone final : google::protobuf::Closure
{
    int calls = 0;
    void Run() override { ++calls; }
};

bool RunRetryCase(const char* name, std::initializer_list<ReplyStep> steps,
                  const std::string& expectedError, bool loginOk, int timeoutMs = 1500)
{
    Socket listener = Socket::CreateTcp();
    if(!listener.BindAndListen("127.0.0.1",0))
        return false;
    sockaddr_in addr{};
    socklen_t size = sizeof(addr);
    if(::getsockname(listener.Fd(),reinterpret_cast<sockaddr*>(&addr),&size) != 0)
        return false;

    MprpcChannel channel("127.0.0.1",ntohs(addr.sin_port));
    demo::UserServiceRpc_Stub stub(&channel);
    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    demo::LoginResponse resp;
    MprpcController ctl;
    ctl.SetTimeoutMs(timeoutMs);
    ctl.EnableRetriesForNextIdempotentCall();
    CountDone done;
    bool serverOk = true;
    std::thread server([&] {
        for(const auto& step : steps)
        {
            if(!ServeOnce(listener,step.bytes,step.hold))
            {
                serverOk = false;
                break;
            }
        }
    });

    const auto start = IoClock::now();
    stub.Login(&ctl,&req,&resp,&done);
    const auto elapsed = IoClock::now() - start;
    server.join();
    // 少发一次会让 ServeOnce 超时，多发一次则监听队列还会有待接收的连接。
    pollfd pending{listener.Fd(),POLLIN,0};
    // 三次尝试至少包含 10ms 和 20ms 两次退避。
    const bool waited = steps.size() != 3 || elapsed >= 30ms;
    const bool ok = serverOk && waited && ::poll(&pending,1,0) == 0
        && !ctl.RetriesEnabled() && ctl.TimeoutMs() == timeoutMs && done.calls == 1
        && ctl.Failed() == !expectedError.empty() && ctl.ErrorText() == expectedError
        && (ctl.Failed() || (resp.success() == loginOk && resp.result().errcode() == (loginOk ? 0 : 1)));
    std::cout << (ok ? "[PASS] " : "[FAIL] ") << name << " | done=" << done.calls
              << " | " << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count() << " ms\n";
    return ok;
}

int main() // 72：异常测试程序入口
{
    const std::string header("\x00\x00\x00\x0e", 4); // 74：构造4字节网络序长度14
    const std::string partial = header + "\x0a\x0a\x12\x08lo"; // 75：长度字段加前6字节正文
    bool ok = RunCase(header.substr(0, 2), false, "read length after 2 bytes: peer closed"); // 76：长度字段断连
    ok &= RunCase(partial, false, "read body after 6 bytes: peer closed"); // 77：正文断连
    ok &= RunCase("", true, "read length after 0 bytes: timeout"); // 78：长度字段超时
    ok &= RunCase(partial, true, "read body after 6 bytes: timeout"); // 79：正文超时
    // 4 字节网络序长度后跟 LoginResponse：success=true 或 result.errcode=1。
    const std::string success("\x00\x00\x00\x02\x10\x01",6);
    const std::string denied("\x00\x00\x00\x04\x0a\x02\x08\x01",8);
    const std::string malformed("\x00\x00\x00\x01\xff",5);
    ok &= RunRetryCase("timeout then success", {{"",true},{success}}, "", true);
    ok &= RunRetryCase("three disconnects", {{""},{""},{""}}, "read length after 0 bytes: peer closed", false);
    ok &= RunRetryCase("shared deadline", {{"",true},{"",true}}, "read length after 0 bytes: timeout", false, 600);
    ok &= RunRetryCase("business failure", {{denied}}, "", false);
    ok &= RunRetryCase("malformed after disconnect", {{""},{malformed}}, "parse response failed", false);
    return ok ? 0 : 1; // 80：全部测试通过时返回0
}
