#include "mprpc_channel.h"
#include "client_io.h"
#include "codec.h"
#include "controller.h"
#include "socket.h"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <system_error>
#include <algorithm>
#include <thread>
#include <utility>


namespace mprpc
{
    namespace //匿名命名空间，限制辅助函数的可见范围
    {
        std::string IoError(const std::string& stage,IoResult r,bool& transient)//生成具体网络错误信息,stage就是当前处于什么阶段,向调用者返回错误是否属于暂时性故障
        {
            transient = r.status == IoStatus::kTimeout//网络收发超时
                || r.status == IoStatus::kPeerClosed//对端提前关闭
                || (r.status == IoStatus::kError//系统调用发生错误
                && (r.sys_errno == ECONNRESET//连接被重置
                || r.sys_errno == EPIPE //连接已经断开
                || r.sys_errno == ETIMEDOUT));//系统报告超时

            const auto prefix = stage + " after " + std::to_string(r.transferred) + " bytes: ";//拼接错误阶段和已传输字节数
            if(r.status == IoStatus::kTimeout)//判断是否发生超时
                return prefix + "timeout"; //返回超时错误信息
            if(r.status == IoStatus::kPeerClosed)//判断是否对端提前关闭
                return prefix + "peer closed";//返回对端关闭信息
            return prefix + std::generic_category().message(r.sys_errno);
        }

        //完成一次完整的 RPC 网络往返
        std::string Exchange(ConnectionPool& pool,const std::string& ip,std::uint16_t port, //目标服务器地址和端口
                             const google::protobuf::MethodDescriptor* method, //远程方法描述符
                             const google::protobuf::Message* request, //调用者传入的请求对象
                             google::protobuf::Message* response,Deadline end,//响应对象和统一截止时间
                             bool& transient)
        {
            //序列化和编码
            if(request->ByteSizeLong() > kMaxFrameSize)//提前检查请求参数大小
                return "request too large";//拒绝超大请求
            std::string args;//保存序列化后的业务参数
            if(!request->SerializeToString(&args))//将请求对象序列化成二进制字符串
                return "serialize request failed";//序列化失败
            const auto frame = Codec::Encode(method->service()->name(),method->name(),args);//编码完整RPC请求帧
            if(frame.size() > sizeof(std::uint32_t) + kMaxFrameSize)//检查完整的帧长度
                return "request frame too large";//拒绝超过协议限制的请求帧

            ConnectionPool::Lease lease(pool,end);//尝试借用一个连接名额
            if(!lease.Acquired())//检查是否借用成功
                return "pool timeout";//等待连接超时

            Socket& sock = lease.Get();//取得当前独占Socket到引用

            if(!sock.Valid())//尚未建立连接，需要创建
            {
                //创建Socket并且连接
                sock = Socket::CreateTcp();//创意一个由RAII管理的TCP Socket
                if(!sock.Valid() || !sock.SetNonBlocking()) // 检查创建结果并设置非阻塞
                    return std::generic_category().message(errno); //返回具体系统错误

                const int err = ConnectUntil(sock.Fd(),ip,port,end); //在统一截止时间内建立连接

                if(err != 0) // 判断连接是否失败
                {
                    transient = err == ECONNREFUSED //服务端暂时拒绝连接
                        || err == ETIMEDOUT //建立连接超时
                        || err == ECONNRESET; //连接被重置

                    return err == ETIMEDOUT ? "connect timeout" : "connect: " + std::generic_category().message(err);//返回错误信息
                }
            }

            const int fd = sock.Fd();//新建和复用连接共用下面的收发流程
            //发送完整的51字节（本次登录示例，实际长度由 frame.size() 决定）
            auto r = SendAll(fd,frame,end);//在截止时间内完整的发送请求帧
            if(r.status != IoStatus::kOk)//判断是否全部发送成功
                return IoError("send",r,transient);//生成发送阶段的具体错误信息

            //接收长度的代码
            std::uint32_t net_len = 0;//用于保存服务器发来的4字节网络序长度
            r = RecvExact(fd,&net_len,sizeof(net_len),end);
            if(r.status != IoStatus::kOk)   //检查是否完整收到长度字段
                return IoError("read length",r,transient);//返回读取长度时候的错误信息
            const auto len = ntohl(net_len);//将网络字节序转换成主机字节序
            if(len > kMaxFrameSize)
                return "response too large";//拒绝过大的响应，防止异常内存分配

            //接收响应正文
            std::string body(len,'\0');//创建长度为len的可写二进制缓冲区
            r = RecvExact(fd,body.data(),body.size(),end);//完整接收响应正文
            if(r.status != IoStatus::kOk)//判断响应正文是否已经齐全
                return IoError("read body",r,transient);//返回接收响应正文时的错误信息
            if(!response->ParseFromString(body))//把二进制正文反序列化到响应对象
                return "parse response failed";//响应格式异常，反序列化失败
            lease.MarkReusable();//完整接收并成功解析后才能安全复用，即使业务登录失败
            return {};//返回空字符串，表示RPC通信和解析成功
        }//Exchange函数结束，Socket自动析构前由Lease归还连接或关闭坏连接
    }//匿名命名空间结束

    /*
                CallMethod()
                 │
    ┌────────────┴─────────────┐
    │                          │
    ├─ method ──────→ 服务名：UserServiceRpc
    │                 方法名：Login
    │
    ├─ controller ──→ timeout = 3000
    │                 failed = false
    │                 error = ""
    │
    ├─ request ─────→ name = "weiwei"
    │                 pwd  = "123456"
    │
    ├─ response ────→ success = false
    │                 等待服务器填充
    │
    └─ done ────────→ nullptr*/
    //它负责将业务层的一次函数调用，转换成一次真正的跨进程网络通信，并将服务器返回的结果交给业务层
    void MprpcChannel::CallMethod(const google::protobuf::MethodDescriptor* method,//RPC方法描述符
                                  google::protobuf::RpcController* controller,//本次调用的控制器
                                  const google::protobuf::Message* request,//只读请求对象
                                  google::protobuf::Message* response,//等待填充的响应对象
                                  google::protobuf::Closure* done)//可选完成回调
    {
        /*controller->Reset();//清空上一次调用的错误状态
        const auto* ctl = dynamic_cast<const MprpcController*>(controller);//尝试获取自定义控制器
        const int ms = ctl ? ctl->TimeoutMs() : 3000;//获取超时配置 默认3000ms
        const auto end = IoClock::now() + std::chrono::milliseconds(ms);//计算统一截止时间*/
        const auto* ctl = dynamic_cast<const MprpcController*>(controller);//取得自定义控制器
        const bool allowRetry = ctl && ctl->RetriesEnabled();//提前保存重试权限
        controller->Reset();//清空旧状态以及本次授权
        const int ms = ctl ? ctl->TimeoutMs() : 3000;//读取总超时时间
        const auto end = IoClock::now() + std::chrono::milliseconds(ms);//计算整个RPC截止时间
        // 复制参数指针和截止时间。调用者负责让请求、响应、控制器和回调存活到完成。
        auto task = [this,method,controller,request,response,done,allowRetry,end]()
        {
            try
            {
                const int retries = allowRetry ? 2 : 0;//最多额外重试2次
                auto delay = std::chrono::milliseconds(10);//初始退避10ms
                std::string error;//保存每次尝试的结果
                for(int i = 0; i <= retries; ++i)//第0次是首次调用，后面才是重试
                {
                    const auto now = IoClock::now();
                    if(now >= end)//即使休眠后被延迟调度，也不能超时再发请求
                    {
                        error = "rpc timeout";
                        break;
                    }

                    // 前两次各最多等待400ms，最后一次或未授权重试时使用全部剩余预算
                    const auto limit = i < retries
                        ? std::min(end, now + std::chrono::milliseconds(400)) : end;
                    bool transient = false;//每次尝试独立判断错误类型
                    //error = Exchange(_pool,_ip,_port,method,request,response,limit,transient);//完成一次同步RPC网络通信
                    auto node = _registry.Pick();
                    error = Exchange(
                            node->pool, // 使用该节点独立的连接池
                            node->ip,   //服务器IP
                            node->port, //服务器端口
                            method,     //远程方法描述符
                            request,    //请求对象
                            response,   //响应对象
                            limit,     //本次尝试截止时间
                            transient); // 输出暂时性错误状态
                    if(error.empty() || !transient || i == retries)//成功、不可重试或次数用尽
                        break;

                    // Exchange返回后Lease已析构，退避期间不占用连接池名额
                    const auto wake = IoClock::now() + delay;
                    if(wake >= end)//剩余时间不够退避，保留最后一次具体错误
                        break;
                    std::this_thread::sleep_until(wake);//等待下一次尝试
                    delay *= 2;//第一次等10ms，第二次等20ms
                }
                if(!error.empty())//判断本次通信是否失败
                    controller->SetFailed(error);//把错误原因记录到控制器
            }
            catch(...)
            {
                controller->SetFailed("client RPC task failed");//异常也要送达完成通知
            }
            if(done)//检查调用者是否传入完成回调
                done->Run();//在当前线程执行完成回调
        };

        if(!done || !_workers)//没有回调或未开启线程池，兼容原来的同步调用
        {
            task();
            return;
        }

        if(!_workers->TrySubmit(std::move(task)))//队列满或线程池已停止
        {
            controller->SetFailed("client queue full or stopped");
            done->Run();//没有 Worker 接手，提交线程负责通知，避免 future 永久等待
        }
    }
}
