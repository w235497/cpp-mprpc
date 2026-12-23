#include "rpc_server.h"
#include "user.pb.h"
#include <exception>
#include <iostream>
#include <charconv>
#include <stdexcept>
#include <string_view>

//final:禁止其他类继续继承该类，UserService我们自己实现的业务类，demo::UserServiceRpc:protobuf自动生成的父类
class UserService final: public demo::UserServiceRpc//继续业务服务基类.
{
    public:
        void Login(google::protobuf::RpcController*,  //RPC控制器
                   const demo::LoginRequest* request,//客户端请求
                   demo::LoginResponse* response,//服务端响应
                   google::protobuf::Closure*done) override //完成回调
        {
            const bool ok = request->name() == "weisihao" &&request->pwd() == "123456";//检验账号
            auto* result = response->mutable_result();//获取嵌套结果对象指针
            result->set_errcode(ok ? 0 : 1);//设置业务错误码
            result->set_errmsg(ok ? "login ok": "invalid username or password");//结果信息
            response->set_success(ok);//填写登陆结果
            done->Run();//通知业务框架处理完成
        }
};


// 端口 0 由系统分配，方便压测独立启动服务端，不影响 8000 上的实例。
static unsigned ParseArg(std::string_view arg, unsigned low, unsigned high)
{
    unsigned value = 0;
    const auto end = arg.data() + arg.size();
    const auto result = std::from_chars(arg.data(),end,value);
    if(result.ec != std::errc{} || result.ptr != end || value < low || value > high)
        throw std::invalid_argument("invalid port or worker count");
    return value;
}

int main(int argc, char** argv)//整个RPC服务端程序入口
{
    try
    {
        if(argc > 3) throw std::invalid_argument("usage: user_server [port [workers]]");
        const auto port = argc > 1 ? ParseArg(argv[1],0,65535) : 8000;
        const auto workers = argc > 2 ? ParseArg(argv[2],1,64) : 4;
        UserService service;//创建真正的登记业务对象
        mprpc::RpcProvider provider;//创建业务分发器
        provider.NotifyService(&service);//注册业务服务
        mprpc::RpcServer server(provider,workers);//创建RPC网络服务器
        if(!server.Init("127.0.0.1",static_cast<std::uint16_t>(port)))
        {
            std::cerr << "初始化失败,请检查端口 " << port << std::endl;//输出失败原因提示
            return 1;
        }
        std::cout << "Listening on 127.0.0.1:" << server.LocalPort() << std::endl;//输出自动信息
        server.Run();//启动epoll事件循环
    }
    catch(const std::exception& e)//捕获标准异常
    {
        std::cerr << e.what() << std::endl;
        return 1;//异常退出
    }

    return 0;
}
