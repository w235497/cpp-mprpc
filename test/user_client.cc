#include "mprpc_channel.h"
#include "controller.h"
#include "user.pb.h"
#include <iostream>
#include <string>

int main()
{
    std::string name,pwd; //分别保存用户名和密码
    std::cout << "请输入测试用户名和密码,用空格分隔" << std::endl;
    if(!(std::cin >> name >> pwd))
    {
        std::cerr << "输入不完整"<<std::endl;
        return 3;
    }
    mprpc::MprpcChannel channel("127.0.0.1",8000);//保存服务器IP和端口
    demo::UserServiceRpc_Stub stub(&channel);//创建客户端代理并传入Channel地址
    mprpc::MprpcController ctl;//创建本次调用使用的控制器
    ctl.SetTimeoutMs(1500);//将本次RPC网络等待预算设置为1500ms
    demo::LoginRequest req;//创建登陆请求对象。
    req.set_name(name);//填写用户名
    req.set_pwd(pwd);//填写密码
    demo::LoginResponse resp;//创建接收服务器的响应对象
    ctl.EnableRetriesForNextIdempotentCall();//当前示例只检查账号密码，允许本次登录重试
    stub.Login(&ctl,&req,&resp,nullptr);//发起同步RPC调用
    if(ctl.Failed())
    {
        std::cerr <<"RPC 失败 | " << ctl.ErrorText() << std::endl;//打印具体失败原因
        return 1;//RPC失败时结束程序，不依赖响应内容
    }
    const auto& result =  resp.result();//只读响应内部的ResultCode对象
    std::cout << (resp.success() ? "登录成功" : "登录失败") << " | errcode=" << result.errcode() << " | " << result.errmsg()<<std::endl;//输出服务器返回的说明
    return resp.success() ? 0 : 2;//业务成功返回0，验证失败返回2
}
