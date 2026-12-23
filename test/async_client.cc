#include "mprpc_channel.h"
#include "controller.h"
#include "user.pb.h"
#include <iostream>

int main()
{
    // 每次异步 RPC 独占这些对象。先声明它们，让它们比 Channel 活得更久。
    mprpc::MprpcController ctl;
    ctl.SetTimeoutMs(1500);
    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    demo::LoginResponse resp;
    mprpc::FutureDone done;
    auto ready = done.GetFuture();//取出与本次完成信号对应的 future

    mprpc::MprpcChannel channel("127.0.0.1",8000,4,64);//4 个线程，最多排队 64 个任务
    demo::UserServiceRpc_Stub stub(&channel);
    stub.Login(&ctl,&req,&resp,&done);//提交异步请求
    std::cout << "Login returned" << std::endl;//这里可以做其他独立工作

    ready.get();//完成通知到达后再读取控制器和响应
    if(ctl.Failed())
    {
        std::cerr << "RPC 失败 | " << ctl.ErrorText() << '\n';
        return 1;
    }
    std::cout << resp.result().errmsg() << '\n';
    return resp.success() ? 0 : 2;
}
