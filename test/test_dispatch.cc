#include "codec.h"
#include "rpc_provider.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <cassert>
#include <cstring>
#include <iostream>
#include <string>

using namespace mprpc;

//业务服务实现类：继承protoc生存的demo::UserServiceRpc，重写真正的登陆逻辑
class UserService: public demo::UserServiceRpc//定义真正的业务类 UserService，公开继承 protoc 自动生成的服务端基类
{
    public:
        //重写虚函数Login
        void Login(google::protobuf::RpcController*,const demo::LoginRequest* request,
            demo::LoginResponse* response,google::protobuf::Closure* done) override
        {
            std::string name = request->name();//取出用户名
            std::string pwd = request->pwd();//取出密码
            //打印一行日志
            std::cout << "[UserService::Login] 收到业务请求 name=" << name << ", pwd=" << pwd << "\n";
            //模拟真实登陆校验：账号必须是"weisihao
            if(name == "weisihao" && pwd == "123456")
            {
                //mutable_result返回嵌套子对象ResultCode*指针，设置错误码0（成功）
                response->mutable_result()->set_errcode(0);
                //设置提示文本"login ok
                response->mutable_result()->set_errmsg("login ok");
                //设置顶层布尔字段success = true
                response->set_success(true);
            }
            else
            {
                //校验不通过：错误码设1
                response->mutable_result()->set_errcode(1);
                //写入错误提示
                response->mutable_result()->set_errmsg("invalid username or password");
                //设置顶层布尔字段success = true
                response->set_success(false);
            }

            // 关键动作：按铃！立刻跳回Dispatch 里的 Lambda，
            // 把刚才填好的 response 序列化并加上 4B 大端长度头写进 response_frame
            done->Run();
        }
};

//模拟客户端收到的服务端回传的[4B大端长度][Response二进制]后，还原成LoginResponse对象
demo::LoginResponse UnpackLoginResponse(const std::string& resp_frame)
{
    //断言收到的响应至少有4字节
    assert(resp_frame.size() >= sizeof(uint32_t));
    //定义4字节无符号变量接网络大端长度
    uint32_t net_len = 0;
    //用memcpy安全拷贝前4字节(防未对齐UB)
    std::memcpy(&net_len,resp_frame.data(),sizeof(uint32_t));
    //ntohl把网络大端传回本机小端，得到后面Response二进制的精确字节数body_len
    uint32_t body_len = ntohl(net_len);
    //断言总长度严格等于4(长度头) + body_len(正文)
    assert(resp_frame.size() == sizeof(uint32_t) + body_len);

    //准备空的LoginResponse对象用来接反序列化结果
    demo::LoginResponse resp;
    //跳过前4字节长度头(resp_frame.data() + 4),原地反序列化body_len字节进resp
    assert(resp.ParseFromArray(resp_frame.data() + sizeof(uint32_t), static_cast<int>(body_len)));
    //返回还原号的业务响应对象
    return resp;
}


int main()
{
    //创建业务服务对象
    UserService user_service;
    //创建框架前台总管 RpcProvider
    RpcProvider provider;

    //把UserService登记进_service_map双层哈希路由表
    provider.NotifyService(&user_service);
    //验证路由表里确实已经登记了UserServiceRpc::Login
    assert(provider.HasMethod("UserServiceRpc","Login"));

    //隔离场景1的局部变量
    {
        //模拟客户端填好正确的账号和密码
        demo::LoginRequest req;
        req.set_name("weisihao");
        req.set_pwd("123456");
        //序列化成二进制args(客户端发包前动作)
        std::string args;
        assert(req.SerializeToString(&args));
        //Codec::Encode打包成[4B总长][4B头长][header][Args]二进制帧wire
        std::string wire = Codec::Encode("UserServiceRpc","Login",args);
        //CodeC::Decode从wire里安全拆出RpcFrame
        RpcFrame frame;
        assert(Codec::Decode(wire,frame) == DecodeStatus::kOk);
        //交给RpcProvider::Dispatch反射调进UserService::Login()，产出resp_frame
        std::string resp_frame,err_msg;
        assert(provider.Dispatch(frame, resp_frame, err_msg));
        //解包响应并断言:登陆必须成功（true）,且错误码必须为0
        demo::LoginResponse resp = UnpackLoginResponse(resp_frame);
        assert(resp.success() == true && resp.result().errcode() == 0);
        // [第82行] 打印通过提示
        std::cout << "[PASS] 场景 1 正确登录: " << resp.result().errmsg() << "\n";
    }

    // [第86-100行] 场景 2 逻辑与场景 1 完全对称，只是把密码改成 "wrong"，
    //              验证最终断言 resp.success() == false && resp.result().errcode() == 1

    // [第103-108行] 场景 3：用 C++11 聚合初始化直接造一个方法名乱填的 RpcFrame
    {
        RpcFrame bad_frame{"UserServiceRpc", "NoSuchMethod", ""};
        std::string resp_frame, err_msg;
        // 断言 Dispatch 必须返回 false（精准拦截不存在的方法，不能崩溃）
        assert(!provider.Dispatch(bad_frame, resp_frame, err_msg));
        std::cout << "[PASS] 场景 3 拦截未知方法: " << err_msg << "\n";
    }

    std::cout << "=== 里程碑 (第 1-8 关）离线全链路反射调用全部通过! ===\n";
    return 0;

}
