// 本测试在 assert 中执行编解码和分发，Release 构建也必须保留这些调用。
#ifdef NDEBUG
#undef NDEBUG
#endif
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
                //设置顶层布尔字段success = false，表示登录被拒绝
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
        // 打印通过提示
        std::cout << "[PASS] 场景 1 正确登录: " << resp.result().errmsg() << "\n";
    }

    // 场景 2 逻辑与场景 1 完全对称，只是把密码改成 "wrong"，
    //              验证最终断言 resp.success() == false && resp.result().errcode() == 1
    {
        // 1. 单独创建请求，避免沿用场景 1 的对象和结果。
        demo::LoginRequest req;
        // 2. 保持用户名正确，只改变密码，隔离失败原因。
        req.set_name("weisihao");
        // 3. 使用测试用的错误密码，命中 Login 的失败分支。
        req.set_pwd("wrong");
        // 4. args 保存序列化后的二进制参数。
        std::string args;
        // 5. 验证参数能正常编码，排除序列化失败。
        assert(req.SerializeToString(&args));
        // 6. 与正确登录使用相同的服务名、方法名和帧格式。
        std::string wire = Codec::Encode("UserServiceRpc", "Login", args);
        // 7. frame 接收拆包得到的服务名、方法名和参数。
        RpcFrame frame;
        // 8. 密码错不影响协议格式，拆包仍应成功。
        assert(Codec::Decode(wire, frame) == DecodeStatus::kOk);
        // 9. 分开存放 RPC 响应帧和框架错误。
        std::string resp_frame, err_msg;
        // 10. RPC 应正常完成，不能把分发失败当作密码错误。
        assert(provider.Dispatch(frame, resp_frame, err_msg));
        // 11. 模拟客户端，校验长度并还原响应对象。
        demo::LoginResponse resp = UnpackLoginResponse(resp_frame);
        // 12. 确认业务拒绝登录，且返回约定的错误码 1。
        assert(!resp.success() && resp.result().errcode() == 1);
        // 13. 确认失败原因也通过响应帧传回了客户端。
        assert(resp.result().errmsg() == "invalid username or password");
        // 14. 所有检查通过后，才输出这个场景的通过提示。
        std::cout << "[PASS] 场景 2 错误密码: " << resp.result().errmsg() << "\n";
    }

    // 场景 3：用 C++11 聚合初始化直接造一个方法名乱填的 RpcFrame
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
