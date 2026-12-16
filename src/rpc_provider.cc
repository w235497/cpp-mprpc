#include "rpc_provider.h"
#include "controller.h"
#include <google/protobuf/message.h>
#include <arpa/inet.h>
#include <functional>
#include <iostream>
#include <memory>

/*
===================== 去程：请求帧（客户端 -> 服务端，4 段）=====================
下标:   [ 0 .. 3 ]        [ 4 .. 7 ]         [ 8 .. 29 ]              [ 30 .. 39 ]
大小:      4 字节            4 字节             22 字节                   10 字节
内容:   total_len=36      header_len=22      RpcHeader 二进制         args 二进制
指针:   buf.data()+0      buf.data()+4       buf.data()+8             buf.data()+8+22
        |<----- 4B ----->|<------------------- total_len = 36 ------------------------>|

===================== 回程：响应帧（服务端 -> 客户端，2 段）=====================
下标:   [ 0 .. 3 ]         [ 4 .. 17 ]
大小:      4 字节             14 字节
内容:   body_len=14(大端)   Response 二进制（如 LoginResponse: errcode=0, "login ok", success=true）
指针:   resp.data()+0      resp.data()+4
        |<----- 4B ------>|<------------- body_len = 14 -------------->|
        |<-------------------- resp_frame.size() = 18 ---------------->|
*/
namespace mprpc
{
    //匿名命名空间:里面定义的类只允许当前rpc_provider.cc文件内部使用，外部文件看不到他
    namespace
    {
        // 匿名命名空间：只在当前 rpc_provider.cc 文件内部可见，防止全局重名
        // 极简适配器：把 C++11 Lambda 包装成 Protobuf 要求的 Closure 回调对象
        class LambdaClosure : public google::protobuf::Closure
        {
        public:
            //防止隐式类型转换
            explicit LambdaClosure(std::function<void()> fn) : _fn(std::move(fn)) {}

            //重写父类虚函数Run(),以后业务代码调done->Run()就从这里跳进去
            void Run() override
            {
                if (_fn)//确保回调函数非空
                {
                    _fn();//真正执行传进来的Lambda函数体
                }
            }

        private:
            //保存一个无参数，无返回值的可调用对象，即下面塞进来的Lambda
            std::function<void()> _fn;
        };
    }

    void RpcProvider::NotifyService(google::protobuf::Service* service)
    {
        // 防止业务误传空指针
        if (service == nullptr)
        {
            return;
        }

        // 通过Protobuf反射拿到该服务的“产品说明书”
        const google::protobuf::ServiceDescriptor* service_desc = service->GetDescriptor();
        std::string service_name = service_desc->name(); // 例如 "UserServiceRpc"
        int method_cnt = service_desc->method_count();   // 该服务下共有几个 rpc 方法

        // 构造 ServiceInfo，把服务对象指针存起来
        ServiceInfo service_info;
        service_info.service = service;

        // 遍历该服务下的所有方法，逐个把 "方法名 -> 方法说明书指针" 登记进 method_map
        for (int i = 0; i < method_cnt; ++i)
        {
            const google::protobuf::MethodDescriptor* method_desc = service_desc->method(i);
            std::string method_name = method_desc->name(); // 例如 "Login"
            service_info.method_map.emplace(method_name, method_desc);
            std::cout << "[RpcProvider] 注册方法 " << service_name << "::" << method_name << std::endl;
        }

        // 把整个服务的路由信息存入总表 _service_map
        _service_map.emplace(service_name, std::move(service_info));
    }

    bool RpcProvider::HasMethod(const std::string& service_name, const std::string& method_name) const
    {
        auto sit = _service_map.find(service_name);
        if (sit == _service_map.end())
        {
            return false;
        }
        const auto& methods = sit->second.method_map;
        return methods.find(method_name) != methods.end();
    }

    //入口:传入拆包得到的frame，输出4B长度头的response_frame,和错误信息err_msg，只查路由表，不修改路由表
    bool RpcProvider::Dispatch(const RpcFrame& frame,
                               std::string& response_frame,
                               std::string& err_msg) const
    {
        //去外层哈希表服务名(如"UserServiceRpc")O(1)查找
        auto sit = _service_map.find(frame.service_name);
        if (sit == _service_map.end())
        {
            err_msg = "service not found: " + frame.service_name;
            return false;
        }

        //取出该服务对应的ServiceInfo(用const引用)
        const ServiceInfo& service_info = sit->second;
        //去内层哈希表按方法名(如"Login")查找
        auto mit = service_info.method_map.find(frame.method_name);
        if (mit == service_info.method_map.end())
        {
            err_msg = "method not found: " + frame.service_name + "::" + frame.method_name;
            return false;
        }

        //取出业务服务对象指针(实际指向UserService对象)
        google::protobuf::Service* service = service_info.service;

        //取出Login方法的只读说明书指针
        const google::protobuf::MethodDescriptor* method_desc = mit->second;

        //反射造请求对象:让service按method_desc说明书动态new出一个 LoginRequest，  立刻交给 unique_ptr 托管（函数不管从哪一行 return，都会自动 delete，0 内存泄漏）
        std::unique_ptr<google::protobuf::Message> request(
            service->GetRequestPrototype(method_desc).New());
        //反射响应构造对象:同理，动态 new 出一个空的 LoginResponse 给 unique_ptr 托管
        std::unique_ptr<google::protobuf::Message> response(
            service->GetResponsePrototype(method_desc).New());

        //把frame.args里的原始二进制字节反序列化填进request还原出name和pwd
        if (!request->ParseFromString(frame.args))
        {
            err_msg = "failed to parse request args";
            return false;
        }

        //标记业务函数到底有没有按规矩调用done->Run()
        bool done_called = false;
        //标记response序列化有没有成功
        bool serialize_ok = false;

        //构造回调对象done:[&] 表示按引用捕获当前栈里的局部变量（response、response_frame 等）
        LambdaClosure done([&]() {
            //证明回调真的触发了
            done_called = true;
            //把业务刚刚填好的response对象序列化成二进制字节串resp_bytes
            std::string resp_bytes;
            if (!response->SerializeToString(&resp_bytes))
            {
                return;
            }
            //算出响应字节长度，并用htonl转成4字节网络大端序
            uint32_t len = static_cast<uint32_t>(resp_bytes.size());
            uint32_t net_len = htonl(len);
            //清空输出字符串
            response_frame.clear();
            response_frame.reserve(sizeof(uint32_t) + len);
            response_frame.append(reinterpret_cast<const char*>(&net_len), sizeof(net_len));
            response_frame.append(resp_bytes);
            serialize_ok = true;
        });

        //准备本次调用的错误状态本
        MprpcController controller;
        service->CallMethod(method_desc, &controller, request.get(), response.get(), &done);

        if (controller.Failed())
        {
            err_msg = controller.ErrorText();
            return false;
        }
        if (!done_called || !serialize_ok)
        {
            err_msg = "service did not invoke done->Run() or serialize response failed";
            return false;
        }
        return true;
    }
}
