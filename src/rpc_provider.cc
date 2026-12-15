#include "rpc_provider.h"
#include <iostream>

namespace mprpc
{
    void RpcProvider::NotifyService(google::protobuf::Service* service)
    {
        //防止业务误传空指针
        if(service == nullptr)
            return;

        //通过Protobuf反射拿到该服务的“产品说明书”
        const google::protobuf::ServiceDescriptor* service_desc = service->GetDescriptor();
        std::string service_name = service_desc->name();//例如"UserServiceRpc"
        int method_cnt = service_desc->method_count();//该服务下共有几个rpc方法

        //构造ServiceInfo,把服务对象指针存起来
        ServiceInfo service_info;
        service_info.service = service;

        //便利该服务下的所有方法，逐个把"方法名->方法说名书指针"登记进method_map
        for(int i = 0;i < method_cnt;i++)
        {
            const google::protobuf::MethodDescriptor* method_desc = service_desc->method(i);
            std::string method_name = method_desc->name();//例如“Login”
            service_info.method_map.emplace(method_name,method_desc);
            std::cout << "[RpcProvider]注册方法 "<< service_name << "::" << method_name << std::endl;
        }

        //把整个服务的路由信息存入总表 _service_map(std::move 避免拷贝内部的method_map)
        _service_map.emplace(service_name,std::move(service_info));
    }

    bool RpcProvider::HasMethod(const std::string& service_name,const std::string& method_name) const
    {
        //先按服务名O(1)查找
        auto sit = _service_map.find(service_name);
        if(sit == _service_map.end())
            return false;

        //再再该服务的method_map里O(1)查找方法名
        const auto& methods = sit->second.method_map;
        return methods.find(method_name) != methods.end();
    }

}
