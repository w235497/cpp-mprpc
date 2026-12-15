#pragma once
#include <google/protobuf/descriptor.h>
#include <google/protobuf/service.h>
#include <string>
#include <unordered_map>

namespace mprpc
{
    class RpcProvider
    {
        public:
            //发布RPC服务:业务方把继承自己UserServiceRpc的对象指针交进来，框架自动扫描并登记
            void NotifyService(google::protobuf::Service* service);

            //辅助查询:判断某个"服务名 + 方法名"是否已注册(方便调试与单元测试)
            bool HasMethod(const std::string& service_name,const std::string& method_name)const;

        private:
            //单个服务器的路由信息:存“服务对象本身” + “他名下所有方法都哈希表”

        struct ServiceInfo
        {
            google::protobuf::Service* service = nullptr;
            std::unordered_map<std::string,const google::protobuf::MethodDescriptor*>method_map;
        };

        //总路由表:service_name->ServiceInfo
        std::unordered_map<std::string,ServiceInfo> _service_map;
    };
}
