#pragma once
#include <google/protobuf/service.h>
#include <cstdint>
#include <string>

namespace mprpc
{
    class MprpcChannel final : public google::protobuf::RpcChannel
    {
        public:
            MprpcChannel(const std::string& ip,std::uint16_t port)//构造函数，接收远程服务器地址
                :_ip(ip)
                ,_port(port)
            {}

            void CallMethod(const google::protobuf::MethodDescriptor* method,
                            google::protobuf::RpcController* controller,
                            const google::protobuf::Message* request,
                            google::protobuf::Message* response,
                            google::protobuf::Closure* done)override;
        private:
            std::string _ip; //保存目标服务器IP
            std::uint16_t _port; //保存目标服务器端口
    };
}
