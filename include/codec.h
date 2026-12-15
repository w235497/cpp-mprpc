#pragma once
#include <cstdint>
#include <string>

namespace mprpc
{
    //解码状态(C++11 强类型枚举，使用时写DecodeStatus::kOk)
    enum class DecodeStatus
    {
        kOk, //成功拆出一帧完整请求
        kIncomplete, //半包:数据不够，等下吃收齐再拆
        kInvalid, //非法包:头长度越界或Protobuf解析失败
        kTooLarge, //恶意超大包:超过128MiB上限

    };

    //单帧最大允许128MiB
    constexpr uint32_t kMaxFrameSize = 128*1024*1024;//这个值/函数可以在编译期算

    //拆包的结果
    struct RpcFrame
    {
        std::string service_name;
        std::string method_name;
        std::string args;
    };

    class Codec
    {
    public:
        //打包格式:[4B total_len][4B header_len][RpcHeader二进制][args二进制]
        static std::string Encode(const std::string& service_name,
        const std::string& method_name, const std::string& args);

        //拆包
        static DecodeStatus Decode(std::string& buffer,RpcFrame& out);
    };
}
