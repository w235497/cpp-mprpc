#include "codec.h"
#include "rpc_header.pb.h"
#include <cstring>
#include <arpa/inet.h>



/*
下标:   [ 0 .. 3 ]        [ 4 .. 7 ]         [ 8 .. 29 ]              [ 30 .. 39 ]          | [ 40 .. 79 ]
大小:      4 字节            4 字节             22 字节                   10 字节            |    40 字节
内容:   total_len=36      header_len=22      RpcHeader 二进制         args 二进制            | 第 2 帧粘包...
指针:   buffer.data()+0   buffer.data()+4    buffer.data()+8          buffer.data()+8+22    | erase(0, 40) 边界
        |<----- 4B ----->|<------------------- total_len = 36 --------------------------->|
        |<----------------------------- frame_bytes = 40 --------------------------------->|*/

namespace mprpc
{
    std::string Codec::Encode(const std::string& service_name,
    const std::string& method_name,const std::string& args)
    {
        //1.准备信封对象RpcHeader,把服务名、方法名、参数长度填进去，压成二进制字节串
        RpcHeader header;
        header.set_service_name(service_name);
        header.set_method_name(method_name);

        //args.size()返回size_t(64位无符号)，Proto里是uint32，显示转换防编译器告警
        header.set_args_size(static_cast<uint32_t>(args.size()));

        //把信封对象序列化成二进制字节串，存进header_str
        std::string header_str;
        header.SerializeToString(&header_str);

        //计算两个长度:信封长度header_len(22)和后续总长度total_len(4+22+10=36)
        uint32_t header_len = static_cast<uint32_t>(header_str.size());
        uint32_t total_len = sizeof(uint32_t) + header_len + static_cast<uint32_t>(args.size());

        //主机字节序（小端）转网络字节序(大端)
        uint32_t net_total_len = htonl(total_len);
        uint32_t net_header_len = htonl(header_len);

        //一次性提前申请好4+36=40字节连续内存，避免后面4次append反复扩容搬家
        std::string out;
        out.reserve(sizeof(uint32_t) + total_len);

        //按协议顺序把4块二进制数据依次拼进去
        out.append(reinterpret_cast<const char*>(&net_total_len),sizeof(net_total_len));
        out.append(reinterpret_cast<const char*>(&net_header_len),sizeof(net_header_len));
        out.append(header_str);
        out.append(args);

        return out;
    }

    DecodeStatus Codec::Decode(std::string& buffer,RpcFrame& out)
    {
        //半包检测：连前面4字节的total_len都没收齐
        if(buffer.size() < sizeof(uint32_t))
        {
            return DecodeStatus::kIncomplete;
        }

        //取出前4字节total_len:用memcpy防内存未对齐 UB,再用ntohl把网络大端转回本机小端
        uint32_t net_total_len = 0;
        std::memcpy(&net_total_len,buffer.data(),sizeof(uint32_t));
        uint32_t total_len = ntohl(net_total_len);

        //防止超大包OOM:如果宣称超过128MiB，立刻拒绝，防止把服务端内存撑爆
        if(total_len > kMaxFrameSize)
            return DecodeStatus::kTooLarge;

        //防止无符号整数下溢：total至少装得下4字节的header_len
        if(total_len < sizeof(uint32_t))
            return DecodeStatus::kInvalid;

        //整帧半包检测：整帧总字节数 =  4（total_len自身) + total_len
        const size_t frame_bytes = sizeof(uint32_t) + static_cast<size_t>(total_len);
        if(buffer.size() < frame_bytes)
        {
            return DecodeStatus::kIncomplete;
        }

        //读取紧跟在后的4字节header_len(偏移量+4)
        uint32_t net_header_len = 0;
        std::memcpy(&net_header_len,buffer.data() + sizeof(uint32_t), sizeof(uint32_t));
        uint32_t header_len = ntohl(net_header_len);

        //边界一致性校验：信封长度不能大于剩余可用字节(total_len -4)
        const uint32_t body_budget = total_len - sizeof(uint32_t);
        if(header_len > body_budget)
            return DecodeStatus::kInvalid;

        //反序列化RpcHeader:直接从buffer.data()+8处读取header_len字节
        RpcHeader header;
        const size_t header_offset = sizeof(uint32_t ) * 2;//8字节处
        //从内存位置读取一段二进制字节，还原出header对象里面的service_name、method_name、args_size。
        if(!header.ParseFromArray(buffer.data() + header_offset,static_cast<int>(header_len)))
            return DecodeStatus::kInvalid;


        //信封里写的args_size必须严格等于本帧实际剩余字节数
        const uint32_t actual_args_len = body_budget - header_len;
        if(header.args_size() != actual_args_len)
            return DecodeStatus::kInvalid;

        //全部校验通过：把结果装进out(assign直接按指针+长度写入，减少临时对象)
        out.service_name = header.service_name();
        out.method_name = header.method_name();
        out.args.assign(buffer.data() + header_offset + header_len , actual_args_len);

        //消费掉已经拆完的一整帧
        buffer.erase(0,frame_bytes);
        return DecodeStatus::kOk;
    }
}
