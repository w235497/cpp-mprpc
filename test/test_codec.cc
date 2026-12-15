#include "codec.h"
#include "user.pb.h"
#include <arpa/inet.h>
#include <cassert>
#include <iostream>
#include <string>
#include <vector>

using namespace mprpc;


//测试1:正常单帧打包->拆包->业务参数反 序列化还原
void TestNormalFrame()
{
    //构造真实的LogiRequest 并序列化成args二进制
    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    std::string args;
    assert(req.SerializeToString(&args));

    //打包成二进制帧
    std::string buf = Codec::Encode("UserServiceRpc" , "Login",args);

    //拆包并校验每一个字段完全一致
    RpcFrame frame;
    assert(Codec::Decode(buf,frame) == DecodeStatus::kOk);
    assert(frame.service_name == "UserServiceRpc");
    assert(frame.method_name == "Login");
    assert(frame.args == args);
    assert(buf.empty());//拆完后buffer必须空

    //再把拆出args反序列化回LoginRequest验证无损
    demo::LoginRequest req2;
    assert(req2.ParseFromString(frame.args));
    assert(req2.name() == "weisihao" && req2.pwd() == "123456");
    std::cout << "[PASS] 1.正常单帧编解码 + Protobuf 还原\n";

}

//测试2: TCP半包(人为劈成2B + 8B + 剩余字节 分三次到达)
void TestHalfPacket()
{
    std::string raw = Codec::Encode("UserServiceRpc","Login","hello_args");
    std::string recv_buf;
    RpcFrame frame;

    //先只喂2字节(连total_len 4B都不够)->必须kIncomplete，且不能删recv_buf
    recv_buf.append(raw.substr(0,2));
    assert(Codec::Decode(recv_buf,frame) == DecodeStatus::kIncomplete);
    assert(recv_buf.size() == 2);

    //再补8字节(共10字节，仍不够整帧) -> 依然kIncomplete，不能删recv_buf
    recv_buf.append(raw.substr(2,8));
    assert(Codec::Decode(recv_buf,frame) == DecodeStatus::kIncomplete);
    assert(recv_buf.size() == 10);

    //补齐剩余字节->立刻成功拆出整帧
    recv_buf.append(raw.substr(10));
    assert(Codec::Decode(recv_buf,frame) == DecodeStatus::kOk);
    assert(frame.args == "hello_args");
    assert(recv_buf.empty());
    std::cout <<"[PASS] 2. TCP半包分段到达保护\n";
}

//测试3: TCP3合1粘包(3条请求粘一起，用while循环全部拆出)
void TestStickyPackets()
{
    std::string recv_buf;
    recv_buf += Codec::Encode("SvcA","M1","arg_1");
    recv_buf += Codec::Encode("SvcB","M2","arg_22");
    recv_buf += Codec::Encode("SvcC","M3","arg_333");

    std::vector<RpcFrame> frames;
    RpcFrame frame;
    while(Codec::Decode(recv_buf,frame) == DecodeStatus::kOk)
    {
        frames.push_back(frame);
    }
    assert(frames.size() == 3);
    assert(frames[0].service_name == "SvcA" && frames[0].args == "arg_1");
    assert(frames[1].service_name == "SvcB" && frames[1].args == "arg_22");
    assert(frames[2].service_name == "SvcC" && frames[2].args == "arg_333");
    assert(recv_buf.empty());
    std::cout << "[PASS] 3. TCP 3 合 1 粘包循环拆分\n";
}

//测试4: 恶意超大包(200MiB)与无符号下溢包(total_len = 2)
void TestMaliciousPackets()
{

    RpcFrame frame;

    //1.伪造200MiB 长度头->必须返回kTooLarge
    uint32_t huge = htonl(200 * 1024 * 1024);
    std::string huge_buf(reinterpret_cast<const char*>(&huge),sizeof(huge));
    assert(Codec::Decode(huge_buf,frame) == DecodeStatus::kTooLarge);

    //2.伪造total_len = 2 (<4) -> 必须返回kInvalid,不能下溢崩溃
    uint32_t tiny = htonl(2);
    std::string tiny_buf(reinterpret_cast<const char*>(&tiny),sizeof(tiny));
    assert(Codec::Decode(tiny_buf,frame) == DecodeStatus::kInvalid);

     std::cout << "[PASS] 4. 恶意超大包(200MiB) & 无符号下溢包拦截\n";
}


int main()
{
    TestNormalFrame();
    TestHalfPacket();
    TestStickyPackets();
    TestMaliciousPackets();
    std::cout << "=== 第 4 关 Codec 全部 4 组测试验收通过! ===\n";
    return 0;
}



