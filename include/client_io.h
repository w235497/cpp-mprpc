#pragma once
#include <chrono>
#include <cstddef>
#include <string_view>
#include <cstdint>
#include <string>
#include <netinet/in.h>

namespace mprpc
{
    using IoClock = std::chrono::steady_clock;//单调钟
    using Deadline = IoClock::time_point;//截止时间点
    enum class IoStatus {kOk,kTimeout,kPeerClosed,kError};//收发状态

    struct IoResult //保存一次网络操作的结果
    {
        IoStatus status;//操作是否成功
        std::size_t transferred;//已完成的字节数
        int sys_errno;//系统错误码
    };

    IoResult SendAll(int fd,std::string_view data,Deadline end);//完整发送
    IoResult RecvExact(int fd,void* dst,std::size_t size,Deadline end);//定长接收
    int ConnectUntil(int fd,const std::string& ip,std::uint16_t port,Deadline end);//在截至时间前完成非阻塞TCP连接
}
