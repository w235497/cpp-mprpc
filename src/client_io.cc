#include "client_io.h"
#include <cerrno>
#include <climits>
#include <poll.h>
#include <sys/socket.h>
#include <arpa/inet.h>

namespace mprpc
{
    namespace //匿名空间，只在当前源文件内部使用
    {
        int WaitReady(int fd,short events,Deadline end)//等待指定事件
        {
            for(;;)//允许信号中断后重新等待
            {
                auto now = IoClock::now();//获取当前时间
                if(now >= end)
                    return ETIMEDOUT;//返回超时错误码
                auto ms = std::chrono::ceil<std::chrono::milliseconds>(end - now);//计算剩余毫秒数
                int timeout = ms.count() > INT_MAX ? INT_MAX : static_cast<int>(ms.count());//防止转换溢出)
                pollfd pfd{fd,events,0};//初始化监听配置
                int n = ::poll(&pfd,1,timeout);//等待一个fd
                if(n < 0)//系统调用发送错误
                {
                    if(errno == EINTR)//判断是否被信号中断
                        continue;
                    return errno;//返回其他系统错误

                }
                if(n == 0)//本段等待结束
                    continue;//回到循环检查截止时间
                if(pfd.revents & POLLNVAL)
                {
                    return EBADF;//返回描述符错误
                }
                if(pfd.revents & (events | POLLERR | POLLHUP))//继续或出现异常
                    return 0;//让下一次收发判断实际结果
            }
        }
    }
    IoResult SendAll(int fd,std::string_view data,Deadline end)//完整发送数据
    {
        std::size_t offset = 0;//记录已经成功发送的字节数
        while(offset < data.size())//只要还有剩余数据就继续发送
        {
            if(IoClock::now() >= end)//检查是否超过截止时间
                return {IoStatus::kTimeout,offset,0}; //返回超时状态以及已发进度
            ssize_t n = ::send(fd,data.data() + offset,data.size() - offset,
            MSG_DONTWAIT | MSG_NOSIGNAL);
            if(n > 0) //本次发送了部分数据
            {
                offset += static_cast<std::size_t>(n);//更新累计发送字节数
                continue;
            }
            if(n == 0)//还有数据却没有取得发送进展
                return {IoStatus::kError,offset,EIO};
            int err = errno; //保存系统错误码
            if(err == EINTR)//系统调用被信号打断
                continue;
            if(err != EAGAIN && err != EWOULDBLOCK)//判断是不是其他错误
                return {IoStatus::kError,offset,err};//返回具体系统错误
            err = WaitReady(fd,POLLOUT,end);//等待Socket重新具备可写条件
            if(err == ETIMEDOUT)//等待超时
                return {IoStatus::kTimeout,offset,0};//返回超时状态
            if(err != 0) //poll自身发生其他错误
                return {IoStatus::kError,offset,err};//返回系统错误
        }
        return {IoStatus::kOk,offset,0};//全部数据已经提交给本机内核
    }
    IoResult RecvExact(int fd,void* dst,std::size_t size,Deadline end)//精确接收指定长度
    {
        auto* byte = static_cast<char*>(dst);//转换成字节指针
        std::size_t offset = 0;//记录已经接收的字节数
        while(offset < size)
        {
            if(IoClock::now() >= end)//检查总截止时间
            {
                return {IoStatus::kTimeout,offset,0};//返回超时和当前进度
            }
            ssize_t n = ::recv(fd,byte + offset, size - offset,MSG_DONTWAIT);//非阻塞等待读取剩余字节
            if(n > 0) //本次读取成功
            {
                offset += static_cast<std::size_t>(n);//更新累计接收长度
                continue;//检查是否收齐
            }
            if(n == 0)//对端已经结束发送，数据尚未收齐
            {
                return {IoStatus::kPeerClosed,offset,0};//返回对端结束状态
            }
            int err = errno;//保存系统错误码
            if(err == EINTR)//信号打断
                continue;
            if(err != EAGAIN && err != EWOULDBLOCK)//其他不可恢复错误
                return {IoStatus::kError,offset,err};//返回具体错误
            err = WaitReady(fd,POLLIN,end);//等待网络数据到达
            if(err ==  ETIMEDOUT)//判断等待是否超时
                return {IoStatus::kTimeout,offset,0};//返回超时
            if(err != 0)
                return {IoStatus::kError,offset,err};//返回系统错误
        }
        return {IoStatus::kOk,offset,0};//已经准确收到指定长度的数据
    }

    int ConnectUntil(int fd,const std::string& ip,std::uint16_t port,Deadline end)//建立截止时间限制的TCP连接
    {
        sockaddr_in addr{};//创建并清零IPV4地址结构体
        addr.sin_family = AF_INET;//指定IPV4
        addr.sin_port = htons(port);//端口转换成网络字节序

        if(::inet_pton(AF_INET,ip.c_str(),&addr.sin_addr)!= 1) //将字符串ip转换为二进制IPV4地址
            return EINVAL;//地址格式错误，直接返回
        if(IoClock::now() >= end)//检查是否已经超过截止时间
            return ETIMEDOUT; //超时则不再发起连接
        if(::connect(fd,reinterpret_cast<const sockaddr*>(&addr),sizeof(addr)) == 0)//发起TCP连接
            return 0;//立即连接成功
        const int err = errno; //保存connect的错误码

        if(err != EINPROGRESS && err != EINTR) //判断是否需要继续等待连接结果
            return err; //明确失败，返回系统错误码

        const int wait_err = WaitReady(fd,POLLOUT,end);//等待连接完成或者超时

        if(wait_err != 0) //检查等待过程中是否出现错误
            return wait_err; //返回超时或其他错误码

        int so_error = 0; //准备保存最终连接结果

        socklen_t len = sizeof(so_error); //保存错误码缓冲区大小

        if(::getsockopt(fd,SOL_SOCKET,SO_ERROR,&so_error,&len) < 0)//读取Socket最终错误状态
            return errno; //查询本身失败

        return so_error;//
    }
}
