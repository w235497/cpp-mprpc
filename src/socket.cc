#include "socket.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mprpc
{
    //接管外部传入的裸fd
    Socket::Socket(int fd) : _fd(fd) {}

    //析构自动关闭，确保任何路径退出都不泄漏fd
    Socket::~Socket()
    {
        Close();
    }

    //移动构造:把other._fd过户给自己，立刻把other._fd置为-1变空壳
    Socket::Socket(Socket&& other)noexcept: _fd(other._fd)
    {
        other._fd = -1;
    }

    //移动赋值:先防自赋值(this != &other),再关掉自己旧的fd,最后接管对方fd
    Socket& Socket::operator=(Socket&& other) noexcept
    {
        if(this != &other)
        {
            Close();//先释放自己手里原本占着的旧fd,防止泄漏
            _fd = other._fd;//接管新fd
            other._fd = -1;//原主人置空
        }
        return *this;
    }

    //创建IPV4(AF_INET)+面向连接字节流TCP(SOCK_STREAM)套接字
    Socket Socket::CreateTcp()
    {
        int fd = ::socket(AF_INET,SOCK_STREAM,0);
        return Socket(fd);//若失败fd = -1,返回空Socket
    }

    //幂等关闭:多次调用Close()也安全，因为关完立刻设回-1
    void Socket::Close()
    {
        if(_fd >= 0)
        {
            ::close(_fd);
            _fd = -1;
        }
    }

    //设置SO_REUSEADDR(允许立即复用TIME_WAIT端口)
    bool Socket::SetReuseAddr(bool on)
    {
        if(_fd < 0)
            return false;
        int opt = on?1:0;//1表示开启，0表示关闭
        //setsockopt = 给一个已打开的 socket 设置选项
        //    - SO_REUSEADDR  : 具体开关名（允许复用 TIME_WAIT 状态的本地地址和端口）
        return ::setsockopt(_fd,SOL_SOCKET,SO_REUSEADDR,&opt,sizeof(opt)) == 0;
    }

    //设置非阻塞_ONBLOCK(先读旧标志,再用按位或|叠加)
    bool Socket::SetNonBlocking()
    {
        if(_fd < 0)
            return false;
        // - F_GETFL（Get File Status Flags）：让内核把 _fd 当前已经开启的“文件状态标志位”完整读出来
        int flags = ::fcntl(_fd,F_GETFL,0);// fcntl（File Control，文件描述符控制）
        if(flags < 0)
            return false;
        //- F_SETFL（Set File Status Flags）：把新的标志位写回内核
        return ::fcntl(_fd,F_SETFL,flags | O_NONBLOCK) == 0;
    }

    //绑定IP:Port并进入监听状态
    bool Socket::BindAndListen(const std::string& ip,uint16_t port,int backlog)
    {
        if(_fd < 0)
            return false;

        //准备IPV4地址结构并全部清零({}值初始化等于memset 0)
        sockaddr_in addr{};
        addr.sin_family = AF_INET;//地址族:IPV4
        addr.sin_port = htons(port);//端口号必须转2字节网络大端序

        //如果ip为空或"0.0.0.0",监听本机所有网卡;否则用inet_pton转二进制IP
        if(ip.empty() || ip == "0.0.0.0")
            addr.sin_addr.s_addr = INADDR_ANY;
        else if(::inet_pton(AF_INET,ip.c_str(),&addr.sin_addr) <= 0)
            return false;//IP字符串格式非法
        //绑定地址到_fd
        if(::bind(_fd,reinterpret_cast<sockaddr*>(&addr),sizeof(addr)) < 0)
            return false;
        return ::listen(_fd,backlog) == 0;
    }

    //从全连接队列取出1条已握手的新客户端连接
    Socket Socket::Accept(std::string* peer_ip,uint16_t* peer_port)
    {
        if(_fd < 0)
            return Socket(-1);
        sockaddr_in peer_addr{};
        socklen_t len = sizeof(peer_addr);
        //取出新连接fd:若处于非阻塞且当前无新连接，返回-1(errno == EAGAIN)
        int client_fd = ::accept(_fd,reinterpret_cast<sockaddr*>(&peer_addr),&len);
        if(client_fd < 0)
            return Socket(-1);
        //若调用放关心客户度IP/端口,转换成可读字符串和本机字节序端口填回去
        if(peer_ip != nullptr)
        {
            char ip_buf[INET_ADDRSTRLEN] = {0};
            ::inet_ntop(AF_INET,&peer_addr.sin_addr,ip_buf,sizeof(ip_buf));
            *peer_ip = ip_buf;
        }
        if(peer_port != nullptr)
            *peer_port = ntohs(peer_addr.sin_port);//字节网路大端->本机小端
        return Socket(client_fd);
    }
}
