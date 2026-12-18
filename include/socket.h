#pragma once
#include <cstdint>
#include <string>

namespace mprpc
{
    //RAII Socket封装类:管住一个Linux文件描述符_fd，析构自动close,防fd泄漏
    class Socket
    {
        public:
            //默认构造，不持有任何链接,_fd初始化为非法值-1
            Socket() = default;

            //接管一个已有的裸fd(explicit防止把普通int意外隐士转成Socket被误关)
            explicit Socket(int fd);

            //析构函数:如果_fd >= 0,自动调用::close(_fd)归还给操作系统
            ~Socket();

            //明确禁止拷贝构造和拷贝赋值(杜绝两个Socket管理同一个fd引发重复关闭)
            Socket(const Socket&) = delete;
            Socket& operator=(const Socket&) = delete;

            //允许移动拷贝构造和移动赋值(所有权过户，noexcept允许STL容器高速移动)
            Socket(Socket&& other) noexcept;
            Socket& operator=(Socket&& other) noexcept;

            //静态工厂函数:创建一个新IPV4 TCP Socket(失败返回空 Socket,Valid() == false)
            static Socket CreateTcp();

            //获取底层裸fd(只读，不转移所有权)
            int Fd() const
            {
                return _fd;
            }

            //判断当前是否持有有效fd
            bool Valid() const
            {
                return _fd >= 0;
            }

            //主动提前关闭连接，并把_fd重置为-1
            void Close();

            //开启端口复用(SO_REUSEADDR),防止服务端重启报Address already in use
            bool SetReuseAddr(bool on = true);

            //设置非阻塞模式(O_NONBLOCK),配合epoll使用
            bool SetNonBlocking();

            //服务端一键绑定IP：Port并开始监听(backlog为全连接队列上限)
            bool BindAndListen(const std::string& ip,uint16_t port,int backlog = 128);

            //服务端接收一条新客户端连接,返回新连接的RAII Socket(无限连接时返回空Socket)
            Socket Accept(std::string* peer_ip = nullptr,uint16_t* peer_port = nullptr);
        private:
            int _fd = -1;
    };
}
