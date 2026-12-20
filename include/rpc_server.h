#pragma once
#include "socket.h"
#include "rpc_provider.h"
#include "worker_pool.h"
#include <cstddef>
#include <atomic>
#include <memory>
#include <mutex>
#include <queue>
#include <unordered_map>
#include <string>
#include <utility>
#include <cstdint>
namespace mprpc
{
    struct Connection
    {
        //全局递增唯一连接编号，防止旧fd释放后被新连接复用导致错发响应
        std::uint64_t id = 0;

        //当前客户端对应的通信Socket
        Socket socket;

        //当前客户端独立的读缓冲区
        std::string read_buffer;//保存recv收到的、尚未被Codec完整解析的数据

        //当前客户端独立的写缓冲区
        std::string write_buffer;//保存业务处理完成后生成的、尚未发送完的响应数据

        //显式构造函数
        explicit Connection(std::uint64_t conn_id,Socket&& sock)
            :id(conn_id)
            ,socket(std::move(sock))
        {
            //std::move将sock转为右值，触发SocKet移动构造函数
            //假设原来sock管理fd=6,移动完成后：
            //当前Connection中的socket._fd=6
            //原来的sock._fd= -1
        }
    };

    //RPC服务端类，负责管理网络连接、事件循环以及请求收发
    class RpcServer
    {
        public:
            //显示构造
            explicit RpcServer(RpcProvider& provider,std::size_t worker_count = 4,std::size_t queue_capacity = 1024)
                :_provider(provider)
                ,_worker_count(worker_count)
                ,_queue_capacity(queue_capacity)
            {
            }

            //析构函数，负责释放RpcServer持有的epoll文件描述符
            //监听Socket和客户端Socket由各自的RAII对象自动释放
            ~RpcServer();

            //初始化RPC服务器   ip绑定对应的的ip地址，port需要监听的端口号
            bool Init(const std::string& ip,std::uint16_t port);

            //启动服务器主事件循环,持续等待网络事件并调度新连接和已有客户端
            void Run();

            // Init 成功后可查询实际端口（测试用端口 0，让内核选空闲端口）。
            std::uint16_t LocalPort() const;

            // 从其他线程请求退出。调用方等待 Run 返回后才能析构服务器。
            void Stop();

            //禁止拷贝构造，防止多个服务器对象重复管理相同的资源
            RpcServer(const RpcServer&) = delete;

            //禁止拷贝赋值，避免服务器内部的资源所有权混乱
            RpcServer& operator=(const RpcServer&) = delete;

        private:
            //接收一条新的客户端连接,完成非阻塞设置，连接表登记和epoll注册
            bool AcceptOne();

            //处理一条已有客户端连接上的网络事件,c:当前连接对象的引用，mask:epoll返回事件的标志,true保留连接
            bool HandleIO(Connection& c,std::uint32_t mask);

            // 读事件只触发一次。每发完一条响应，先检查之前读入的下一帧。
            bool SubmitNext(Connection& c);
            bool Watch(int fd, std::uint32_t events);
            void ReleaseReply(std::size_t bytes);

            //工作线程算完Dispatch后打包成CompletedTask,放进_done_queue交回epoll线程
            struct CompletedTask
            {
                int fd = -1;    //目标连接的fd
                std::uint64_t conn_id = 0; //目标连接的唯一编号(回写前核对，防fd复用错发)
                bool ok = false; //Dispatch是否成功，失败则关闭连接
                std::size_t request_bytes = 0; // I/O 线程取回时归还请求额度
                std::string reply; //成功时的完整响应帧[4B大端长度][Response字节]
            };

            void NotifyWakeup();//工作线程调:写eventfd叫睡醒在epoll_wait的主线程
            void DrainCompleted();//主线程调:清空eventfd,swap取出全部结果并回写
            void CloseConnection(int fd);//统一安全关闭:先EPOLL_CTL_DEL,再erase连接

            //引用外部RPC业务分发对象，负责执行Dispatch反射调用
            RpcProvider& _provider;

            //服务端监听Socket，专门接收新的客户端连接
            Socket _listen_socket;

            //epoll实例的文件描述符，初始化为-1表示尚未创建
            int _epoll_fd = -1;

            //客户端连接管理表
            std::unordered_map<int,Connection> _connections;

            std::size_t _worker_count;//工作线程数量
            std::size_t _queue_capacity; //任务队列最大容量
            int _wakeup_fd = -1; //eventfd跨线程唤醒闹钟
            std::uint64_t _next_conn_id = 1;//连接编号发号器(每接入1条新连接就++)
            std::mutex _done_mutex; //保护跨线程完成对了_done_queue
            std::queue<CompletedTask> _done_queue;//工作线程写、主epoll线程读的结果队列
            // 请求和回包各设字节预算。请求只由 I/O 计数，响应横跨两个线程，使用完成锁。
            static constexpr std::size_t kByteBudget = 256u * 1024 * 1024;
            std::size_t _request_bytes = 0;
            std::size_t _reply_bytes = 0;
            std::size_t _outstanding = 0; // 已接单、尚未从完成队列回收的任务
            std::atomic<bool> _wake_failed{false};
            std::atomic<bool> _stop_requested{false};
            std::unique_ptr<WorkerPool> _workers;//托管有界线程池(析构时必须最先，reset停线程)

    };
}
