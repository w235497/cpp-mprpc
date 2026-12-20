#include "rpc_server.h"
#include <sys/epoll.h>
#include <sys/eventfd.h> // 提供 eventfd()、EFD_NONBLOCK、EFD_CLOEXEC
#include <unistd.h>
#include <utility>
#include <cerrno>
#include <cstdio>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <algorithm>
#include <chrono>

namespace mprpc
{
    // RpcServer 的析构函数：严格按顺序先停工作线程，再关内核 fd（防 UAF）
    RpcServer::~RpcServer()
    {
        // 1. 必须最先停线程池！reset() 触发 ~WorkerPool() 等所有工作线程 join 退出
        _workers.reset();
        // 2. 再关闭 eventfd 跨线程唤醒闹钟
        if (_wakeup_fd >= 0)
        {
            ::close(_wakeup_fd);
        }
        // 3. 最后关闭 epoll 实例
        if (_epoll_fd >= 0)
        {
            ::close(_epoll_fd);
        }
    }

    // 实现 RpcServer 的初始化函数：依次建监听 Socket、epoll、eventfd 与 WorkerPool
    bool RpcServer::Init(const std::string& ip, std::uint16_t port)
    {
        // 防止同一个服务器对象重复初始化
        if (_epoll_fd >= 0)
        {
            return false;
        }

        // 1. 创建监听 Socket，依次开启地址复用、非阻塞、绑定监听
        Socket listener = Socket::CreateTcp();
        if (!listener.Valid() || !listener.SetReuseAddr()
            || !listener.SetNonBlocking() || !listener.BindAndListen(ip, port))
        {
            return false;
        }

        // 2. 向 Linux 内核申请 epoll 实例（EPOLL_CLOEXEC 防 exec 泄漏 fd）
        int epfd = ::epoll_create1(EPOLL_CLOEXEC);
        if (epfd < 0)
        {
            return false;
        }

        // 3. 将监听 Socket 注册到 epoll（LT 水平触发，关注 EPOLLIN 新连接到达）
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = listener.Fd();
        if (::epoll_ctl(epfd, EPOLL_CTL_ADD, listener.Fd(), &ev) == -1)
        {
            ::close(epfd);
            return false;
        }

        // 4. 创建非阻塞 + CLOEXEC 的 eventfd 唤醒闹钟（初始计数 0）
        int wakefd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (wakefd < 0)
        {
            ::close(epfd);
            return false;
        }

        // 5. 把 wakefd 也注册进 epoll 监听 EPOLLIN（工作线程一 write，主线程立刻醒）
        epoll_event wake_ev{};
        wake_ev.events = EPOLLIN;
        wake_ev.data.fd = wakefd;
        if (::epoll_ctl(epfd, EPOLL_CTL_ADD, wakefd, &wake_ev) == -1)
        {
            ::close(wakefd);
            ::close(epfd);
            return false;
        }

        // 6. 创建有界工作线程池（用 unique_ptr 托管）
        std::unique_ptr<WorkerPool> pool;
        try
        {
            pool = std::make_unique<WorkerPool>(_worker_count, _queue_capacity);
        }
        catch (...)
        {
            // 两个裸 fd 还没有交给成员。listener 有自己的 RAII 析构函数。
            ::close(wakefd);
            ::close(epfd);
            throw;
        }

        // 7. 全部资源成功就绪后，再统一提交给成员变量（保证失败不留半残状态）
        _wakeup_fd = wakefd;
        _workers = std::move(pool);
        _listen_socket = std::move(listener);
        _epoll_fd = epfd;
        return true;
    }

    std::uint16_t RpcServer::LocalPort() const
    {
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        if (::getsockname(_listen_socket.Fd(), reinterpret_cast<sockaddr*>(&addr), &len) < 0)
            return 0;
        return ntohs(addr.sin_port);
    }

    void RpcServer::Stop()
    {
        _stop_requested = true;
        NotifyWakeup();
    }

    // 每次接收一个新客户端连接
    bool RpcServer::AcceptOne()
    {
        // 从监听 Socket 的全连接队列中取出一条连接
        Socket client = _listen_socket.Accept();
        if (!client.Valid())
        {
            // 队列暂时被取空或被信号打断时，只跳过本次，不终止服务器
            return errno == EAGAIN || errno == EWOULDBLOCK
                || errno == EINTR || errno == ECONNABORTED;
        }

        // 给新客户端单独设置非阻塞（Linux accept 不会继承监听 Socket 的 O_NONBLOCK）
        if (!client.SetNonBlocking())
        {
            return true;
        }

        // 移动之前提前保存 fd
        int fd = client.Fd();

        // 原地构造 Connection：key=fd，传入全局递增唯一编号 _next_conn_id++ 和移动后的 client
        auto [it, inserted] = _connections.try_emplace(fd, _next_conn_id++, std::move(client));
        if (!inserted)
        {
            return true;
        }

        // 将新客户端 fd 注册进 epoll 监听可读事件 EPOLLIN
        epoll_event ev{};
        // 客户端读写都用 ONESHOT。监听 fd 和 eventfd 保持普通 LT。
        ev.events = EPOLLIN | EPOLLONESHOT;
        ev.data.fd = fd;
        if (::epoll_ctl(_epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0)
        {
            _connections.erase(it);
        }
        return true;
    }

    bool RpcServer::Watch(int fd, std::uint32_t events)
    {
        epoll_event ev{};
        ev.data.fd = fd;
        ev.events = events | EPOLLONESHOT;
        return ::epoll_ctl(_epoll_fd, EPOLL_CTL_MOD, fd, &ev) == 0;
    }

    // 一条连接最多一份业务在途。上一个响应发完后才能进入下一轮拆包。
    bool RpcServer::SubmitNext(Connection& c)
    {
        if (_stop_requested)
            return false;

        const int fd = c.socket.Fd();
        // 循环拆包：一次 recv 可能包含多条粘在一起的完整 RPC 请求
        if (!c.read_buffer.empty())
        {
            RpcFrame frame;
            auto state = Codec::Decode(c.read_buffer, frame);
            if (state == DecodeStatus::kIncomplete)
            {
                return Watch(fd, EPOLLIN); // 半包：保留在 read_buffer 里等下一波数据
            }
            if (state != DecodeStatus::kOk)
            {
                return false; // 非法包或超大包：直接断开
            }

            // 未回收的任务（等待、运行、完成）共用一个数量上限，另限制在途请求字节。
            const std::size_t bytes = frame.service_name.size() + frame.method_name.size() + frame.args.size();
            if ((_outstanding >= _worker_count && _outstanding - _worker_count >= _queue_capacity)
                || bytes > kByteBudget - _request_bytes)
                return false;

            // 这里移动的是请求对象，协议解析和网络传输仍可能复制字节。
            // 取出唯一连接代号，用广义 Lambda 移动捕获零拷贝投递到 WorkerPool
            std::uint64_t conn_id = c.id;
            bool submitted = _workers->TrySubmit(
                [this, fd, conn_id, bytes, req_frame = std::move(frame)]() {
                    std::string reply, error;
                    bool ok = false;
                    try
                    {
                        // 在工作线程中并发执行业务反射分发（不阻塞主 epoll 线程）
                        ok = _provider.Dispatch(req_frame, reply, error);
                    }
                    catch (...)
                    {
                        // 必须继续发回失败记录，否则连接会一直停在 ONESHOT 等待状态。
                        std::fputs("RPC dispatch threw an exception\n", stderr);
                    }
                    // 单帧限制复用协议上限。总预算覆盖完成队列和等待发送的字节。
                    if (!ok || reply.size() > kMaxFrameSize + sizeof(std::uint32_t))
                    {
                        ok = false;
                        std::string{}.swap(reply);
                    }
                    // 算完后加锁塞进完成队列
                    {
                        std::lock_guard<std::mutex> lock(_done_mutex);
                        if (reply.size() > kByteBudget - _reply_bytes)
                        {
                            ok = false;
                            std::string{}.swap(reply);
                        }
                        _done_queue.push(CompletedTask{fd, conn_id, ok, bytes, std::move(reply)});
                        _reply_bytes += _done_queue.back().reply.size();
                    }
                    // 敲响 eventfd 叫醒主 epoll 线程来回写
                    NotifyWakeup();
                });

            // 如果工作队列满载拒绝（背压保护），断开本连接
            if (!submitted)
            {
                return false;
            }
            ++_outstanding;
            _request_bytes += bytes;
            // 1. 不重新激活读写事件。第二帧留在 read_buffer，FIN 也等响应发完再读。
            // 结果由工作线程异步算完后通过 DrainCompleted() 回写，这里直接返回继续监听
            return true;
        }
        // 现有字节只能拼出半帧或没有数据，才需要继续从内核读取。
        return Watch(fd, EPOLLIN);
    }

    // 处理一条已存在客户端连接上的网络事件（true=保留连接，false=关闭回收）
    bool RpcServer::HandleIO(Connection& c, std::uint32_t mask)
    {
        // 如果 Socket 发生错误，通知上层回收连接
        if (mask & EPOLLERR)
        {
            return false;
        }

        int fd = c.socket.Fd();

        // 分支 1：写缓冲区为空 -> 当前处于“收请求并投递给线程池”状态
        if (c.write_buffer.empty())
        {
            if (_stop_requested)
                return false;
            if (!(mask & (EPOLLIN | EPOLLHUP)))
            {
                return Watch(fd, EPOLLIN);
            }

            char buf[4096];
            ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n == 0)
            {
                // 能走到这里时，此连接之前所有完整请求都已处理并回写。
                return false; // 对端关闭连接
            }
            if (n < 0)
            {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                    return Watch(fd, EPOLLIN);
                return false;
            }

            // 把本次收到的 n 字节追加到该连接独立的读缓冲区
            c.read_buffer.append(buf, static_cast<std::size_t>(n));
            return SubmitNext(c);
        }
        // 分支 2：写缓冲区非空 -> 当前处于“把响应帧发回客户端”状态
        else
        {
            if (!(mask & EPOLLOUT))
            {
                return !(mask & EPOLLHUP) && Watch(fd, EPOLLOUT);
            }

            // MSG_NOSIGNAL 防止对端骤断触发 SIGPIPE 杀进程
            ssize_t n = ::send(fd, c.write_buffer.data(), c.write_buffer.size(), MSG_NOSIGNAL);
            if (n < 0)
            {
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                    return Watch(fd, EPOLLOUT);
                return false;
            }
            if (n == 0)
            {
                return false;
            }

            // 只删掉内核本次实际发出去的 n 字节
            c.write_buffer.erase(0, static_cast<std::size_t>(n));
            ReleaseReply(static_cast<std::size_t>(n));
            if (!c.write_buffer.empty())
            {
                return Watch(fd, EPOLLOUT); // 还有剩余未发完，保持 EPOLLOUT 下次继续发
            }
        }

        // 先检查用户空间已有字节，避免完整的第二帧等不到下一次内核通知。
        // 写缓冲区发空了，切回 EPOLLIN 继续等待客户端的下一条请求
        return SubmitNext(c);
    }

    // 主 epoll 事件循环：监听 fd 接新连接，wakeup_fd 收工作线程结果，通信 fd 收发数据
    void RpcServer::Run()
    {
        epoll_event events[64]{};
        using Clock = std::chrono::steady_clock;
        bool draining = false;
        Clock::time_point deadline;
        for (;;)
        {
            // 停机时不再接入和投递，给已经接受的请求最多 3 秒网络回写时间。
            if (_stop_requested && !draining)
            {
                draining = true;
                deadline = Clock::now() + std::chrono::seconds(3);
                ::epoll_ctl(_epoll_fd, EPOLL_CTL_DEL, _listen_socket.Fd(), nullptr);
                _listen_socket.Close();
            }

            // 正常靠 eventfd 唤醒。有限超时也为罕见的通知写失败保留恢复路径。
            int timeout_ms = 1000;
            if (draining)
            {
                if (_outstanding == 0 && std::none_of(_connections.begin(), _connections.end(),
                    [](const auto& entry) { return !entry.second.write_buffer.empty(); }))
                    break;
                auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
                if (left.count() <= 0)
                    break;
                timeout_ms = std::min(timeout_ms, static_cast<int>(left.count()));
            }
            int n = ::epoll_wait(_epoll_fd, events, 64, timeout_ms);
            if (n < 0)
            {
                if (errno == EINTR)
                {
                    continue;
                }
                std::perror("epoll_wait");
                return;
            }

            if (_wake_failed.exchange(false) || (n == 0 && _outstanding != 0))
                DrainCompleted();

            for (int i = 0; i < n; ++i)
            {
                int fd = events[i].data.fd;
                auto mask = events[i].events;

                // 1. 监听 fd：接待新客户端
                if (fd == _listen_socket.Fd())
                {
                    if (mask & (EPOLLERR | EPOLLHUP))
                    {
                        std::fprintf(stderr, "listener fd=%d: epoll mask=%u\n", fd, mask);
                        return;
                    }
                    if (!_stop_requested && (mask & EPOLLIN) && !AcceptOne())
                    {
                        std::perror("accept");
                        return;
                    }
                    continue;
                }

                // 2. 唤醒闹钟 fd：批量取走工作线程算完的响应并切 EPOLLOUT 发送
                if (fd == _wakeup_fd)
                {
                    DrainCompleted();
                    continue;
                }

                // 3. 普通客户端通信 fd：交给 HandleIO 收包或发包
                auto it = _connections.find(fd);
                if (it == _connections.end())
                {
                    continue;
                }
                if (!HandleIO(it->second, mask))
                {
                    CloseConnection(fd);
                }
            }
        }
        _connections.clear();
    }

    // 工作线程调用：向 eventfd 写 8 字节 1，叫醒睡在 epoll_wait 的主线程
    void RpcServer::NotifyWakeup()
    {
        std::uint64_t one = 1;
        ssize_t n;
        do
        {
            n = ::write(_wakeup_fd, &one, sizeof(one));
        } while (n < 0 && errno == EINTR);
        // 计数器已满时本来就可读，不必重复写。
        if (n == sizeof(one) || (n < 0 && errno == EAGAIN))
            return;
        std::perror("eventfd write");
        _wake_failed = true;
    }

    void RpcServer::ReleaseReply(std::size_t bytes)
    {
        std::lock_guard<std::mutex> lock(_done_mutex);
        _reply_bytes -= bytes;
    }

    // 安全关闭连接：先从 epoll 移除监控，再从 _connections 删掉（析构自动 close fd）
    void RpcServer::CloseConnection(int fd)
    {
        auto it = _connections.find(fd);
        if (it == _connections.end())
        {
            return;
        }
        ::epoll_ctl(_epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
        ReleaseReply(it->second.write_buffer.size());
        _connections.erase(it);
    }

    // 主线程被 eventfd 叫醒后调用：清零闹钟 -> O(1) swap 拿结果 -> 核对 conn_id -> 切 EPOLLOUT
    void RpcServer::DrainCompleted()
    {
        // (1) 把 eventfd 计数器读走清零（防 LT 水平触发死循环空转）
        std::uint64_t val = 0;
        for (;;)
        {
            ssize_t n = ::read(_wakeup_fd, &val, sizeof(val));
            if (n == sizeof(val) || (n < 0 && errno == EINTR))
                continue;
            if (n < 0 && errno != EAGAIN)
                std::perror("eventfd read");
            break;
        }

        // (2) 极短临界区：拿锁 O(1) swap 交换队列指针，立刻解锁
        std::queue<CompletedTask> local_done;
        {
            std::lock_guard<std::mutex> lock(_done_mutex);
            local_done.swap(_done_queue);
        }

        // (3) 锁外逐条把结果写回对应连接
        while (!local_done.empty())
        {
            CompletedTask item = std::move(local_done.front());
            local_done.pop();
            --_outstanding;
            _request_bytes -= item.request_bytes;

            // 核对连接还在且 conn_id 一致（防 fd 复用错发给新客户端！）
            auto it = _connections.find(item.fd);
            if (it == _connections.end() || it->second.id != item.conn_id)
            {
                ReleaseReply(item.reply.size());
                continue;
            }
            if (!item.ok)
            {
                CloseConnection(item.fd);
                continue;
            }

            // 把响应帧追加进写缓冲，切换为 EPOLLOUT 等待内核可写时发送
            it->second.write_buffer = std::move(item.reply);
            if (!Watch(item.fd, EPOLLOUT))
            {
                CloseConnection(item.fd);
            }
        }
    }
}
