#pragma once
#include "client_io.h"
#include "socket.h"
#include <array>
#ifdef MPRPC_BENCHMARK
#include "bench_probe.h"
#endif
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <utility>

namespace mprpc
{
    class ConnectionPool
    {
        private:
#ifdef MPRPC_BENCHMARK
            // 仅 bench_ab 私有构建可改变可借名额，正常框架仍固定 4 个。
            std::array<Socket,64> _slots{};
            std::size_t _free = bench::slots;
#else
            std::array<Socket,4> _slots{};//保存四个Socket槽位
            std::size_t _free = _slots.size();//初始化可借名额为4
#endif
            std::mutex _mutex;//保护数组和可借名额
            std::condition_variable _ready;//通知等待连接的线程
        public:
            class Lease //  定义连接借用对象
            {
                private:
                    ConnectionPool& _pool; //引用自己所属的连接池
                    Socket _sock; //当前独占的Socket
                    bool _acquired = false; //是否成功借到名额
                    bool _reusable = false;//连接是否已经继续复用
                public:
                    Lease(ConnectionPool& pool,Deadline end)//绑定所属连接池
                        : _pool(pool)
                    {
#ifdef MPRPC_BENCHMARK
                        bench::LeaseTimer timer;
#endif
                        std::unique_lock<std::mutex> lock(_pool._mutex);//锁住共享数据
                        if(!_pool._ready.wait_until(lock,end,[this] //等待可借的名额，就是等待前面空出来槽位给这个线程
                        {
                            return _pool._free > 0;
                        }))
                        {
                            return;
                        }
                        if(IoClock::now() >= end) //检查重新获得锁后是否已超时
                        {
                            _pool._ready.notify_one();  //让其他等待者有机会借用
                            return; //本次放弃借用
                        }
                        _sock = std::move(_pool._slots[--_pool._free]);//取出一个Socket并转移所有权
                        _acquired = true;//标记成功借到名额
                    }//自动释放互斥锁

                    Lease(const Lease&) = delete; //禁止复制借用凭证
                    Lease& operator = (const Lease&) = delete;//禁止拷贝赋值
                    bool Acquired() const //查询是否借到名额
                    {
                        return _acquired;
                    }
                    Socket& Get()//返回当前Socket到引用
                    {
                        return _sock;
                    }
                    void MarkReusable() //标记连接可以安全归还
                    {
#ifdef MPRPC_BENCHMARK
                        _reusable = bench::reuse;//短连接也走同一流程，只在归还前关闭 fd
#else
                        _reusable = true;
#endif
                    }

                    ~Lease()//借用对象析构，自动归还资源
                    {
                        if(!_acquired)//没借成功，不需要归还
                            return;
                        if(!_reusable)//关闭不可安全复用的连接
                            _sock.Close();
                        {
                            std::lock_guard<std::mutex> lock(_pool._mutex);//保护连接池共享数据
                            _pool._slots[_pool._free++] = std::move(_sock);//归还_socket并恢复一个名额
                        }
                        _pool._ready.notify_one();//唤醒一个等待连接的线程
                    }
            };
    };
}
