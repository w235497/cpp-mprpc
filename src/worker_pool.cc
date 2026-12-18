#include "worker_pool.h"
#include <cstdio>
#include <stdexcept>
#include <utility>

namespace mprpc
{
    //Worker线程的入口函数
    void WorkerPool::WorkerLoop()
    {
        for(;;)
        {
           Task task; //当前线程独立持有的局部任务
           {
                //单独创建作用域控制锁的生命周期
                std::unique_lock<std::mutex> lock(_mutex);
                _ready.wait(lock,[this]
                {
                    return _stopping || !_tasks.empty();//检查唤醒条件
                });
                if(_stopping && _tasks.empty())//停止且没有剩余任务
                {
                    return; //结束当前Worker线程
                }
                task = std::move(_tasks.front());//移动取出队首任务
                _tasks.pop();//删除已经取出的队首元素
           }//unique_lock喜购，自动释放互斥锁
           try
           {
                task();//在锁外真正执行业务任务
           }
           catch(...)//防止一场直接掏出线程入口
           {
             std::fputs("worker task threw an exception\n", stderr); // 29. 记录异常;
           }
        }
    }

    bool WorkerPool::TrySubmit(Task task)//尝试提交任务
    {
        if(!task)
            return false;
        {
            std::lock_guard<std::mutex> lock(_mutex);//保护队列
            if(_stopping || _tasks.size()>=_capacity)//检查停止和队满
                return false;
            _tasks.push(std::move(task));//将任务移动到队列中
        }//自动解锁
        _ready.notify_one();//唤醒一个等待中的Worker
        return true;//提交成功
    }

    void WorkerPool::StopAndJoin()//停止并回收线程
    {
        {
            std::lock_guard<std::mutex> lock(_mutex);//保护停止状态
            _stopping = true;//通知线程池不再接收新任务
        }//必须先释放锁

        _ready.notify_all();//唤醒所有等待中的Worker
        for(auto& worker : _workers)
        {
            if(worker.joinable())//检查是否可以回收
                worker.join();//等待该线程退出
        }
    }

    WorkerPool::WorkerPool(std::size_t count, std::size_t capacity)//构造函数
        : _capacity(capacity)//初始化const容量成员
    {
        if(count == 0 || capacity == 0) //检查参数是否合法
            throw std::invalid_argument("worker count and capacity must be positive"); // 64. 抛出异常
        _workers.reserve(count);//提前申请线程对象需要的存储空间
        try
        {
            for(std::size_t i = 0; i < count; i++)
                _workers.emplace_back(&WorkerPool::WorkerLoop, this);//启动线程
        }
        catch(...)//创建线程过程中发生异常
        {
            StopAndJoin();//回收此前已经成功创建的线程
            throw;//继续向外抛出原来的异常
        }

    }

    WorkerPool::~WorkerPool()//析构线程池
    {
        StopAndJoin();//确保退出以后再销毁成员
    }


}


