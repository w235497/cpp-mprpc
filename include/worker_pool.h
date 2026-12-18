#pragma once
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace mprpc
{
    class WorkerPool
    {
        public:
            using Task = std::function<void()>;//定义统一的任务类型
            WorkerPool(std::size_t count,std::size_t capacity);//构造线程池
            ~WorkerPool();//析构时回收所有线程
            WorkerPool(const WorkerPool&) = delete;//禁止拷贝构造
            WorkerPool& operator=(const WorkerPool&) =delete;//禁止拷贝赋值
            bool TrySubmit(Task task);//尝试提交任务

        private:
            void WorkerLoop();//工作线程执行的主循环
            void StopAndJoin();//停止并等待工作线程退出
            const std::size_t _capacity;//等待队列的最大容量
            std::mutex _mutex; //保护任务队列和停止标记
            std::condition_variable _ready;//负责线程等待与唤醒
            std::queue<Task> _tasks;//保存等待执行的任务
            bool _stopping = false;//是否正在停止线程池
            std::vector<std::thread> _workers;//保存所有工作线程

    };
}
