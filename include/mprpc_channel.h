#pragma once
#include <google/protobuf/service.h>
#include <cstdint>
#include <string>
#include "registry.h"
#include "worker_pool.h"
#include <cstddef>
#include <future>
#include <memory>
#include <vector>

namespace mprpc
{
    // 一个请求独占一份完成信号，GetFuture 和 Run 各调用一次。
    class FutureDone final : public google::protobuf::Closure //继承protobuf回调接口
    {
        private:
            std::promise<void> _signal;//保存任务完成信号
        public:
            std::future<void> GetFuture() //提供给调用者获取Future接口
            {
                return _signal.get_future(); //取得共享状态对应的future
            }

            void Run() override //重写protobuf回调函数
            {
                _signal.set_value();//通知等待线程RPC已经完成
            }
    };

    class MprpcChannel final : public google::protobuf::RpcChannel
    {
        public:
            MprpcChannel(const std::string& ip,
                std::uint16_t port,
                std::size_t workers = 0,
                std::size_t capacity = 64)//构造函数，接收远程服务器地址
                :_registry(ip,port)
                ,_workers(workers ? std::make_unique<WorkerPool>(workers,capacity): nullptr)
            {}

            // 一个 Channel 对应一组提供相同服务的节点，刷新失败时沿用旧列表。
            bool UpdateNodes(const std::vector<Endpoint>& list, Policy policy = Policy::RoundRobin)
            {
                return _registry.Update(list, policy);
            }

            // workers > 0 且 done 非空时异步提交。调用者须保证各参数存活到回调完成。
            // 队列满时调用线程直接执行回调。请勿在 Worker 回调中销毁所属 Channel。
            void CallMethod(const google::protobuf::MethodDescriptor* method,
                            google::protobuf::RpcController* controller,
                            const google::protobuf::Message* request,
                            google::protobuf::Message* response,
                            google::protobuf::Closure* done)override;
        private:
            Registry _registry; // 当前Channel独立管理目标服务器的连接池，按节点隔离
            // 最后声明，析构时先等待所有 Worker 退出，再销毁连接池。
            std::unique_ptr<WorkerPool> _workers;//可选的客户端异步线程池
    };
}
