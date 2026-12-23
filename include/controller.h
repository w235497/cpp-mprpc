#pragma once
#include <google/protobuf/service.h>
#include <string>

namespace mprpc
{
    //继承Protobuf抽象基类RpcController,用来单次RPC调用中传递错误与超时配置
    class MprpcController: public google::protobuf::RpcController
    {
        public:
            //默认构造：初始化“未失败、空错误信息、默认超时3000毫秒”
            MprpcController();

            //重置状态:同一个controller对象复用到下一次RPC调用前清空旧错误
            void Reset() override;

            //查询本次RPC是否失败(const承诺只读不改成员)
            bool Failed() const override;

            //获取具体失败原因(如"RPC timeout"、“connect refused”)
            std::string ErrorText() const override;

            //框架内部出错时调用:把失败标志为true并且记录原因
            void SetFailed(const std::string& reason) override;

            //以下3个是积累规定的取消相关虚构函数，必须全部实现才能实例化对象
            void StartCancel() override;
            bool IsCanceled() const override;
            void NotifyOnCancel(google::protobuf::Closure* callback) override;

            // 7. ★ 咱们的改造扩展：支持按次设置本次 RPC 超时时间（毫秒），供第 13 关 poll 使用
            void SetTimeoutMs(int timeout_ms);
            int TimeoutMs() const;

            void EnableRetriesForNextIdempotentCall()//允许下一次幂等RPC进行重试
            {
               _retry = true; //开启重试权限
            }

            bool RetriesEnabled() const //查询是否允许重试
            {
                return _retry;//返回当前配置
            }

        private:
            bool _failed; //是否失败
            std::string _err_text;//失败原因描述
            int _timeout_ms; //超时时间(毫秒),默认3000ms
            bool _retry = false;//默认关闭自动重试，仅允许显示开启
    };
}
