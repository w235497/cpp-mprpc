#include "controller.h"

namespace mprpc
{
    //用初始化列表初始化所有成员变量
    MprpcController::MprpcController()
        : _failed(false)
        , _err_text("")
        ,_timeout_ms(3000)
        {}

    //重置错误状态（保留用户设定的超时配置 _timeout_ms）
    void MprpcController::Reset()
    {
        _failed = false;//清空失败状态
        _err_text.clear();//清空错误信息
        _retry = false;//清除本次重试授权
    }

    //返回是否失败
    bool MprpcController::Failed() const
    {
        return _failed;
    }

    //返回错误文本
    std::string MprpcController::ErrorText()const
    {
        return _err_text;
    }

    //记录失败原因
    void MprpcController::SetFailed(const std::string& reason)
    {
        _failed = true;
        _err_text = reason;
    }

    //取消相关虚函数的最小空实现
    void MprpcController::StartCancel() {}

    bool MprpcController::IsCanceled() const
    {
        return false;
    }

    //google::protobuf::Closure 是 Protobuf 自己封装的一个“回调函数对象”（可以把它直接等价成 C++11 里的 std::function<void()>
    //注意把未使用的形参名注释掉，避免 -Wextra报 unused parameter警告
    void MprpcController::NotifyOnCancel(google::protobuf::Closure*) {}

    //设置/读取超时毫秒数
    void MprpcController::SetTimeoutMs(int timeout_ms)
    {
        if(timeout_ms > 0)
            _timeout_ms = timeout_ms;
    }

    int MprpcController::TimeoutMs()const
    {
        return _timeout_ms;
    }
}
