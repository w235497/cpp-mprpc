#include "mprpc_channel.h" // 01：引入RPC通信通道
#include "controller.h"    // 02：引入RPC控制器
#include "user.pb.h"       // 03：引入登录请求、响应和Stub
#include <algorithm>       // 04：使用std::sort进行排序
#include <chrono>          // 05：使用高精度时间间隔计算
#include <iomanip>         // 06：控制浮点数输出精度
#include <iostream>        // 07：输出压测结果
#include <vector>          // 08：保存每次RPC调用耗时

using Clock = std::chrono::steady_clock; // 10：定义单调时钟别名

double Percentile(const std::vector<double>& sorted, std::size_t p) // 12：计算百分位延迟
{
    const auto rank = (sorted.size() * p + 99) / 100; // 14：向上取整，得到排名
    return sorted.at(rank - 1); // 15：将排名转换为数组下标
}

int main() // 18：压测程序入口
{
    constexpr int warmup = 100; // 20：预热请求数量
    constexpr int total = 5000; // 21：正式压测请求数量
    mprpc::MprpcChannel channel("127.0.0.1", 8000); // 22：指定服务器地址
    demo::UserServiceRpc_Stub stub(&channel); // 23：创建客户端代理
    mprpc::MprpcController ctl; // 24：创建控制器
    ctl.SetTimeoutMs(1500); // 25：设置单次RPC超时时间
    demo::LoginRequest req; // 26：创建登录请求
    req.set_name("weisihao"); // 27：固定用户名
    req.set_pwd("123456"); // 28：固定密码
    demo::LoginResponse resp; // 29：创建响应对象
    auto login = [&]() { // 30：使用Lambda封装一次完整的登录操作
        stub.Login(&ctl, &req, &resp, nullptr); // 31：发起同步RPC调用
        return !ctl.Failed() && resp.success() && resp.result().errcode() == 0; // 32：判断是否真正成功
    };
    for (int i = 0; i < warmup; ++i) // 34：循环执行100次预热
    {
        if (!login()) // 36：执行一次登录并检查结果
        {
            std::cerr << "warmup failed: " << (ctl.Failed() ? ctl.ErrorText() : resp.result().errmsg()) << '\n'; // 38：输出失败原因
            return 1; // 39：预热失败，终止压测
        }
    }

    std::vector<double> us; // 43：保存每次成功请求的耗时，单位微秒
    us.reserve(total); // 44：提前预留5000个double的容量
    int failed = 0; // 45：统计失败次数
    double sum = 0; // 46：累计成功请求的总耗时
    const auto begin = Clock::now(); // 47：记录整轮压测开始时间
    for (int i = 0; i < total; ++i) // 48：执行5000次正式请求
    {
        const auto start = Clock::now(); // 50：记录单次请求开始时间
        const bool ok = login(); // 51：执行一次同步RPC调用
        const auto stop = Clock::now(); // 52：记录单次请求结束时间
        if (!ok) // 53：判断本次请求是否失败
        {
            ++failed; // 55：累计失败数量
            continue; // 56：失败请求不加入成功延迟样本
        }
        const double cost = std::chrono::duration<double, std::micro>(stop - start).count(); // 58：转换为微秒
        us.push_back(cost); // 59：保存本次延迟样本
        sum += cost; // 60：累计成功请求耗时
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count(); // 62：计算整轮实际耗时，单位秒
    std::cout << "ok=" << us.size() << " failed=" << failed << '\n'; // 63：输出成功和失败次数
    if (us.empty() || seconds <= 0) // 64：避免空数组计算百分位和除零
        return 1; // 65：无法得到有效统计结果
    std::sort(us.begin(), us.end()); // 66：按照耗时从小到大排序
    std::cout << std::fixed << std::setprecision(2) // 67：使用固定小数格式，保留两位小数
              << "QPS=" << static_cast<double>(us.size()) / seconds // 68：计算每秒成功请求数量
              << " avg_us=" << sum / static_cast<double>(us.size()) // 69：计算成功请求的平均延迟
              << " P50_us=" << Percentile(us, 50) // 70：计算P50
              << " P99_us=" << Percentile(us, 99) << '\n'; // 71：计算P99
    return failed == 0 ? 0 : 1; // 72：发送过程中有失败则返回非零状态
}
