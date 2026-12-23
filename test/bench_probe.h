#pragma once
#include <chrono>
#include <cstddef>

// 仅 bench_ab 使用。启动线程前完成配置，此后只读。每个调用线程独立计时。
namespace mprpc::bench {
inline bool reuse = true;
inline std::size_t slots = 4;
inline thread_local double lease_us = 0;

class LeaseTimer {
    using Clock = std::chrono::steady_clock;
    Clock::time_point start = Clock::now();
public:
    ~LeaseTimer() {
        lease_us = std::chrono::duration<double, std::micro>(Clock::now()-start).count();
    }
};
}
