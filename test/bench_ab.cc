// 第22关：固定时长的闭环压测。每个线程一次只发一个同步 RPC，所有线程共享同一节点。
#include "bench_probe.h"
#include "controller.h"
#include "mprpc_channel.h"
#include "user.pb.h"
#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
namespace probe = mprpc::bench;

unsigned number(std::string_view s, unsigned max) {
    unsigned n = 0;
    auto end = s.data()+s.size();
    auto r = std::from_chars(s.data(), end, n);
    if (r.ec!=std::errc{} || r.ptr!=end || !n || n>max)
        throw std::invalid_argument("invalid benchmark parameter");
    return n;
}

struct Sample { double total, lease; };
struct Stats {
    std::vector<Sample> ok;
    std::size_t timeout = 0, failed = 0;
    std::string first_error;
    Clock::time_point finished;
};

// 分位数按成功请求合并排序，取向上取整的排名，不对各线程的 P99 求平均。
std::size_t rankIndex(std::size_t count, unsigned percentile) {
    return (count * percentile + 99) / 100 - 1;
}
}

int main(int argc, char** argv) try {
    if (argc != 6) {
        std::cerr << "usage: bench_ab short|pool PORT CLIENTS SECONDS SLOTS\n";
        return 2;
    }
    const std::string mode = argv[1];
    if (mode!="short" && mode!="pool") throw std::invalid_argument("expected short or pool");
    probe::reuse = mode=="pool";
    const auto port = static_cast<std::uint16_t>(number(argv[2],65535));
    const auto clients = number(argv[3],64);
    const auto duration = std::chrono::seconds(number(argv[4],30));
    probe::slots = number(argv[5],64);
    constexpr int warmup = 100;
    mprpc::MprpcChannel channel("127.0.0.1",port);
    std::vector<Stats> results(clients);
    std::vector<std::thread> threads;
    std::mutex mutex;
    std::condition_variable cv;
    unsigned ready = 0;
    bool go = false, abort = false;
    Clock::time_point begin, stop;

    auto run = [&](Stats& stats) {
        demo::UserServiceRpc_Stub stub(&channel);
        mprpc::MprpcController ctl;
        ctl.SetTimeoutMs(1500);
        demo::LoginRequest req;
        req.set_name("weisihao");
        req.set_pwd("123456");
        demo::LoginResponse resp;
        auto login = [&] {
            stub.Login(&ctl,&req,&resp,nullptr);
            return !ctl.Failed() && resp.success() && resp.result().errcode()==0;
        };
        stats.ok.reserve(100000 / clients);
        bool warmed = true;
        for (int i=0; i<warmup; ++i) {
            if (!login()) {
                stats.first_error = ctl.Failed() ? ctl.ErrorText() : resp.result().errmsg();
                warmed = false;
                break;
            }
        }
        {
            std::unique_lock<std::mutex> lock(mutex);
            if (!warmed) abort = true;
            ++ready;
            cv.notify_all();
            cv.wait(lock,[&] { return go; });
            if (abort) return;
        }

        // 到点后停止发送新请求，最后一批仍等到返回，耗时计入本轮分母。
        while (true) {
            const auto start = Clock::now();
            if (start>=stop) break;
            probe::lease_us = 0;
            const bool success = login();
            const auto finish = Clock::now();
            if (success) {
                const double us = std::chrono::duration<double,std::micro>(finish-start).count();
                stats.ok.push_back({us,probe::lease_us});
            } else {
                const auto message = ctl.Failed() ? ctl.ErrorText() : resp.result().errmsg();
                if (stats.first_error.empty()) stats.first_error = message;
                if (ctl.Failed() && message.find("timeout")!=std::string::npos) ++stats.timeout;
                else ++stats.failed;
            }
        }
        stats.finished = Clock::now();
    };
    try {
        for (auto& stats : results) threads.emplace_back(run,std::ref(stats));
    } catch (...) {
        { std::lock_guard<std::mutex> lock(mutex); abort = go = true; }
        cv.notify_all();
        for (auto& t : threads) t.join();
        throw;
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock,[&] { return ready==clients; });
        std::cout << "BEGIN" << std::endl;
        begin = Clock::now();
        stop = begin + duration;
        go = true;
    }
    cv.notify_all();
    for (auto& t : threads) t.join();
    std::cout << "END" << std::endl;
    auto last = begin;
    std::vector<Sample> all;
    std::size_t timeouts=0, failures=0;
    for (const auto& stats : results) {
        if (!stats.first_error.empty()) std::cerr << stats.first_error << '\n';
        last = std::max(last,stats.finished);
        all.insert(all.end(),stats.ok.begin(),stats.ok.end());
        timeouts += stats.timeout;
        failures += stats.failed;
    }
    if (abort) throw std::runtime_error("warmup failed");
    const auto seconds = std::chrono::duration<double>(last-begin).count();
    const auto n = all.size();
    std::cout << std::fixed << std::setprecision(6)
              << "seconds=" << seconds << " ok=" << n << " timeout=" << timeouts
              << " failed=" << failures << " qps=" << n/seconds;
    if (n) {
        std::sort(all.begin(),all.end(),[](Sample a, Sample b){return a.total<b.total;});
        double total=0, lease=0, slowTotal=0, slowLease=0;
        for (std::size_t i=0; i<n; ++i) {
            total+=all[i].total;
            lease+=all[i].lease;
            if (i>=n*99/100) {
                slowTotal+=all[i].total;
                slowLease+=all[i].lease;
            }
        }
        std::cout << " avg_us=" << total/n << " p50_us=" << all[rankIndex(n,50)].total
                  << " p95_us=" << all[rankIndex(n,95)].total << " p99_us=" << all[rankIndex(n,99)].total
                  << " lease_us=" << lease/n << " lease_pct=" << 100*lease/total
                  << " slow1_lease_pct=" << 100*slowLease/slowTotal;
    }
    std::cout << std::endl;
    return !n || timeouts || failures ? 1 : 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 2;
}
