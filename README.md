# cpp-mprpc

一个基于 **C++17、Protobuf 和 Linux TCP** 的轻量级 RPC 框架。客户端通过生成的 Stub 调用远端方法，服务端用单线程 `epoll` 处理网络事件，把业务交给有界线程池。网络层直接使用 Linux 系统调用，无需 Muduo 或外部注册中心。

仓库提供可运行的 `Login` 示例、8 组自动化测试和短连接与长连接的对照实验。沿着这个示例，可以看到一次函数调用如何变成 **51 字节的请求**，再变回一个 `LoginResponse`。

[快速开始](#快速开始) · [调用链](#调用链) · [帧格式](#帧格式) · [客户端用法](#客户端用法) · [服务端接入](#服务端接入) · [测试](#测试) · [性能实验](#性能实验) · [适用边界](#适用边界) · [源码导航](#源码导航)

**实验摘要**　单机回环、4 并发、同一组 Login 小报文下，三批实验的连接复用吞吐量为短连接的 **4.43～5.81 倍**。在 16 并发下，增加连接名额使 P99 降低约 93%～94%，但 P50 上升。详见[实验条件与逐轮数据](#性能实验)。

## 快速开始

### 依赖与构建

验证环境为 Ubuntu 22.04 x86-64、GCC 11.4、CMake 3.22.1、Protobuf 3.12.4。项目使用 `epoll`、`eventfd` 和 `/proc`，请在 Linux 上运行。压测脚本只使用 Python 3 标准库。

在 Ubuntu 22.04 上可通过系统包安装依赖。已有工具链时可直接构建。

```bash
sudo apt-get update
sudo apt-get install -y git build-essential cmake libprotobuf-dev protobuf-compiler python3
```

```bash
git clone https://github.com/w235497/cpp-mprpc.git
cd cpp-mprpc
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j 6
ctest --test-dir build --output-on-failure
```

仓库已包含 `proto/*.pb.h` 和 `proto/*.pb.cc`。CMake 直接编译这些文件，优先在 `$HOME/.local` 下查找 Protobuf，也会搜索系统路径。修改协议或遇到生成代码版本不匹配时，使用与本机 C++ 头文件和库配套的 `protoc` 重新生成。这会覆盖两份协议对应的生成文件。

```bash
protoc --version
protoc -I proto --cpp_out=proto proto/rpc_header.proto proto/user.proto
cmake --build build -j 6
```

### 跑通一次登录

在仓库根目录打开两个终端。**终端 A** 启动服务端并保持运行。

```bash
./build/user_server
```

```text
[RpcProvider] 注册方法 UserServiceRpc::Login
Listening on 127.0.0.1:8000
```

**终端 B** 先发同步请求，再运行异步示例。账号和密码是示例里的固定测试值。

```bash
printf 'weisihao 123456\n' | ./build/user_client
./build/async_client
```

```text
请输入测试用户名和密码,用空格分隔
登录成功 | errcode=0 | login ok
Login returned
login ok
```

输入错误密码可以验证业务失败分支。

```bash
printf 'weisihao wrong\n' | ./build/user_client
echo $?
```

此时客户端打印 `登录失败 | errcode=1 | invalid username or password`，进程退出码是 `2`。收到合法响应说明这次通信成功，密码校验结果由业务层给出。

| `user_client` 退出码 | 含义 | 排查入口 |
|---|---|---|
| `0` | 登录成功 | `resp.success()` 为真 |
| `1` | RPC 调用失败 | 先看 `ctl.ErrorText()` 和服务端监听地址 |
| `2` | 服务端拒绝本次登录 | 查看 `resp.result()` |
| `3` | 输入不完整 | 用户名和密码用空格分隔 |

服务端支持 `./build/user_server [port [workers]]`，默认端口 `8000`、4 个 Worker。端口 `0` 由内核分配，启动日志会打印实际端口。两个示例客户端均固定连接 `127.0.0.1:8000`。只运行测试或自动压测无需手动启动服务端。

> 两次启动 `user_client` 会创建两个进程。观察连接复用时，请在同一个进程中复用 Channel，例如运行 [fd 生命周期测试](test/test_rpc_server.cc) 或 [A/B 压测](#性能实验)。

## 调用链

```mermaid
sequenceDiagram
    participant C as Stub / Channel
    participant I as RpcServer · I/O 线程
    participant W as Worker / RpcProvider
    C->>C: 选节点、编码、借连接
    C->>I: TCP 请求帧（51 B）
    I->>I: 追加到读缓冲，拆出完整帧
    I->>W: 提交请求及 fd、conn_id
    W->>W: Dispatch → Login → done.Run()
    W-->>I: 完成队列放入响应，eventfd 唤醒
    I->>I: 复核连接身份，按可写事件发送
    I-->>C: TCP 成功响应帧（18 B）
    C->>C: 解析响应、归还连接、通知调用方
```

### 从网络字节到业务方法

| 步骤 | 源码入口 | 发生了什么 |
|---|---|---|
| 1. 调用 | [user_client.cc](test/user_client.cc) → [MprpcChannel::CallMethod](src/mprpc_channel.cc) | Stub 提供方法描述符，Channel 记录本次截止时间，按配置同步执行或提交任务。 |
| 2. 发包 | [Exchange](src/mprpc_channel.cc) → [client_io.cc](src/client_io.cc) | 序列化请求并借用节点连接。首次使用时非阻塞建连，`poll` 等待就绪，`SO_ERROR` 确认结果。 |
| 3. 拆包 | [RpcServer::HandleIO / SubmitNext](src/rpc_server.cc) → [Codec::Decode](src/codec.cc) | 从连接读缓冲取一帧。数据不足时保留已读字节，重新监听 `EPOLLIN`。 |
| 4. 分发 | [RpcProvider::Dispatch](src/rpc_provider.cc) → [UserService::Login](test/user_server.cc) | 从两层哈希表取得服务和方法描述符，按原型创建消息，解析参数，通过 `Service::CallMethod` 调用业务。 |
| 5. 回写 | [NotifyWakeup / DrainCompleted](src/rpc_server.cc) | Worker 把结果放入完成队列并写 `eventfd`。I/O 线程取出结果，核对连接身份并注册 `EPOLLOUT`。 |
| 6. 返回 | [RecvExact](src/client_io.cc) → [Exchange](src/mprpc_channel.cc) | 先读 4 字节长度，再读满正文。成功解析后才将连接标为可复用。 |

### 为什么由 I/O 线程统一回写

- **同一连接按序处理。** 客户端通信 fd 使用 `EPOLLONESHOT`。每条连接同时最多投递一个业务任务。响应全部写完后先检查读缓冲里有没有下一帧，再决定是否等待新数据。这样即使两个请求一起到达，第二个请求也不会因缺少新的可读通知而停住。
- **跨线程传递结果。** Worker 持有请求数据、fd 和连接编号，不直接操作连接对象。`eventfd` 只负责唤醒，响应字节保存在完成队列中。I/O 线程在锁内交换队列，在锁外处理回包。
- **旧任务不能写入新连接。** 如果旧连接的 fd 被内核重新分配，旧任务携带的 `conn_id` 与当前连接不符，I/O 线程丢弃结果。
- **部分写入保留进度。** 例如待发 18 字节，第一次 `send` 只接受了 8 字节，写缓冲保留后 10 字节，下次可写时继续。

## 帧格式

外层固定长度字段均为 **4 字节无符号整数，网络字节序（大端）**。`RpcHeader` 和业务消息内部由 Protobuf 编码。TCP 没有消息边界，一次 `recv` 可能只得到部分帧，也可能得到多帧。

```text
请求   [ total_len : 4 ][ header_len : 4 ][ RpcHeader ][ args ]
响应   [  body_len : 4 ][             Response               ]
```

`total_len = 4 + header_len + args_size`，不计自身的 4 字节。`body_len` 只统计响应正文。服务名、方法名以及参数长度由 [rpc_header.proto](proto/rpc_header.proto) 定义。

**示例输入 `weisihao 123456` 的字节账本**（偏移从 0 开始）

| 请求偏移 | 长度 | 内容 |
|---|---:|---|
| 0–3 | 4 B | `00 00 00 2f`，后续还有 47 字节 |
| 4–7 | 4 B | `00 00 00 19`，头部占 25 字节 |
| 8–32 | 25 B | `service_name = UserServiceRpc`，`method_name = Login`，`args_size = 18` |
| 33–50 | 18 B | 编码后的 `LoginRequest`，包括用户名和密码 |

本次请求是 `4 + 4 + 25 + 18 = 51 B`。成功响应的长度字段为 `00 00 00 0e`，加上 14 字节的 `LoginResponse` 共 18 字节。换一组输入或错误消息，大小就可能改变。

[解码器](src/codec.cc) 先检查 `4 ≤ total_len ≤ 128 MiB`，再计算剩余长度，避免无符号下溢。收到整帧后检查 `header_len ≤ total_len - 4`、头部可解析、`args_size` 与实际剩余字节数相等。客户端也拒绝超过 128 MiB 的响应正文。

| 解码状态 | 服务端动作 |
|---|---|
| `kIncomplete` | 保留缓冲，等待后续数据 |
| `kOk` | 只消费当前帧，向线程池提交业务 |
| `kInvalid` / `kTooLarge` | 关闭对应连接，避免继续按错误边界解释字节流 |

## 客户端用法

### 同步调用与错误处理

以下函数可以放入调用方的 C++ 文件。复用传入的 Channel，使同一节点的多次调用共享连接池。完整可执行示例见 [user_client.cc](test/user_client.cc)。

```cpp
#include "controller.h"
#include "mprpc_channel.h"
#include "user.pb.h"
#include <iostream>

int CheckLogin(mprpc::MprpcChannel& channel) {
    demo::UserServiceRpc_Stub stub(&channel);
    mprpc::MprpcController ctl;
    ctl.SetTimeoutMs(1500);

    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    demo::LoginResponse resp;

    // 这里的 Login 只比较两个字符串，可以安全重复执行。
    ctl.EnableRetriesForNextIdempotentCall();
    stub.Login(&ctl, &req, &resp, nullptr);
    if (ctl.Failed()) {
        std::cerr << ctl.ErrorText() << '\n';
        return 1;
    }
    return resp.success() ? 0 : 2;
}
```

**超时预算**在 `CallMethod` 入口按 `steady_clock` 计算。默认 3,000 ms，示例设为 1,500 ms。排队、借连接、建连、发送、接收、退避都消耗同一份预算。任务出队时会检查是否已经过期。截止时间限制网络等待和继续尝试的机会，无法中断已执行的服务端业务，也不保证回调恰好在截止时刻触发。

**重试授权**只对下一次调用生效。默认不重试。授权后最多尝试 3 次，前两次各限制在剩余预算和 400 ms 中较小的一个值，最后一次使用剩余预算。两次退避依次为 10 ms 和 20 ms，等待期间不持有连接。

| 现象 | 当前处理 |
|---|---|
| 建连被拒绝、连接重置、读写超时、对端提前关闭等暂时性错误 | 仅在已授权且预算允许时重试，每次重新选择节点 |
| 等待连接名额超时、响应过大、反序列化失败 | 本次调用失败，不自动重试 |
| RPC 正常返回，密码不匹配 | 把业务结果交给调用方，连接仍可复用 |

> 客户端超时后，服务端可能已经完成写操作。框架没有请求去重机制，涉及扣款、创建订单等副作用的调用不能直接套用上面的重试配置。

### 异步调用与节点更新

下面的函数把结果通过 `FutureDone` 交还调用线程。可与上面的代码放在同一文件中。完整示例见 [async_client.cc](test/async_client.cc) 和 [双节点测试](test/test_nodes.cc)。

```cpp
bool CheckLoginAsync(mprpc::MprpcChannel& channel) {
    demo::UserServiceRpc_Stub stub(&channel);
    mprpc::MprpcController ctl;
    demo::LoginRequest req;
    req.set_name("weisihao");
    req.set_pwd("123456");
    demo::LoginResponse resp;
    mprpc::FutureDone done;
    auto ready = done.GetFuture();

    stub.Login(&ctl, &req, &resp, &done);
    // 在这里可以做与返回值无关的工作。
    ready.get();
    return !ctl.Failed() && resp.success();
}
```

- **异步执行条件**：创建 `mprpc::MprpcChannel channel("127.0.0.1", 8000, 4, 64)`，后两个参数分别是客户端线程数和队列容量。只有配置了线程池且 `done` 非空才异步提交。默认线程数为 0，默认队列容量为 64。
- **完成通知**：`GetFuture()` 取得 `std::future<void>`，每次调用使用独立的完成对象。队列满或线程池已停止时，提交线程设置 `client queue full or stopped` 并直接执行回调。
- **对象生命周期**：请求、响应、控制器、回调及 Channel 必须在调用期间有效。不同在途请求不要共享可变消息和控制器。不要在 Worker 回调中销毁所属 Channel。
- **节点更新**：`UpdateNodes` 接收 IPv4 地址和端口列表，默认轮询，也可选 `Policy::Random`。相同地址去重，保留未变节点的连接池。空列表或非法地址会返回 `false`，继续使用上一次有效列表。节点来源由调用方提供。

例如本机有两个提供相同服务的进程时，可以这样配置共享 Channel。

```cpp
mprpc::MprpcChannel channel("127.0.0.1", 8000, 4, 64);
const bool updated = channel.UpdateNodes(
    {{"127.0.0.1", 8000}, {"127.0.0.1", 8001}},
    mprpc::Policy::RoundRobin);
```

每个节点在同一个 Channel 内默认有 **4 个连接名额**，按需建连。`ConnectionPool::Lease` 让一次调用独占一个名额。只有收到完整且可解析的响应才调用 `MarkReusable()`，其他路径由析构函数关闭不可靠的 Socket 并归还名额。业务失败也可以有合法的响应。

## 服务端接入

添加新方法时，可沿 [user.proto](proto/user.proto) 和 [user_server.cc](test/user_server.cc) 的写法完成以下步骤。

1. 定义请求、响应和 `service`，保留 `option cc_generic_services = true;`，以生成 C++ 服务基类和 Stub。
2. 重新运行 `protoc`。若增加了新的 `.proto` 文件，还要将对应的 `.pb.cc` 加入 [CMakeLists.txt](CMakeLists.txt) 的 `mprpc_proto` 目标。
3. 继承生成的服务类并实现方法。填写响应后在方法返回前调用一次 `done->Run()`。服务端的回调和消息由当前 `Dispatch` 管理，不能保存起来稍后调用。
4. 在启动事件循环前调用 `provider.NotifyService(&service)`。Provider 保存非拥有指针，服务对象和 Provider 都要活到所有 Worker 退出。不同连接可能同时调用同一个服务对象，共享业务状态需要自行同步。
5. 用 `RpcServer::Init` 绑定地址，检查返回值，再调用 `Run()`。需要程序化停机时，由其他线程调用 `Stop()`，等待事件循环退出后再析构服务端。示例进程未把终端信号接入 `Stop()`。

| 资源 | 默认值或限制 | 达到限制后的行为 |
|---|---|---|
| 服务端 Worker / 待处理队列 | 4 个线程 / 1,024 个排队任务 | 拒绝新任务，关闭对应连接 |
| 在途请求字节预算 | 256 MiB | 按服务名、方法名和参数字节数累计，超预算拒绝提交 |
| 待回写响应字节预算 | 256 MiB | 超预算时丢弃该结果并关闭对应连接 |
| 停机排空 | 最多给在途任务约 3 秒的网络回写窗口 | 停止接收新连接及投递新任务，随后清理连接。析构仍会等待业务线程退出 |

字节预算不覆盖所有连接的读缓冲、临时序列化对象和内核缓冲，不能当作进程内存上限。

## 测试

CTest 注册了 8 组测试。网络测试使用回环地址和动态端口，无需另起 `user_server`。

| CTest 名称 | 覆盖场景 |
|---|---|
| [codec](test/test_codec.cc) | 单帧、半包、三帧粘包、异常大帧及长度下溢 |
| [dispatch](test/test_dispatch.cc) | 离线注册与反射调用、错误密码、未知方法 |
| [rpc_server](test/test_rpc_server.cc) | 并发、流水请求顺序、半关闭、业务异常、停机排空 |
| [channel_errors](test/test_channel_errors.cc) | 读响应超时、短读断连、重试与共享截止时间 |
| [connection_pool](test/test_connection_pool.cc) | 容量、等待唤醒、故障连接淘汰、合法业务失败后的复用 |
| [async_channel](test/test_async_channel.cc) | 异步结果匹配、队列拒绝、排队超时 |
| [nodes](test/test_nodes.cc) | 双节点轮询、随机选择、缓存更新、移除节点和重试 |
| [fd_lifecycle](test/test_rpc_server.cc) | 同进程创建和销毁 100 轮服务端，完成 200 次登录并逐轮核对 fd 快照 |

```bash
# 只检查超时、多节点和资源回收
ctest --test-dir build -R '^(channel_errors|nodes|fd_lifecycle)$' --output-on-failure

# 查看每一轮 fd 的变化
./build/test_rpc_server --fd-lifecycle

# 需要 Clang、相应的 Sanitizer 运行库，建议同时安装 llvm-symbolizer
bash test/run_sanitizers.sh
```

[检测脚本](test/run_sanitizers.sh) 在 `build/sanitize-clang14` 独立构建，开启 ASan、LSan 和 UBSan，保留调试符号和帧指针。为兼容验证环境中的 Clang 14，检测版关闭 PIE，普通构建不受影响。

一次直接运行的 fd 记录如下。客户端和服务端在同一进程，一条 TCP 连接的两端都计入。

| 启动前 | 初始化 | 首次登录 | 再次登录 | 双端断开 | 事件循环退出 | 服务端析构 |
|---:|---:|---:|---:|---:|---:|---:|
| 3 | 6 | 8 | 8 | 6 | 5 | 3 |

循环退出后，`epoll` 和 `eventfd` 仍由服务端对象持有，析构时才关闭。CTest 可能额外持有日志 fd，所以测试按本轮基线核对 fd 编号和目标。Sanitizer 只能检查执行过的路径，这些测试也不覆盖所有线程竞争。

## 性能实验

### 如何复现

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j 6

# 只对比短连接和复用，分别测试 1、4 个客户端线程
python3 test/run_bench.py --suite ab --seconds 2 --rounds 3

# 完整实验，包含并发数、连接名额和服务端 Worker 数量对照
python3 test/run_bench.py --suite full --seconds 2 --rounds 3
```

[运行脚本](test/run_bench.py) 为每组实验启动独立的服务端和客户端，自动分配端口，在 `build-release/bench-results/` 下创建时间戳目录。`runs.csv` 记录每轮数据，`medians.csv` 按配置取各列中位数，`meta.json` 保存构建信息，`errors.log` 记录用例及标准错误。只想研究连接名额或 Worker 数量时，分别使用 `--suite slots` 或 `--suite workers`。

[bench_ab](test/bench_ab.cc) 在独立目标中编译同一套框架源码，用 `MPRPC_BENCHMARK` 启用[计时探针](test/bench_probe.h)和容量开关。`short` 和 `pool` 使用相同的借还路径与名额限制，区别是成功后是否保留 TCP 连接。调大名额只影响压测目标。

### 实验条件与统计方法

- Ubuntu 22.04，Intel Xeon Gold 6330，56 个逻辑 CPU，GCC 11.4，Release `-O3 -DNDEBUG`。客户端和服务端运行在同一台机器上，通过 `127.0.0.1` 通信。
- 单节点 `Login`，业务只比较两个字符串。客户端按配置启动调用线程，共享一个 Channel，每个线程一次发出一个同步请求，收到响应后立即发下一次。超时 1,500 ms，关闭重试。
- 每线程先预热 100 次，再统一开始计时。每种配置运行 3 轮，每轮发起请求 2 秒，最后一批等待完成后计入实际时长。以下每个指标均为同一配置 3 轮的中位数。
- QPS 为成功调用数除以实测秒数。每轮合并所有线程的成功样本后排序，按向上取整的排名取 P50、P95 和 P99。每约 25 ms 从 `/proc` 采样 CPU、RSS 和 fd，线程 CPU 的 100% 约等于一个逻辑核。
- [批次 A](docs/bench/a.csv) 与 [批次 B](docs/bench/b.csv) 为 2026-12-23 的两次开发期实测。[批次 C](docs/bench/c.csv) 为 2026-12-24 从提交 [1227b74](https://github.com/w235497/cpp-mprpc/commit/1227b74f70aa7e6c326f37d77c5374a1ec5bd3e1) 重新构建的复测。每批 13 种配置，共 39 轮。三个 CSV 保留逐轮结果，均未记录超时或失败。

### 实验一 · 连接复用能省下多少开销

固定 4 个客户端线程、4 个连接名额和 4 个服务端 Worker。这里的倍率为长连接 QPS 除以同批短连接 QPS。

| 批次 | 短连接 QPS | 长连接 QPS | 吞吐倍率 | 短连接 P99 | 长连接 P99 |
|---|---:|---:|---:|---:|---:|
| A | 16,717 | 85,064 | 5.09× | 1,549 μs | 62 μs |
| B | 20,206 | 89,468 | 4.43× | 1,583 μs | 59 μs |
| C | 17,319 | 100,537 | 5.81× | 1,654 μs | 55 μs |

这组小请求中，每次调用都建连和关闭的开销很明显。三批实验都显示复用连接提升了吞吐量，并降低了 P99。具体倍率会随机器负载、报文大小和网络条件变化。

### 实验二 · 更多并发为什么让尾部请求变慢

固定每节点 4 个连接名额和 4 个服务端 Worker，扫描 1、4、8、16、32、64 个调用线程。

![三批压测的并发曲线。超过四个线程后吞吐量未持续增长，64 并发时 P99 达到约 13 至 15 毫秒。](docs/bench/concurrency.png)

以批次 C 为例，4 并发时 P99 为 55 μs，16 并发时接近 4 ms。16 个线程共享 4 个名额时，所有成功调用的累计耗时中，约 **75% 用于借连接**。只看最慢的 1% 请求，这个占比约为 **99.3%**。借连接计时包含加锁、条件变量等待和取出 Socket，不能单独解释为互斥锁开销。

固定 16 个调用线程，仅把压测客户端的每节点容量从 4 改成 16，得到以下对照。

| 批次 | QPS，4 → 16 个名额 | P50，4 → 16 个名额 | P99，4 → 16 个名额 |
|---|---:|---:|---:|
| A | 91,567 → 82,515 | 42 → 191 μs | 4.084 → 0.265 ms |
| B | 77,744 → 86,859 | 47 → 187 μs | 4.268 → 0.286 ms |
| C | 95,366 → 90,618 | 41 → 173 μs | 3.998 → 0.253 ms |

**三批 P99 都下降约 93%～94%，P50 却都上升，吞吐量有升有降。** 放宽客户端名额能减少排队时间，同时也会让更多请求进入剩余调用链。选择容量时需要同时考虑典型延迟、长尾和吞吐量。

### 实验三 · 增加业务线程能否提高吞吐

固定 4 个客户端线程和 4 个连接名额，以下为批次 C 的长连接结果。

| 服务端 Worker 数 | 1 | 2 | 4 | 8 | 16 |
|---|---:|---:|---:|---:|---:|
| QPS | 89,044 | 98,439 | 100,537 | 100,025 | 84,541 |
| 主 I/O 线程 CPU | 99.7% | 98.0% | 99.6% | 99.6% | 99.3% |

在这个轻量业务下，增加 Worker 没有带来持续的吞吐增长。主 I/O 线程接近单核上限，值得继续分析收发、拆包和跨线程通知的耗时。当前数据只定位到线程级，无法判断哪个函数最耗时。

这些是短时、闭环、单机回环实验。跨机网络、持续到达的外部流量、慢业务和长时间稳定性需要另行测量。

## 常见问题

| 现象 | 建议检查 |
|---|---|
| 构建时出现 Protobuf 版本错误 | 检查 `protoc --version` 和 `CMakeCache.txt` 中的 `PROTOBUF_INC`、`PROTOBUF_LIB` 是否来自同一安装。切换依赖后在新的构建目录重新配置。 |
| `connect: Connection refused` | 确认服务端启动日志中的端口。使用端口 0 启动时，固定连接 8000 的示例客户端不会自动跟随。 |
| `pool timeout` | 借连接已耗尽本次尝试预算。先核查同一节点的并发量、慢响应和 `lease_pct`，再决定是否调整容量。 |
| `read body after 6 bytes: peer closed` | 客户端已读到长度前缀，但正文只收到 6 字节。当前连接会被丢弃，可用 [连接池测试](test/test_connection_pool.cc) 复现。 |
| `client queue full or stopped` | 异步任务未入队，检查客户端线程数、队列容量和提交速率。错误也会触发完成通知。 |

## 适用边界

| 设计选择 | 使用时需要注意 |
|---|---|
| 自定义 TCP 协议 | 使用 Protobuf 消息和通用服务接口，与 gRPC 线协议不兼容。路由使用服务短名，避免注册不同包下同名的服务。 |
| 每连接一个在途任务 | 支持连接复用和顺序流水请求。当前没有请求 ID，同一连接无法并行处理并乱序返回多个调用。 |
| 本地节点列表 | 由调用方刷新。没有外部服务发现、健康探测或自动熔断，重试也可能再次选择同一个节点。 |
| 错误传播 | 业务错误由响应消息表示。分发失败、异常或过载可能表现为断连，客户端无法从 EOF 还原服务端内部原因。 |
| 超时与取消 | 超时控制在客户端。`RpcController` 取消接口是占位实现，服务端没有请求取消或重复执行保护。 |
| 部署 | 示例只监听本机回环地址，演示凭据以明文传输。未实现 TLS、生产鉴权、慢连接空闲回收或全局连接数限制，适合受控环境下的开发和实验。 |

## 源码导航

| 关注点 | 入口 |
|---|---|
| 消息与服务契约 | [user.proto](proto/user.proto)、[rpc_header.proto](proto/rpc_header.proto) |
| 帧编解码与反射 | [codec.cc](src/codec.cc)、[rpc_provider.cc](src/rpc_provider.cc) |
| 服务端网络与任务调度 | [socket.cc](src/socket.cc)、[rpc_server.cc](src/rpc_server.cc)、[worker_pool.cc](src/worker_pool.cc) |
| 客户端调用与超时 | [mprpc_channel.cc](src/mprpc_channel.cc)、[controller.h](include/controller.h)、[client_io.cc](src/client_io.cc) |
| 节点选择与连接复用 | [registry.h](include/registry.h)、[connection_pool.h](include/connection_pool.h) |
| 构建与开发记录 | [CMakeLists.txt](CMakeLists.txt)、[实现路线与进度](docs/ROADMAP.md) |

第一次读代码可以从 [离线分发测试](test/test_dispatch.cc) 开始，先看字节如何还原为业务参数，再看 [真实 TCP 测试](test/test_rpc_server.cc) 如何把读写事件、Worker 和回包串起来。
