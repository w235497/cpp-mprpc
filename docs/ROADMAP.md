# cpp-mprpc 架构流程图与 24 关实现路线

## 一、运行时请求-响应流水线

```mermaid
flowchart TD
    S1["① 客户端业务调用<br/>stub.Login(&ctl, &req, &resp)（第 15 关）"]
    S2["② MprpcChannel::CallMethod 截获调用<br/>支持同步 / std::future 异步 / done 回调（第 14, 20 关）"]
    S3["③ Registry 查目标 IP:Port + 负载均衡<br/>（轮询 / 随机 + 本地缓存兜底）（第 21 关）"]
    S4["④ Codec::Encode 打包成二进制帧<br/>[4B总长][4B头长][RpcHeader][Args]（第 2 关）"]
    S5["⑤ 客户端连接池复用 TCP 连接发送<br/>+ poll 超时控制 + 有限重试（第 13, 18, 19 关）"]

    S6["⑥ 服务端 epoll 收到字节流 → 写入连接读缓冲<br/>（RAII Socket + 非阻塞 I/O）（第 9, 10 关）"]
    S7["⑦ Codec::Decode 拆出完整请求帧<br/>处理粘包 / 半包 / 128MiB 恶意包（第 3, 4 关）"]
    S8["⑧ 丢给 Worker 线程池 → RpcProvider 反射路由<br/>按服务名/方法名动态构造 Req/Resp（第 6, 7, 11 关）"]
    S9["⑨ 执行服务端业务 UserService::Login()<br/>填好 LoginResponse，触发 done->Run()（第 12 关）"]
    S10["⑩ 服务端回写 [4B长度][Response] → 客户端解包填入 resp<br/>stub.Login() 返回，拿到最终结果！（第 14, 15 关）"]

    S1 --> S2 --> S3 --> S4 --> S5
    S5 == "TCP 网络发送请求帧" ==> S6
    S6 --> S7 --> S8 --> S9 --> S10
    S10 -. "失败/超时记录到 MprpcController（第 5, 16 关）" .-> S1
```

---

## 二、24 关分阶段实现流程图

```mermaid
flowchart TD
    P1["阶段一：契约与协议层（第 1–4 关）<br/>① .proto 契约 & CMake<br/>② Codec::Encode 打包机<br/>③ Codec::Decode 拆包机<br/>④ test_codec 粘包/半包/恶意包单测"]
    M1(["里程碑 1：二进制帧协议 100% 离线单测通过"])

    P2["阶段二：错误状态与反射引擎（第 5–8 关）<br/>⑤ MprpcController 错误状态本<br/>⑥ RpcProvider 服务注册哈希表<br/>⑦ Protobuf 反射动态路由 Dispatch<br/>⑧ test_dispatch 离线调通 Login"]
    M2(["里程碑 2：不走网络也能完成 Encode → 反射调用 → Response"])

    P3["阶段三：服务端网络引擎（第 9–12 关）<br/>⑨ RAII Socket 封装（非阻塞/防 fd 泄漏）<br/>⑩ 单线程 epoll 收包/拆包/回包<br/>⑪ 接入有界 Worker 线程池（I/O 与计算分离）<br/>⑫ user_server 监听 8000 端口启动"]
    M3(["里程碑 3：多线程 RPC 服务端独立运行就绪"])

    P4["阶段四：客户端与端到端联调（第 13–16 关）<br/>⑬ SendAll/RecvExact + poll 精准超时 + EINTR<br/>⑭ MprpcChannel::CallMethod 同步闭环<br/>⑮ user_client 跨进程跑通 stub.Login()<br/>⑯ 超时与断连异常边界测试"]
    M4(["里程碑 4：基础版同步 RPC 全链路跑通"])

    P5["阶段五：工业级改造提分（第 17–21 关）<br/>⑰ 短连接压测基线（记录优化前 QPS/P99）<br/>⑱ 长连接复用 / 连接池<br/>⑲ 有限次超时重试 + 指数退避<br/>⑳ 客户端有界线程池 + std::future 异步 / done 回调<br/>㉑ 多节点负载均衡 + 本地缓存兜底"]
    M5(["里程碑 5：具备连接复用、异步并发、超时重试与容错能力"])

    P6["阶段六：量化验收与上线（第 22–24 关）<br/>㉒ 优化前后 A/B 压测对比（QPS / P50 / P99）<br/>㉓ Clang ASan/UBSan 零内存与 fd 泄漏体检<br/>㉔ 完善 README.md 与压测报告"]
    M6(["最终成品：高标准 cpp-mprpc 开源仓库 + 真实压测数据"])

    P1 --> M1 --> P2 --> M2 --> P3 --> M3 --> P4 --> M4 --> P5 --> M5 --> P6 --> M6
```

---

## 三、24 关进度清单

- [x] 第 1 关：环境配置、`rpc_header.proto` / `user.proto` 与 `CMakeLists.txt`
- [x] 第 2 关：`include/codec.h` 与 `Codec::Encode` 二进制打包
- [x] 第 3 关：`Codec::Decode` 拆包（粘包 / 半包 / 无符号下溢 / 128MiB 拦截）
- [x] 第 4 关：`test/test_codec.cc` 协议单元测试
- [x] 第 5 关：`MprpcController` 错误与超时状态管理
- [x] 第 6 关：`RpcProvider::NotifyService` 服务与方法描述符注册
- [x] 第 7 关：`RpcProvider::Dispatch` Protobuf 反射动态路由
- [x] 第 8 关：`test/test_dispatch.cc` 离线端到端反射单测
- [x] 第 9 关：RAII `Socket` 封装（非阻塞、`SO_REUSEADDR`）
- [x] 第 10 关：单线程 `epoll` 服务端收发循环
- [x] 第 11 关：服务端有界 Worker 线程池（I/O 与计算分离）
- [x] 第 12 关：`test/user_server.cc` 服务端启动
- [x] 第 13 关：客户端 `SendAll`/`RecvExact` + `poll` 精准超时 + `EINTR`/`EAGAIN`
- [x] 第 14 关：`MprpcChannel::CallMethod` 同步调用闭环
- [x] 第 15 关：`test/user_client.cc` 跨进程联调 `Login`
- [x] 第 16 关：超时与断连异常边界测试
- [x] 第 17 关：短连接压测基线（QPS / P50 / P99）
- [x] 第 18 关：长连接复用 / 连接池
- [x] 第 19 关：有限次超时重试 + 指数退避
- [x] 第 20 关：客户端异步线程池 + `std::future` / `done` 回调
- [x] 第 21 关：多节点负载均衡（轮询/随机）+ 服务列表本地缓存
- [x] 第 22 关：保留 `test/bench_rpc.cc` 基线，新增 `test/bench_ab.cc` 对比短连接与长连接复用，扫描并发数、连接池容量和 Worker 数（Release 构建后运行 `python3 test/run_bench.py --suite full --seconds 2 --rounds 3`）
- [x] 第 23 关：Clang ASan/LSan/UBSan 与 fd 泄漏体检（`bash test/run_sanitizers.sh`，含同进程 100 轮连接复用与停机检查）
- [x] 第 24 关：[README](../README.md)、架构与运行说明、[压测报告](../README.md#性能实验)和已知限制

## 四、工程验收与下一阶段

第 27-1 阶段在 24 关开发后进行 A1–A4 工程验收，复用已有的测试、日志和性能数据。

- A1 构建与调试，复现一次 Login 并跟踪调用链。
- A2 性能对照，记录实验环境、负载、吞吐量与延迟。
- A3 故障复盘，保留复现步骤、修复和复测证据。
- A4 项目交付，整理文档、演示和可复查的验收材料。

验收后进入第 27-2 阶段 Apache Kvrocks，从 SET/GET 的调用链开始，逐步学习 C++ 源码和 RocksDB 存储实验。
