# cpp-mprpc

基于 C++17、Protobuf 与 Linux `epoll`/`poll` 从零实现的轻量级 RPC 框架，重点补齐长度前缀二进制帧、连接复用、超时重试、`std::future` 异步线程池、负载均衡与前后对比压测。

> 详细架构流水线与 24 关实现进度见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 运行时请求-响应流水线

```mermaid
flowchart TD
    S1["① 客户端业务调用<br/>stub.Login(&ctl, &req, &resp)"]
    S2["② MprpcChannel::CallMethod 截获调用<br/>同步 / std::future 异步 / done 回调"]
    S3["③ Registry 服务发现 + 负载均衡<br/>（轮询 / 随机 + 本地缓存）"]
    S4["④ Codec::Encode 二进制打包<br/>[4B总长][4B头长][RpcHeader][Args]"]
    S5["⑤ 连接池复用 TCP 发送<br/>+ poll 超时 + 有限重试"]
    S6["⑥ 服务端 epoll 收到字节流 → 连接读缓冲"]
    S7["⑦ Codec::Decode 拆包<br/>防粘包 / 半包 / 128MiB 恶意包"]
    S8["⑧ Worker 线程池 → RpcProvider 反射路由"]
    S9["⑨ 执行业务 UserService::Login() → done->Run()"]
    S10["⑩ 回写 [4B长度][Response] → 客户端解包返回"]

    S1 --> S2 --> S3 --> S4 --> S5
    S5 == "TCP 二进制帧" ==> S6
    S6 --> S7 --> S8 --> S9 --> S10
    S10 -. "失败/超时记录到 MprpcController" .-> S1
```
