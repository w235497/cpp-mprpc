#全局项目设定
cmake_minimum_required(VERSION 3.16)
project(cpp_mprpc LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Threads REQUIRED) #查找系统线程库

#定位装在~/.local里面的Protobuf
set(LOCAL_PREFIX "$ENV{HOME}/.local")#读取环境变量HOME，拼出无suduo安装前缀/home/wsh/.local
#去～./local/lib或lib64下找libprotobuf.so，找不到就REQUIRED报错
find_library(PROTOBUF_LIB NAMES protobuf HINTS "${LOCAL_PREFIX}/lib" "${LOCAL_PREFIX}/lib64" REQUIRED)
#去～/lib.local/include下找google/protobuf/service.h所在的头文件根目录
find_path(PROTOBUF_INC NAMES google/protobuf/service.h HINTS "${LOCAL_PREFIX}/include" REQUIRED)
#从完整路径 /home/wsh/.local/lib/libprotobuf.so 截取出目录 /home/wsh/.local/lib（给下面 RPATH 用
get_filename_component(PROTOBUF_LIB_DIR "${PROTOBUF_LIB}" DIRECTORY)

#编译第一层静态库
#把 protoc 自动生成的两个 .pb.cc 打包成静态库 build/libmprpc_proto.a
add_library(mprpc_proto STATIC
    proto/rpc_header.pb.cc
    proto/user.pb.cc
)
#  PUBLIC 暴露 proto/ 和 Protobuf 头文件目录（凡是链接 mprpc_proto 的都能直接 #include "user.pb.h"）
target_include_directories(mprpc_proto PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/proto
)
target_include_directories(mprpc_proto SYSTEM PUBLIC ${PROTOBUF_INC})
#PUBLIC 传递 libprotobuf.so 和 -pthread
target_link_libraries(mprpc_proto PUBLIC ${PROTOBUF_LIB} Threads::Threads)
set_target_properties(mprpc_proto PROPERTIES
    INTERFACE_LINK_OPTIONS "-Wl,-rpath,${PROTOBUF_LIB_DIR}"
)

#把我们手写的框架源码编成一个“静态库” libmprpc_core.a
#核心RPC框架静态库(后续新增的controller.cc/rpc_provider.cc等都在这里)
add_library(mprpc_core STATIC
    src/codec.cc
    src/controller.cc
    src/rpc_provider.cc
    src/socket.cc
    src/rpc_server.cc
    src/worker_pool.cc
    src/client_io.cc
    src/mprpc_channel.cc
)

#告诉编译器去哪里找头文件，CMAKE_CURRENT_BINARY_DIR是CMake内置变量，自动展开为当前CMakeLists.txt所在目录
target_include_directories(mprpc_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# 让mprpc_core依赖前面编好的Protobuf静态库mprpc_proto
add_executable(test_dispatch test/test_dispatch.cc)
target_link_libraries(test_dispatch PRIVATE mprpc_core)
target_link_libraries(mprpc_core PUBLIC mprpc_proto)

#只在编译mprpc_core自己的源码(src/codec.cc等)时开启严格告警检查
#用PRIVATE:不强制嫁给外面等测试程序
target_compile_options(mprpc_core PRIVATE -Wall -Wextra -Wpedantic)

#声明生产前面的可执行文件build/test_codec,源码是test/test_code.cc
add_executable(test_codec test/test_codec.cc)

#让test_codec 链接mprpc_core
target_link_libraries(test_codec PRIVATE mprpc_core)

# 第 11 关：构建时真正链接 RpcServer，避免只跑离线测试漏掉依赖。
enable_testing()
add_test(NAME codec COMMAND test_codec)
add_test(NAME dispatch COMMAND test_dispatch)
add_executable(test_rpc_server test/test_rpc_server.cc)
target_link_libraries(test_rpc_server PRIVATE mprpc_core)
add_test(NAME rpc_server COMMAND test_rpc_server)
set_tests_properties(rpc_server PROPERTIES TIMEOUT 20)
add_executable(user_server test/user_server.cc)#编译服务端可执行程序
target_link_libraries(user_server PRIVATE mprpc_core)#链接RPC核心框架库
add_executable(user_client test/user_client.cc) #将客户端源码编译为可执行程序
target_link_libraries(user_client PRIVATE mprpc_core) #链接RPC核心静态库
add_executable(test_channel_errors test/test_channel_errors.cc) # 81：创建异常测试可执行程序
target_link_libraries(test_channel_errors PRIVATE mprpc_core) # 82：链接RPC核心库
add_test(NAME channel_errors COMMAND test_channel_errors) # 83：注册到CTest
set_tests_properties(channel_errors PROPERTIES TIMEOUT 20) # 84：整个测试最多运行20秒
add_executable(bench_rpc test/bench_rpc.cc) # 85：创建RPC性能压测程序
target_link_libraries(bench_rpc PRIVATE mprpc_core) # 86：链接核心RPC框架

# 第 18 关：连接池容量、等待超时、坏连接淘汰与正常响应后的连接复用
add_executable(test_connection_pool test/test_connection_pool.cc)
target_link_libraries(test_connection_pool PRIVATE mprpc_core)
add_test(NAME connection_pool COMMAND test_connection_pool)
set_tests_properties(connection_pool PROPERTIES TIMEOUT 15)

# 第 20 关：异步客户端示例
add_executable(async_client test/async_client.cc)
target_link_libraries(async_client PRIVATE mprpc_core)

# 真实回环 TCP 测试，检查异步并发、排队超时和队满拒绝
add_executable(test_async_channel test/test_async_channel.cc)
target_link_libraries(test_async_channel PRIVATE mprpc_core)
add_test(NAME async_channel COMMAND test_async_channel)
set_tests_properties(async_channel PROPERTIES TIMEOUT 20)

# 第 21 关：用两个真实回环 TCP 节点验证负载均衡与缓存更新
add_executable(test_nodes test/test_nodes.cc)
target_link_libraries(test_nodes PRIVATE mprpc_core)
add_test(NAME nodes COMMAND test_nodes)
set_tests_properties(nodes PROPERTIES TIMEOUT 15)

# 第 22 关：同一套框架源码独立构建压测程序，开关与计时不进入正式库。
get_target_property(BENCH_CORE_SOURCES mprpc_core SOURCES)
add_executable(bench_ab test/bench_ab.cc ${BENCH_CORE_SOURCES})
target_link_libraries(bench_ab PRIVATE mprpc_proto)
target_include_directories(bench_ab PRIVATE include test)
target_compile_definitions(bench_ab PRIVATE MPRPC_BENCHMARK)
target_compile_options(bench_ab PRIVATE -Wall -Wextra -Wpedantic)

# 第 23 关：同一进程内逐轮检查连接、停机和析构后的 fd。
add_test(NAME fd_lifecycle COMMAND test_rpc_server --fd-lifecycle)
set_tests_properties(fd_lifecycle PROPERTIES TIMEOUT 30)
