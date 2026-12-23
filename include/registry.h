#pragma once
#include "connection_pool.h"
#include <algorithm>
#include <arpa/inet.h>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace mprpc
{
    using Endpoint = std::pair<std::string,std::uint16_t>;//地址类型
    enum class Policy //负载均衡策略
    {
        RoundRobin,
        Random
    };

    struct Node //一个服务器节点
    {
        const std::string ip; //目标ip，保存目标服务器IP
        const std::uint16_t port; //目标端口，保存目标服务器端口
        ConnectionPool pool; //该节点共享连接池，仅同一节点的请求之间共享
        Node(const std::string& host,std::uint16_t p)//构造节点
            :ip(host)
            ,port(p)
            {}
    };

    class Registry //定义节点管理类
    {
        private:
            std::mutex _mutex; //保护节点列表和选择策略
            std::vector<std::shared_ptr<Node>> _nodes; //缓存服务节点
            std::size_t _next = 0; //轮询下一次选择的下标
            Policy _policy = Policy::RoundRobin; //默认轮询策略
        public:
            Registry(const std::string& ip,std::uint16_t port) //接收初始服务器
            {
                //初始化单节点列表，构造时没有旧缓存可回退
                if(!Update({{ip,port}},Policy::RoundRobin))
                    throw std::invalid_argument("invalid initial IPv4 endpoint");
            }

            bool Update(const std::vector<Endpoint>& list,Policy policy)//接收新列表和负载均衡策略
            {
                if(list.empty()) //拒绝空列表
                    return false; //保留原有缓存
                std::vector<std::shared_ptr<Node>> fresh; //创建临时节点列表

                std::lock_guard<std::mutex> lock(_mutex);//保护共享数据

                for(const auto& endpoint : list)
                {
                    // C++17 下使用普通局部变量，供下方比较节点的 lambda 捕获。
                    const auto& ip = endpoint.first;
                    const auto port = endpoint.second;
                    in_addr addr{};//保存转换后的IPV4地址

                    // inet_pton 只读到首个空字符，不能让非法后缀混入缓存。
                    if(!port || ip.find('\0') != std::string::npos
                       || inet_pton(AF_INET,ip.c_str(),&addr) != 1)//检查IP和端口是否合法
                    {
                        return false; //非法列表不覆盖旧缓存
                    }
                    auto same = [&](const auto& n) //定义节点比较条件
                    {
                        return n->ip == ip && n->port == port;//ip和端口都相同
                    };
                    if(std::any_of(fresh.begin(),fresh.end(),same)) //判断新列表中是否重复
                        continue; //跳过重复节点
                    auto it = std::find_if(_nodes.begin(),_nodes.end(),same);//在旧列表中查找节点
                    fresh.push_back(it == _nodes.end()//判断是否存在
                        ? std::make_shared<Node>(ip,port) //新节点，创建对象
                        : *it);//旧节点，复用原连接池
                }
                // 相同快照重复刷新时保留轮询进度，避免每次都选中第一个节点。
                if(fresh != _nodes)
                {
                    _nodes.swap(fresh);//替换节点列表
                    _next = 0;//重置轮询下标
                }
                _policy = policy; //更新负载均衡策略

                return true; //更新成功
            }

            std::shared_ptr<Node> Pick() //返回选择的服务器节点（负载均衡算法）
            {
                std::lock_guard<std::mutex> lock(_mutex);//保护列表和轮询下标

                if(_policy == Policy::Random) //判断是否使用随机策略
                {
                    thread_local std::mt19937 rng
                    {
                        std::random_device{}()//每个线程独立的随机引擎
                    };

                    std::uniform_int_distribution<std::size_t> dist(0,_nodes.size() - 1);//设置合法随机下标范围
                    return _nodes[dist(rng)];//随机返回一个节点
                }
                auto node = _nodes[_next];//轮询取得当前节点
                _next = (_next + 1) % _nodes.size();//计算下一次选择的下标
                return node; //返回shared_ptr副本
            }

    };
}
