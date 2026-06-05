// ChatServer.cpp : 聊天服务器主程序入口
// 负责启动TCP服务（接收用户聊天连接）、gRPC服务（对接调度中心）、初始化与资源清理

#include "LogicSystem.h"
#include <csignal>
#include <thread>
#include <mutex>
#include "AsioIOServicePool.h"
#include "CServer.h"
#include "ConfigMgr.h"
#include "RedisMgr.h" 
#include "ChatServiceImpl.h"

using namespace std;

//程序退出标志、条件变量和互斥锁，用于优雅关闭
bool bstop = false;
std::condition_variable cond_quit;
std::mutex mutex_quit;

int main()
{
    // 获取全局配置管理器单例
    auto& cfg = ConfigMgr::Inst();
    // 读取当前聊天服务器的名称（配置文件中配置）
	auto server_name = cfg["SelfServer"]["Name"];

    try {
        // 获取Asio IO线程池单例，处理高并发网络IO
        auto pool = AsioIOServicePool::GetInstance();
        // 将当前服务器的在线登录人数重置为0，写入Redis，告知调度中心服务器空闲
		RedisMgr::GetInstance()->HSet(LOGIN_COUNT, server_name, "0");

        // ===================== 启动gRPC服务（对接Status调度中心） =====================
        // 拼接gRPC服务监听地址（IP+端口）
        std::string server_address(cfg["SelfServer"]["Host"] + ":" + cfg["SelfServer"]["Port"]);
        // 创建gRPC业务逻辑实现类
        ChatServiceImpl service;
        // gRPC服务器构建器
        grpc::ServerBuilder builder;

        // 设置监听端口和认证方式（无加密认证）
        builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
        // 注册gRPC业务服务
        builder.RegisterService(&service);
        // 构建并启动gRPC服务器
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());
        std::cout << "RPC Server listening on " << server_address << std::endl;

        // 创建独立线程运行gRPC服务，避免阻塞主线程的TCP服务
        std::thread  grpc_server_thread([&server]() {
            server->Wait();
            });

        // ===================== 启动TCP服务（接收用户聊天连接） =====================
        // Asio IO上下文，负责网络事件处理
        boost::asio::io_context  io_context;
        // 注册系统信号（SIGINT=Ctrl+C，SIGTERM=终止信号），实现优雅关闭
        boost::asio::signal_set signals(io_context, SIGINT, SIGTERM);
        // 信号触发后，停止所有服务
        signals.async_wait([&io_context, pool, &server](auto, auto) {
            io_context.stop();
            pool->Stop();
            server->Shutdown();
            });

        // 读取TCP服务端口
        auto port_str = cfg["SelfServer"]["Port"];
        // 创建TCP服务器，监听指定端口，接收用户连接
        CServer s(io_context, atoi(port_str.c_str()));
        // 启动IO上下文，开始处理网络连接
        io_context.run();

        // ===================== 程序退出，清理资源 =====================
        // 从Redis中删除当前服务器的在线人数记录
        RedisMgr::GetInstance()->HDel(LOGIN_COUNT, server_name);
        // 关闭Redis连接
        RedisMgr::GetInstance()->Close();
        // 等待gRPC服务线程退出
        grpc_server_thread.join();       
    }
    // 捕获并打印程序运行中的异常
    catch (std::exception& e) {
        std::cerr << "Exception: " << e.what() << endl;
    }
}