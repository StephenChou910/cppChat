#pragma once

#include <vector>
#include <boost/asio.hpp>
#include "Singleton.h"

//继承单例类，全局只有一个IO线程池
class AsioIOServicePool :public Singleton<AsioIOServicePool>
{
    friend Singleton<AsioIOServicePool>;
public:
	using IOService = boost::asio::io_context;//IO上下文：管理异步操作的核心对象
	//Work：工作对象，保持io_context的运行状态，防止它在没有任务时退出
    using Work = boost::asio::executor_work_guard<boost::asio::io_context::executor_type>;
	using WorkPtr = std::unique_ptr<Work>;//工作对象的智能指针

    ~AsioIOServicePool();
    AsioIOServicePool(const AsioIOServicePool&) = delete;
    AsioIOServicePool& operator=(const AsioIOServicePool&) = delete;

    // 使用轮询（round_robin）的方式返回一个 io_service
    boost::asio::io_context& GetIOService();
	//停止所有io_service，优雅退出
    void Stop();
private:
	//默认池大小=2，可改成CPU核心数，避免过多线程切换导致性能下降
    AsioIOServicePool(std::size_t size = 2/*std::thread::hardware_concurrency()*/);

	//存储多个io_service对象，形成线程池（办事窗口）
    std::vector<IOService> _ioServices;
	//存储每个io_service对应的工作对象，保持io_service的运行状态
    std::vector<WorkPtr> _works;
	//存储每个io_service对应的线程，线程池中的线程负责运行io_service
    std::vector<std::thread> _threads;
	//轮询索引：记录下次返回哪个io_service，保证每个io_service被均匀使用，避免某个io_service过载而其他空闲的情况
    std::size_t _nextIOService;
};