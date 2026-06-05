#include "AsioIOServicePool.h"
#include <iostream>
using namespace std;

//构造函数 ：初始化io_service池，创建工作对象，启动线程运行io_service
AsioIOServicePool::AsioIOServicePool(std::size_t size) :_ioServices(size),
_works(size), _nextIOService(0) {
	//第一个循环：为每个io_service创建一个工作对象，保持io_service的运行状态
    for (std::size_t i = 0; i < size; ++i) {
        _works[i] = std::make_unique<Work>(_ioServices[i].get_executor());
    }
	//第二个循环：为每个io_service创建一个线程，线程池中的线程负责运行io_service
	//每个线程运行一个io_service的run方法，run方法会阻塞当前线程，直到io_service被停止或没有更多的工作要做
    for (std::size_t i = 0; i < _ioServices.size(); ++i) {
        _threads.emplace_back([this, i]() {
			_ioServices[i].run();//运行io_service，处理异步事件
            });
    }
}
AsioIOServicePool::~AsioIOServicePool() {
	Stop();//优雅停止io_service池，等待线程退出
    std::cout << "AsioIOServicePool destruct" << endl;
}

//轮询返回一个io_service，保证每个io_service被均匀使用，避免某个io_service过载而其他空闲的情况
boost::asio::io_context& AsioIOServicePool::GetIOService() {
	//拿当前索引对应的窗口（io_service），然后索引加1，指向下一个窗口，如果索引超过窗口数量则重置为0，形成循环
    auto& service = _ioServices[_nextIOService++];
    if (_nextIOService == _ioServices.size()) {
        _nextIOService = 0;
    }
    return service;
}

//优雅停止io_service池，先停止每个io_service，然后等待线程退出
void AsioIOServicePool::Stop() {
	//第一个循环：停止每个io_service，io_service的run方法会立即返回，线程不再阻塞
    for (auto& work : _works) {
        //停止IO服务
        work->get_executor().context().stop();
		//重置工作对象，释放资源
        work.reset();
    }
	//第二个循环：等待每个线程退出，线程退出后会自动清理资源
    for (auto& t : _threads) {
        t.join();
    }
}