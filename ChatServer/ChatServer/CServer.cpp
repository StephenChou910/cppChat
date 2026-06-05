#include "CServer.h"
#include <iostream>
#include "AsioIOServicePool.h"
#include "UserMgr.h"

// 构造函数：初始化TCP服务器，绑定端口，开始监听用户连接
// 参数：io_context网络上下文、port监听端口
CServer::CServer(boost::asio::io_context& io_context, short port) :_io_context(io_context), _port(port),
_acceptor(io_context, tcp::endpoint(tcp::v4(), port)){ 
	cout << "Server start success, listen on port : " << _port << endl;
	// 启动异步接收用户连接
	StartAccept();
}

CServer::~CServer() {
	cout << "Server destruct listen on port : " << _port << endl;

}

// 处理新用户连接的回调函数
void CServer::HandleAccept(shared_ptr<CSession> new_session, const boost::system::error_code& error) {
	// 如果连接没有错误（连接成功）
	if (!error) {
		// 启动新会话，开始和用户收发消息
		new_session->Start();
		lock_guard<mutex> lock(_mutex);
		// 把新会话存入map管理，key=会话ID，value=会话对象
		_sessions.insert(make_pair(new_session->GetSessionId(), new_session));
	}
	else {
		cout << "session accept failed, error is " << error.what() << endl;
	}
	// 继续监听下一个用户连接
	StartAccept();
}

// 核心：启动异步监听，等待用户发起连接
void CServer::StartAccept() {
	//从IO线程池获取一个IO上下文
	auto& io_context = AsioIOServicePool::GetInstance()->GetIOService();
	//创建一个新的会话对象，专门服务这个即将连接的用户
	shared_ptr<CSession> new_session = make_shared<CSession>(io_context, this);
	// 异步接收连接：有用户连接时，自动调用HandleAccept处理
	_acceptor.async_accept(new_session->GetSocket(), 
		std::bind(&CServer::HandleAccept, this, new_session, placeholders::_1));
}

//清理失效的用户对话
void CServer::ClearSession(std::string session_id) {
	// 先解除用户和会话的关联关系
	if (_sessions.find(session_id) != _sessions.end()) {
		//移除用户和session的关联
		UserMgr::GetInstance()->RmvUserSession(_sessions[session_id]->GetUserUid(), session_id);
	}
	// 加锁，从map中删除这个失效的会话
	{
		lock_guard<mutex> lock(_mutex);
		_sessions.erase(session_id);
	}
	
}

