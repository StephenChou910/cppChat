#pragma once
#include <boost/asio.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast.hpp>
#include <boost/asio.hpp>
#include <queue>
#include <mutex>
#include <memory>
#include "const.h"
//消息节点类
#include "MsgNode.h"
using namespace std;


namespace beast = boost::beast;         // from <boost/beast.hpp>
namespace http = beast::http;           // from <boost/beast/http.hpp>
namespace net = boost::asio;            // from <boost/asio.hpp>
using tcp = boost::asio::ip::tcp;       // from <boost/asio/ip/tcp.hpp>

// 前置声明：告诉编译器有这两个类，避免头文件循环依赖
class CServer;
class LogicSystem;

// 用户会话类：每个用户连接对应一个CSession对象
// 继承enable_shared_from_this：保证智能指针安全使用
class CSession : public std::enable_shared_from_this<CSession>
{
public:
	// 构造函数：初始化会话，绑定IO上下文和所属服务器
	CSession(boost::asio::io_context& io_context, CServer* server);
	~CSession();

	// 获取用户的TCP连接Socket
	tcp::socket& GetSocket();
	// 获取当前会话的唯一ID
	std::string& GetSessionId();
	// 设置/获取 绑定的用户ID
	void SetUserId(int uid);
	int GetUserUid();

	// 启动会话：开始和用户收发消息
	void Start();
	// 发送消息给用户（重载：支持字符数组/字符串）
	void Send(char* msg, short max_length, short msgid);
	void Send(std::string msg, short msgid);

	void Close();
	// 获取自身的智能指针
	std::shared_ptr<CSession> SharedSelf();

	// 异步读取：消息体 / 消息头
	void AsyncReadBody(int length);
	void AsyncReadHead(int total_len);

private:
	// 底层异步读取数据的封装函数
	void asyncReadFull(std::size_t maxLength, std::function<void(const boost::system::error_code&, std::size_t)> handler);
	void asyncReadLen(std::size_t  read_len, std::size_t total_len,
		std::function<void(const boost::system::error_code&, std::size_t)> handler);

	// 处理消息发送完成后的回调
	void HandleWrite(const boost::system::error_code& error, std::shared_ptr<CSession> shared_self);
	
	// ========= 成员变量 =========
	tcp::socket _socket;// 用户的网络连接套接字
	std::string _session_id;// 会话唯一ID（UUID生成）
	char _data[MAX_LENGTH];// 数据接收缓冲区
	CServer* _server;// 所属的服务器（CServer）
	bool _b_close; // 会话关闭标记

	// 发送消息队列 + 互斥锁：保证多线程安全发送消息
	std::queue<shared_ptr<SendNode> > _send_que;
	std::mutex _send_lock;

	// 接收消息的节点（完整消息、消息头）
	std::shared_ptr<RecvNode> _recv_msg_node;
	bool _b_head_parse;
	//收到的头部结构
	std::shared_ptr<MsgNode> _recv_head_node;

	int _user_uid; // 绑定的用户UID
	////记录上次接受数据的时间
	//std::atomic<time_t> _last_heartbeat;
	////session 锁
	//std::mutex _session_mtx;
};

// 逻辑节点类：封装「会话+收到的消息」
// 交给逻辑系统处理具体业务（如聊天、登录）
class LogicNode {
	friend class LogicSystem;
public:
	LogicNode(shared_ptr<CSession>, shared_ptr<RecvNode>);
private:
	shared_ptr<CSession> _session;// 所属用户会话
	shared_ptr<RecvNode> _recvnode;// 收到的消息数据
};
