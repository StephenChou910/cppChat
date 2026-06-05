#pragma once
#include "const.h"
#include "Singleton.h"
#include "ConfigMgr.h"
#include <grpcpp/grpcpp.h>
#include "message.grpc.pb.h"
#include "message.pb.h"
#include <queue>
#include "data.h"
#include <json/json.h>
#include <json/value.h>
#include <json/reader.h>

// 简化gRPC相关命名空间，方便使用
using grpc::Channel;
using grpc::Status;
using grpc::ClientContext;

// 简化gRPC通信的请求/响应结构体
using message::AddFriendReq;
using message::AddFriendRsp;

using message::AuthFriendReq;
using message::AuthFriendRsp;

using message::GetChatServerRsp;
using message::LoginRsp;
using message::LoginReq;
using message::ChatService;

using message::TextChatMsgReq;
using message::TextChatMsgRsp;
using message::TextChatData;


// ====================== gRPC连接池类 ======================
// 作用：管理gRPC客户端连接，复用长连接，避免频繁创建/销毁连接导致性能损耗
class ChatConPool {
public:
	// 构造函数
	// poolSize：连接池大小  host：服务端IP  port：服务端端口
	ChatConPool(size_t poolSize, std::string host, std::string port) :
		poolSize_(poolSize), host_(host), port_(port), b_stop_(false) {
		// 预先创建指定数量的gRPC连接，存入连接池
		for (size_t i = 0; i < poolSize_; i++) {
			// 创建gRPC通信通道
			std::shared_ptr<Channel> channel = grpc::CreateChannel(host + ":" + port, grpc::InsecureChannelCredentials());
			// 创建gRPC客户端Stub（通信客户端），加入队列
			connections_.push(ChatService::NewStub(channel));
		}
	}
	~ChatConPool() {
		std::lock_guard<std::mutex> lock(mutex_);
		Close();
		while (!connections_.empty()) {
			connections_.pop();
		}
 	}

	// 线程安全：从连接池获取一个可用的gRPC客户端连接
	std::unique_ptr<ChatService::Stub> getConnection() {
		std::unique_lock<std::mutex> lock(mutex_);
		// 条件变量等待：直到有可用连接 或 连接池关闭
		cond_.wait(lock, [this] {
			if (b_stop_) {
				return true;
			}
			return !connections_.empty();
			});
		// 如果连接池已关闭，直接返回空
		if (b_stop_) {
			return nullptr;
		}
		// 取出队首的连接
		auto context = std::move(connections_.front());
		connections_.pop();
		return context;
	}

	// 线程安全：使用完连接后，归还到连接池
	void returnConnection(std::unique_ptr<ChatService::Stub> context) {
		std::lock_guard<std::mutex> lock(mutex_);
		// 连接池已关闭，直接丢弃连接
		if (b_stop_) {
			return;
		}
		// 将连接放回队列
		connections_.push(std::move(context));
		// 通知其他等待的线程：有可用连接了
		cond_.notify_one();
	}

	// 关闭连接池：停止服务，唤醒所有等待线程
	void Close() {
		b_stop_ = true;
		cond_.notify_all();
	}

private:
	atomic<bool> b_stop_;// 原子标记：连接池是否关闭（线程安全）
	size_t poolSize_;// 连接池最大连接数
	std::string host_;// 目标服务IP
	std::string port_;// 目标服务端口

	// 连接队列：存储所有gRPC客户端连接
	std::queue<std::unique_ptr<ChatService::Stub> > connections_;
	std::mutex mutex_;// 互斥锁：保证多线程操作队列安全
	std::condition_variable cond_;// 条件变量：连接池空时阻塞等待
};


// ====================== 全局单例gRPC客户端 ======================
// 作用：统一管理所有微服务节点的gRPC连接池，对外提供RPC调用接口
class ChatGrpcClient: public Singleton<ChatGrpcClient>
{
	friend class Singleton<ChatGrpcClient>;

public:
	~ChatGrpcClient() {

	}

	// 对外RPC接口：通知对应服务节点 添加好友
	AddFriendRsp NotifyAddFriend(std::string server_ip, const AddFriendReq& req);

	AuthFriendRsp NotifyAuthFriend(std::string server_ip, const AuthFriendReq& req);

	// 对外RPC接口：通知对应服务节点 认证好友
	AuthFriendRsp NotifyAuthFriend(std::string server_ip, const AuthFriendReq& req);
	// 对外RPC接口：获取用户基础信息
	bool GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo);
	// 对外RPC接口：通知对应服务节点 发送聊天消息
	TextChatMsgRsp NotifyTextChatMsg(std::string server_ip, const TextChatMsgReq& req, const Json::Value& rtvalue);
private:
	ChatGrpcClient();
	// 连接池映射表：key=服务IP，value=对应服务的连接池
	unordered_map<std::string, std::unique_ptr<ChatConPool>> _pools;
};

