#pragma once
#include "Singleton.h"
#include <unordered_map>
#include <memory>
#include <mutex>

// 前置声明CSession类
// 避免头文件循环依赖，只告知编译器该类存在
class CSession;

// ====================== 用户管理类 ======================
// 继承单例模板，全局唯一实例
// 核心作用：管理用户UID与通信会话CSession的绑定关系
class UserMgr: public Singleton<UserMgr>
{
	friend class Singleton<UserMgr>;
public:
	~UserMgr();

	// 根据用户UID，获取对应的通信会话对象
	// 用于给指定用户发送消息、踢人等操作
	std::shared_ptr<CSession> GetSession(int uid);

	// 绑定用户UID和CSession会话
	// 用户登录成功时调用，建立用户与连接的对应关系
	void SetUserSession(int uid, std::shared_ptr<CSession> session);

	// 移除用户UID对应的会话
	// 用户断线、下线、踢人时调用，清理映射关系
	void RmvUserSession(int uid, std::string session_id);
private:
	UserMgr();
	std::mutex _session_mtx;

	// 核心映射表
	// Key：用户唯一标识UID
	// Value：用户当前的通信会话智能指针
	std::unordered_map<int, std::shared_ptr<CSession>> _uid_to_session;
};

