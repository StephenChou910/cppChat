#include "UserMgr.h"
#include "CSession.h"
#include "RedisMgr.h"

UserMgr:: ~ UserMgr(){
	// 清空用户ID与会话的映射表，释放所有资源
	_uid_to_session.clear();
}

// 根据用户UID获取对应的通信会话CSession
std::shared_ptr<CSession> UserMgr::GetSession(int uid)
{
	// 加互斥锁，保证多线程安全访问哈希表
	std::lock_guard<std::mutex> lock(_session_mtx);

	// 根据UID查找对应的会话
	auto iter = _uid_to_session.find(uid);
	// 未找到，说明用户不在线，返回空指针
	if (iter == _uid_to_session.end()) {
		return nullptr;
	}
	// 找到则返回对应的会话对象
	return iter->second;
}

// 绑定用户UID与通信会话（用户登录时调用）
void UserMgr::SetUserSession(int uid, std::shared_ptr<CSession> session)
{
	std::lock_guard<std::mutex> lock(_session_mtx);
	// 将UID和会话存入哈希表，建立映射关系
	_uid_to_session[uid] = session;
}

// 移除用户UID对应的会话（用户下线/断线时调用）
void UserMgr::RmvUserSession(int uid, std::string session_id)
{ 
	// 查找用户是否存在于当前会话映射中
	auto iter = _uid_to_session.find(uid);
	//因为再次登录可能会是其他服务器，所以会造成本次服务器删除key，其他服务器注册key的情况
	//有可能其他服务登录，本服务器删除key造成找不到key的情况
	//RedisMgr::GetInstance()->Del(USERIPPREFIX + uis_str);

	//if (iter == _uid_to_session.end()) {
	//	return;
	//}

	//auto session_id_ = iter->second->GetSessionId();
	////不相等说明是其他地方登录了
	//if (session_id_ != session_id) {
	//	return;
	//}
	{
		std::lock_guard<std::mutex> lock(_session_mtx);
		_uid_to_session.erase(uid);
	}		
	
}

UserMgr::UserMgr()
{

}
