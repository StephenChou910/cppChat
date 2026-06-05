#pragma once
#include "Singleton.h"
#include <queue>
#include <thread>
#include "CSession.h"
#include <queue>
#include <map>
#include <functional>
#include "const.h"
#include <json/json.h>
#include <json/value.h>
#include <json/reader.h>
#include <unordered_map>
#include "data.h"//数据结构（UserInfo用户信息）


//定义统一的业务处理函数原型
typedef  function<void(shared_ptr<CSession>, const short& msg_id, const string& msg_data)> FunCallBack;


class LogicSystem :public Singleton<LogicSystem> {
	friend class Singleton<LogicSystem>;
public:
	~LogicSystem();
	void PostMsgToQue(shared_ptr<LogicNode> msg);//投递消息队列
private:
	LogicSystem();
	void DealMsg();//消费信息，执行业务逻辑，消费者核心函数
	void RegisterCallBacks();// 注册消息ID→业务回调的映射关系
	//登录业务处理
	void LoginHandler(shared_ptr<CSession>, const short& msg_id, const string& msg_data);

	void SearchInfo(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data);

	void AddFriendApply(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data);

	void AuthFriendApply(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data);

	void DealChatTextMsg(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data);

	bool isPureDigit(const std::string& str);

	void GetUserByUid(std::string uid_str, Json::Value& rtvalue);

	void GetUserByName(std::string name, Json::Value& rtvalue);

	//获取用户基础信息 
	bool GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo);

	bool GetFriendApplyInfo(int to_uid, std::vector<std::shared_ptr<ApplyInfo>>& list);

	bool _b_stop;//服务停止标记
	std::shared_ptr<CServer> _p_server;//关联的服务器实例
    
	//生产者消费者模型核心
	std::thread _worker_thread;// 工作线程（单独执行业务，不阻塞网络）
	std::queue<shared_ptr<LogicNode>> _msg_que;// 消息队列（存储待处理消息）
	std::mutex _mutex;// 互斥锁：保护消息队列线程安全
	std::condition_variable _consume;// 条件变量：队列空时线程休眠，有消息时唤醒

	// 业务回调映射表：消息ID → 对应业务处理函数
	std::map<short, FunCallBack> _fun_callbacks;
};