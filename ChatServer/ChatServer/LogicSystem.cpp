#include "LogicSystem.h"
#include "StatusGrpcClient.h"// gRPC客户端，对接调度中心
#include "MysqlMgr.h"// MySQL数据库管理
#include "const.h"
#include "RedisMgr.h"//Redis缓存管理
#include "UserMgr.h"//用户会话管理
#include "ChatGrpcClient.h"
#include "DistLock.h"//分布式锁
#include <string>
#include "CServer.h"
#include <vector>
using namespace std;



LogicSystem::LogicSystem() :_b_stop(false), _p_server(nullptr) {
	RegisterCallBacks();//注册业务回调函数
	_worker_thread = std::thread(&LogicSystem::DealMsg, this);//启动业务工作线程
}

//优雅退出
LogicSystem::~LogicSystem() {
	_b_stop = true;// 标记停止服务
	_consume.notify_one();// 唤醒阻塞的消费线程
	_worker_thread.join();// 等待工作线程退出，回收资源
}

// 注册【消息ID】与【业务处理函数】的映射关系
// 核心作用：告诉服务器，收到哪种消息ID，就调用哪个对应的业务函数处理
void LogicSystem::RegisterCallBacks() {
	//绑定登录业务
	_fun_callbacks[MSG_CHAT_LOGIN] = std::bind(&LogicSystem::LoginHandler, this,
		placeholders::_1, placeholders::_2, placeholders::_3);

	//绑定搜索用户业务
	_fun_callbacks[ID_SEARCH_USER_REQ] = std::bind(&LogicSystem::SearchInfo, this,
		placeholders::_1, placeholders::_2, placeholders::_3);

	//绑定申请添加好友业务
	_fun_callbacks[ID_ADD_FRIEND_REQ] = std::bind(&LogicSystem::AddFriendApply, this,
		placeholders::_1, placeholders::_2, placeholders::_3);

	_fun_callbacks[ID_AUTH_FRIEND_REQ] = std::bind(&LogicSystem::AuthFriendApply, this,
		placeholders::_1, placeholders::_2, placeholders::_3);
}

//消息投递接口（生产者）
void LogicSystem::PostMsgToQue(shared_ptr < LogicNode> msg) {
	std::unique_lock<std::mutex> unique_lk(_mutex);// 加锁，保证队列线程安全
	_msg_que.push(msg);// 将网络层消息推入队列
	// 队列从空变为非空，唤醒消费线程
	//由0变为1则发送通知信号
	if (_msg_que.size() == 1) {
		unique_lk.unlock();
		_consume.notify_one();
	}
}

//消费者消费核心（消费者）
void LogicSystem::DealMsg() {
	for (;;) {//无限循环，持续消费信息
		std::unique_lock<std::mutex> unique_lk(_mutex);
		// 队列为空且未停机 → 条件变量阻塞等待，释放锁
		while (_msg_que.empty() && !_b_stop) {
			_consume.wait(unique_lk);
		}

		// 停机逻辑：处理完剩余所有消息后退出
		if (_b_stop) {
			while (!_msg_que.empty()) {
				auto msg_node = _msg_que.front();
				cout << "recv_msg id  is " << msg_node->_recvnode->_msg_id << endl;
				// 查找对应业务回调并执行
				auto call_back_iter = _fun_callbacks.find(msg_node->_recvnode->_msg_id);
				if (call_back_iter == _fun_callbacks.end()) {
					_msg_que.pop();
					continue;
				}
				call_back_iter->second(msg_node->_session, msg_node->_recvnode->_msg_id,
					std::string(msg_node->_recvnode->_data, msg_node->_recvnode->_cur_len));
				_msg_que.pop();
			}
			break;
		}

		// 正常消费：取出队首消息，匹配业务回调执行
		auto msg_node = _msg_que.front();
		cout << "recv_msg id  is " << msg_node->_recvnode->_msg_id << endl;
		auto call_back_iter = _fun_callbacks.find(msg_node->_recvnode->_msg_id);
		// 未找到回调 → 丢弃消息
		if (call_back_iter == _fun_callbacks.end()) {
			_msg_que.pop();
			std::cout << "msg id [" << msg_node->_recvnode->_msg_id << "] handler not found" << std::endl;
			continue;
		}
		call_back_iter->second(msg_node->_session, msg_node->_recvnode->_msg_id,
			std::string(msg_node->_recvnode->_data, msg_node->_recvnode->_cur_len));
		// 执行业务逻辑（如登录）
		_msg_que.pop();
	}
}

//业务回调注册
void LogicSystem::RegisterCallBacks() {
	// 绑定：登录消息ID → 登录处理函数
    _fun_callbacks[MSG_CHAT_LOGIN] = std::bind(&LogicSystem::LoginHandler, this,
        placeholders::_1, placeholders::_2, placeholders::_3);

	_fun_callbacks[ID_SEARCH_USER_REQ] = std::bind(&LogicSystem::SearchInfo, this,
		placeholders::_1, placeholders::_2, placeholders::_3);
}

//用户信息查询（缓存+数据库双读）
bool LogicSystem::GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo) {
	//优先查redis中查询用户信息
	std::string info_str = "";
	bool b_base = RedisMgr::GetInstance()->Get(base_key, info_str);
	if (b_base) {
		// 解析Redis数据，赋值给用户信息
		Json::Reader reader;
		Json::Value root;
		reader.parse(info_str, root);
		userinfo->uid = root["uid"].asInt();
		userinfo->name = root["name"].asString();
		userinfo->pwd = root["pwd"].asString();
		userinfo->email = root["email"].asString();
		userinfo->nick = root["nick"].asString();
		userinfo->desc = root["desc"].asString();
		userinfo->sex = root["sex"].asInt();
		userinfo->icon = root["icon"].asString();
		std::cout << "user login uid is " << userinfo->uid << " name  is "
			<< userinfo->name << " pwd is " << userinfo->pwd << " email is " << userinfo->email << endl;
	}
	else {
		//redis中没有则查询mysql
		// Redis无数据 → 查询MySQL数据库
		std::shared_ptr<UserInfo> user_info = nullptr;
		user_info = MysqlMgr::GetInstance()->GetUser(uid);
		if (user_info == nullptr) {
			return false;
		}

		userinfo = user_info;

		// 将数据库数据写入Redis缓存，下次直接读缓存
		Json::Value redis_root;// 组装JSON
		redis_root["uid"] = uid;
		redis_root["pwd"] = userinfo->pwd;
		redis_root["name"] = userinfo->name;
		redis_root["email"] = userinfo->email;
		redis_root["nick"] = userinfo->nick;
		redis_root["desc"] = userinfo->desc;
		redis_root["sex"] = userinfo->sex;
		redis_root["icon"] = userinfo->icon;
		RedisMgr::GetInstance()->Set(base_key, redis_root.toStyledString());

	}
}

//用户登录
void LogicSystem::LoginHandler(shared_ptr<CSession> session, const short& msg_id, const string& msg_data) {
    //解析客户端登录JSON数据（UID、Token）
	Json::Reader reader;
    Json::Value root;
    reader.parse(msg_data, root);
	auto uid = root["uid"].asInt();
	auto token = root["token"].asString();
    std::cout << "user login uid is  " << root["uid"].asInt() << " user token  is "
        << token << endl;

	//统一响应封装（Defer自动发送响应）
	Json::Value rtvalue;
	Defer defer([this,&rtvalue,session](){
		std::string return_str = rtvalue.toStyledString();
		session->Send(return_str, MSG_CHAT_LOGIN_RSP);
		});
	
	//Redis校验Token合法性（登录凭证）
	std::string uid_str = std::to_string(uid);
	std::string token_key = USERTOKENPREFIX + uid_str;
	std::string token_value = "";
	bool success = RedisMgr::GetInstance()->Get(token_key, token_value);
	if (!success) {
		rtvalue["error"] = ErrorCodes::UidInvalid;
		return;
	}

	if (token_value != token) {
		rtvalue["error"] = ErrorCodes::TokenInvalid;
		return;
	}

	//查询用户基础信息
	std::string base_key = USER_BASE_INFO + uid_str;
	auto user_info = std::make_shared<UserInfo>();
	bool b_base = GetBaseInfo(base_key, uid, user_info);
	if (!b_base) {
		rtvalue["error"] = ErrorCodes::UidInvalid;
		return;
	}

	//组装响应数据，返回用户信息
	rtvalue["uid"] = uid;
	rtvalue["pwd"] = user_info->pwd;
	rtvalue["name"] = user_info->name;
	rtvalue["email"] = user_info->email;
	rtvalue["nick"] = user_info->nick;
	rtvalue["desc"] = user_info->desc;
	rtvalue["sex"] = user_info->sex;
	rtvalue["icon"] = user_info->icon;


	//从数据库获取申请列表
	std::vector<std::shared_ptr<ApplyInfo>> apply_list;
	auto b_apply = GetFriendApplyInfo(uid, apply_list);
	if (b_apply) {
		for (auto& apply : apply_list) {
			Json::Value obj;
			obj["name"] = apply->_name;
			obj["uid"] = apply->_uid;
			obj["icon"] = apply->_icon;
			obj["nick"] = apply->_nick;
			obj["sex"] = apply->_sex;
			obj["desc"] = apply->_desc;
			obj["status"] = apply->_status;
			rtvalue["apply_list"].append(obj);
		}
	}


	//获取好友列表
	std::vector<std::shared_ptr<UserInfo>> friend_list;
	bool b_friend_list = GetFriendList(uid, friend_list);
	for (auto& friend_ele : friend_list) {
		Json::Value obj;
		obj["name"] = friend_ele->name;
		obj["uid"] = friend_ele->uid;
		obj["icon"] = friend_ele->icon;
		obj["nick"] = friend_ele->nick;
		obj["sex"] = friend_ele->sex;
		obj["desc"] = friend_ele->desc;
		obj["back"] = friend_ele->back;
		rtvalue["friend_list"].append(obj);
	}

	
	//更新服务器在线人数（Redis哈希表）
	auto server_name = ConfigMgr::Inst().GetValue("SelfServer", "Name");
	//将登录数量增加
	auto rd_res = RedisMgr::GetInstance()->HGet(LOGIN_COUNT, server_name);
	int count = 0;
	if (!rd_res.empty()) {
		count = std::stoi(rd_res);
	} 

	count++;

	auto count_str = std::to_string(count);
	RedisMgr::GetInstance()->HSet(LOGIN_COUNT, server_name, count_str);

	//会话绑定：UID ↔ CSession
	//session绑定用户uid
	session->SetUserId(uid);

	//为用户设置登录ip server的名字
	std::string  ipkey = USERIPPREFIX + uid_str;
	// 记录用户所在服务器
	RedisMgr::GetInstance()->Set(ipkey, server_name);

	//uid和session绑定管理,方便以后踢人操作
	UserMgr::GetInstance()->SetUserSession(uid, session);

	return;
}


// 【搜索用户信息】业务处理函数
// session: 发送请求的客户端会话（用于回传消息）
// msg_id: 消息ID（标识请求类型）
// msg_data: 客户端发送的JSON格式请求数据
void LogicSystem::SearchInfo(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data) {
	// 定义JSON解析器,根节点
	Json::Reader reader;
	Json::Value root;
	// 解析客户端发送的JSON字符串，转为JSON对象
	reader.parse(msg_data, root);
	// 从JSON中提取客户端传递的搜索关键词（uid字段）
	auto uid_str = root["uid"].asString();
	std::cout << "user SearchInfo uid is  " << uid_str << endl;

	// 定义响应JSON对象，用于封装要返回给客户端的用户信息
	Json::Value rtvalue;

	// ===== Defer 延迟执行机制（核心）=====
	// 无论函数后续逻辑如何退出（正常执行/提前return），lambda内的代码一定会最后执行
	Defer deder([this, &rtvalue, session]() {
		std::string return_str = rtvalue.toStyledString();
		// 通过客户端会话，将结果发送给客户端（消息ID：搜索用户响应）
		session->Send(return_str, ID_SEARCH_USER_RSP);
		});

	// 判断搜索关键词是否为【纯数字】（是=UID，否=用户名）
	bool b_digit = isPureDigit(uid_str);
	if (b_digit) {
		GetUserByUid(uid_str, rtvalue);
	}
	else {
		GetUserByName(uid_str, rtvalue);
	}
}

// 处理【添加好友申请】的业务回调函数
// session: 发起申请的客户端会话  msg_id: 消息ID  msg_data: 客户端发送的请求数据
void LogicSystem::AddFriendApply(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data)
{
	// ===== 1. 解析客户端发送的JSON请求数据 =====
	Json::Reader reader;
	Json::Value root;
	// 解析JSON字符串为JSON对象
	reader.parse(msg_data, root);
	auto uid = root["uid"].asInt();
	auto desc = root["applyname"].asString();
	auto bakname = root["bakname"].asString();
	auto touid = root["touid"].asInt();
	std::cout << "user login uid is  " << uid << " applydesc  is "
		<< desc << " bakname is " << bakname << " touid is " << touid << endl;

	// ===== 2. 初始化响应数据，默认返回成功 =====
	Json::Value  rtvalue;
	rtvalue["error"] = ErrorCodes::Success;

	// ===== 3. Defer延迟执行：保证无论如何都给客户端返回响应 =====
	Defer defer([this, &rtvalue, session]() {
		std::string return_str = rtvalue.toStyledString();
		// 向发起申请的客户端发送添加好友响应
		session->Send(return_str, ID_ADD_FRIEND_RSP);
		});

	// ===== 4. 持久化数据：将好友申请写入MySQL数据库 =====
	MysqlMgr::GetInstance()->AddFriendApply(uid, touid, desc, bakname);

	// ===== 5. 查询Redis：获取目标用户所在的服务器IP/名称 =====
	auto to_str = std::to_string(touid);
	auto to_ip_key = USERIPPREFIX + to_str;
	std::string to_ip_value = "";
	// 从Redis查询用户所在服务器
	bool b_ip = RedisMgr::GetInstance()->Get(to_ip_key, to_ip_value);
	// 查询失败，直接返回（用户不在线）
	if (!b_ip) {
		return;
	}

	// ===== 6. 获取当前服务器自身名称 =====
	auto& cfg = ConfigMgr::Inst();
	auto self_name = cfg["SelfServer"]["Name"];

	//查询申请方的基础信息
	std::string base_key = USER_BASE_INFO + std::to_string(uid);
	auto apply_info = std::make_shared<UserInfo>();
	bool b_info = GetBaseInfo(base_key, uid, apply_info);

	// ===== 7. 场景1：目标用户在【当前本服务器】在线 =====
	if (to_ip_value == self_name) {
		// 通过UserMgr获取目标用户的通信会话
		auto session = UserMgr::GetInstance()->GetSession(touid);
		if (session) {
			// 组装通知消息，告知目标用户有好友申请
			Json::Value  notify;
			notify["error"] = ErrorCodes::Success;
			notify["applyuid"] = uid;
			notify["name"] = apply_info->name;
			notify["desc"] = desc;
			if (b_info) {
				notify["icon"] = apply_info->icon;
				notify["sex"] = apply_info->sex;
				notify["nick"] = apply_info->nick;
			}
			std::string return_str = notify.toStyledString();
			// 直接通过会话发送通知给目标用户
			session->Send(return_str, ID_NOTIFY_ADD_FRIEND_REQ);
		}

		return;
	}
	// ===== 8. 场景2：目标用户在【其他服务器】在线（跨服通知） =====
	// 查询申请方的基础信息

	// 组装gRPC请求数据
	AddFriendReq add_req;
	add_req.set_applyuid(uid);
	add_req.set_touid(touid);
	add_req.set_name(apply_info->name);
	add_req.set_desc(desc);
	// 查到用户信息则补充头像、性别、昵称
	if (b_info) {
		add_req.set_icon(apply_info->icon);
		add_req.set_sex(apply_info->sex);
		add_req.set_nick(apply_info->nick);
	}

	// 通过gRPC客户端，将好友申请通知转发到目标用户所在的服务器
	ChatGrpcClient::GetInstance()->NotifyAddFriend(to_ip_value, add_req);

}

bool LogicSystem::isPureDigit(const std::string& str)
{
	for (char c : str) {
		if (!std::isdigit(c)) {
			return false;
		}
	}
	return true;
}

void LogicSystem::GetUserByUid(std::string uid_str, Json::Value& rtvalue)
{
	rtvalue["error"] = ErrorCodes::Success;

	std::string base_key = USER_BASE_INFO + uid_str;

	//优先查redis中查询用户信息
	std::string info_str = "";
	bool b_base = RedisMgr::GetInstance()->Get(base_key, info_str);
	if (b_base) {
		Json::Reader reader;
		Json::Value root;
		reader.parse(info_str, root);
		auto uid = root["uid"].asInt();
		auto name = root["name"].asString();
		auto pwd = root["pwd"].asString();
		auto email = root["email"].asString();
		auto nick = root["nick"].asString();
		auto desc = root["desc"].asString();
		auto sex = root["sex"].asInt();
		auto icon = root["icon"].asString();
		std::cout << "user  uid is  " << uid << " name  is "
			<< name << " pwd is " << pwd << " email is " << email << " icon is " << icon << endl;

		rtvalue["uid"] = uid;
		rtvalue["pwd"] = pwd;
		rtvalue["name"] = name;
		rtvalue["email"] = email;
		rtvalue["nick"] = nick;
		rtvalue["desc"] = desc;
		rtvalue["sex"] = sex;
		rtvalue["icon"] = icon;
		return;
	}

	auto uid = std::stoi(uid_str);
	//redis中没有则查询mysql
	//查询数据库
	std::shared_ptr<UserInfo> user_info = nullptr;
	user_info = MysqlMgr::GetInstance()->GetUser(uid);
	if (user_info == nullptr) {
		rtvalue["error"] = ErrorCodes::UidInvalid;
		return;
	}

	//将数据库内容写入redis缓存
	Json::Value redis_root;
	redis_root["uid"] = user_info->uid;
	redis_root["pwd"] = user_info->pwd;
	redis_root["name"] = user_info->name;
	redis_root["email"] = user_info->email;
	redis_root["nick"] = user_info->nick;
	redis_root["desc"] = user_info->desc;
	redis_root["sex"] = user_info->sex;
	redis_root["icon"] = user_info->icon;

	RedisMgr::GetInstance()->Set(base_key, redis_root.toStyledString());

	//返回数据
	rtvalue["uid"] = user_info->uid;
	rtvalue["pwd"] = user_info->pwd;
	rtvalue["name"] = user_info->name;
	rtvalue["email"] = user_info->email;
	rtvalue["nick"] = user_info->nick;
	rtvalue["desc"] = user_info->desc;
	rtvalue["sex"] = user_info->sex;
	rtvalue["icon"] = user_info->icon;
}

void LogicSystem::GetUserByName(std::string name, Json::Value& rtvalue)
{
	rtvalue["error"] = ErrorCodes::Success;

	std::string base_key = NAME_INFO + name;

	//优先查redis中查询用户信息
	std::string info_str = "";
	bool b_base = RedisMgr::GetInstance()->Get(base_key, info_str);
	if (b_base) {
		Json::Reader reader;
		Json::Value root;
		reader.parse(info_str, root);
		auto uid = root["uid"].asInt();
		auto name = root["name"].asString();
		auto pwd = root["pwd"].asString();
		auto email = root["email"].asString();
		auto nick = root["nick"].asString();
		auto desc = root["desc"].asString();
		auto sex = root["sex"].asInt();
		auto icon = root["icon"].asString();
		std::cout << "user  uid is  " << uid << " name  is "
			<< name << " pwd is " << pwd << " email is " << email << endl;

		rtvalue["uid"] = uid;
		rtvalue["pwd"] = pwd;
		rtvalue["name"] = name;
		rtvalue["email"] = email;
		rtvalue["nick"] = nick;
		rtvalue["desc"] = desc;
		rtvalue["sex"] = sex;
		rtvalue["icon"] = icon;
		return;
	}

	//redis中没有则查询mysql
	//查询数据库
	std::shared_ptr<UserInfo> user_info = nullptr;
	user_info = MysqlMgr::GetInstance()->GetUser(name);
	if (user_info == nullptr) {
		rtvalue["error"] = ErrorCodes::UidInvalid;
		return;
	}

	//将数据库内容写入redis缓存
	Json::Value redis_root;
	redis_root["uid"] = user_info->uid;
	redis_root["pwd"] = user_info->pwd;
	redis_root["name"] = user_info->name;
	redis_root["email"] = user_info->email;
	redis_root["nick"] = user_info->nick;
	redis_root["desc"] = user_info->desc;
	redis_root["sex"] = user_info->sex;
	redis_root["icon"] = user_info->icon;

	RedisMgr::GetInstance()->Set(base_key, redis_root.toStyledString());

	//返回数据
	rtvalue["uid"] = user_info->uid;
	rtvalue["pwd"] = user_info->pwd;
	rtvalue["name"] = user_info->name;
	rtvalue["email"] = user_info->email;
	rtvalue["nick"] = user_info->nick;
	rtvalue["desc"] = user_info->desc;
	rtvalue["sex"] = user_info->sex;
	rtvalue["icon"] = user_info->icon;
}


bool LogicSystem::GetFriendApplyInfo(int to_uid, std::vector<std::shared_ptr<ApplyInfo>>& list) {
	//从mysql获取好友申请列表
	return MysqlMgr::GetInstance()->GetApplyList(to_uid, list, 0, 10);
}


// 处理【好友申请认证/同意】的业务回调函数
// session: 发起同意操作的用户会话  msg_id: 消息ID  msg_data: 客户端请求数据
void LogicSystem::AuthFriendApply(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data) 
{
	// 1. 解析客户端发送的JSON请求数据
	Json::Reader reader;
	Json::Value root;
	reader.parse(msg_data, root);

	// 提取请求参数：审批人UID、申请人UID、好友备注名
	auto uid = root["fromuid"].asInt();// 审批人（当前同意申请的用户）
	auto touid = root["touid"].asInt();// 申请人（发起好友申请的用户）
	auto back_name = root["back"].asString();// 好友备注名
	std::cout << "from " << uid << " auth friend to " << touid << std::endl;

	// 2. 初始化响应结构体，默认返回成功
	Json::Value  rtvalue;
	rtvalue["error"] = ErrorCodes::Success;
	auto user_info = std::make_shared<UserInfo>();

	// 3. 从Redis/数据库查询【申请人】的基础信息
	std::string base_key = USER_BASE_INFO + std::to_string(touid);
	bool b_info = GetBaseInfo(base_key, touid, user_info);
	if (b_info) {
		// 查到信息则回填到响应，返回给客户端
		rtvalue["name"] = user_info->name;
		rtvalue["nick"] = user_info->nick;
		rtvalue["icon"] = user_info->icon;
		rtvalue["sex"] = user_info->sex;
		rtvalue["uid"] = touid;
	}
	else {
		rtvalue["error"] = ErrorCodes::UidInvalid;
	}

	// 4. Defer延迟机制：函数结束必给客户端返回响应（防无响应）
	Defer defer([this, &rtvalue, session]() {
		std::string return_str = rtvalue.toStyledString();
		session->Send(return_str, ID_AUTH_FRIEND_RSP);
		});

	//先更新数据库， 放到事务中，此处不再处理
	//MysqlMgr::GetInstance()->AuthFriendApply(uid, touid);

	std::vector<std::shared_ptr<AddFriendMsg>> chat_datas;

	// ===================== 核心业务：更新数据库 =====================
	// 废弃单条更新，调用批量添加好友+获取历史聊天数据
	MysqlMgr::GetInstance()->AddFriend(uid, touid, back_name, chat_datas);


	// ===================== 分布式核心：定位用户所在服务器 =====================
	// 从Redis查询【申请人】所在的服务器名称（全局共享Redis）
	auto to_str = std::to_string(touid);
	auto to_ip_key = USERIPPREFIX + to_str;
	std::string to_ip_value = "";
	bool b_ip = RedisMgr::GetInstance()->Get(to_ip_key, to_ip_value);
	// Redis查询失败 → 用户离线，直接返回（不发送实时通知）
	if (!b_ip) {
		return;
	}

	// 获取当前服务器自身名称
	auto& cfg = ConfigMgr::Inst();
	auto self_name = cfg["SelfServer"]["Name"];


	// ===================== 场景1：申请人在【本服务器】在线 =====================
	if (to_ip_value == self_name) {
		// 通过UserMgr获取申请人的通信会话
		auto session = UserMgr::GetInstance()->GetSession(touid);
		if (session) {
			// 组装通知消息，告知申请人「好友申请已同意」
			Json::Value  notify;
			notify["error"] = ErrorCodes::Success;
			notify["fromuid"] = uid;
			notify["touid"] = touid;
			// 查询审批人信息，回填到通知
			std::string base_key = USER_BASE_INFO + std::to_string(uid);
			auto user_info = std::make_shared<UserInfo>();
			bool b_info = GetBaseInfo(base_key, uid, user_info);
			if (b_info) {
				notify["name"] = user_info->name;
				notify["nick"] = user_info->nick;
				notify["icon"] = user_info->icon;
				notify["sex"] = user_info->sex;
			}
			else {
				notify["error"] = ErrorCodes::UidInvalid;
			}

			

			std::string return_str = notify.toStyledString();
			session->Send(return_str, ID_NOTIFY_AUTH_FRIEND_REQ);
		}

		return;
	}

	// ===================== 场景2：申请人在【其他服务器】在线（跨服） =====================
	// 组装gRPC跨服请求结构体
	AuthFriendReq auth_req;
	auth_req.set_fromuid(uid);
	auth_req.set_touid(touid);
	
	// 发起gRPC远程调用，通知对方服务器
	ChatGrpcClient::GetInstance()->NotifyAuthFriend(to_ip_value, auth_req);
}


// 处理【客户端文本聊天消息】的业务回调函数
// 功能：接收发送方的文本消息，转发给接收方（支持本服/跨服）
// session: 发送消息的客户端会话  msg_id: 消息ID  msg_data: 客户端发送的消息数据
void LogicSystem::DealChatTextMsg(std::shared_ptr<CSession> session, const short& msg_id, const string& msg_data) {
	// ===== 1. 解析客户端发送的JSON聊天请求 =====
	Json::Reader reader;
	Json::Value root;
	// 解析JSON字符串为JSON对象
	reader.parse(msg_data, root);

	// 提取核心参数：发送方UID、接收方UID
	auto uid = root["fromuid"].asInt();
	auto touid = root["touid"].asInt();

	// 提取客户端发送的**文本消息数组**（支持批量消息发送）
	const Json::Value  arrays = root["text_array"];

	// ===== 2. 组装响应数据，回复给消息发送方 =====
	Json::Value  rtvalue;
	rtvalue["error"] = ErrorCodes::Success;
	rtvalue["text_array"] = arrays;  // 回传消息内容
	rtvalue["fromuid"] = uid;
	rtvalue["touid"] = touid;


	// ===== 3. Defer兜底机制：无论如何，都给发送方返回响应 =====
   // 保证发送方知道消息已发送成功，避免客户端无响应
	Defer defer([this, &rtvalue, session]() {
		std::string return_str = rtvalue.toStyledString();
		// 向发送方回复：消息发送成功
		session->Send(return_str, ID_TEXT_CHAT_MSG_RSP);
		});


	// ===== 4. 分布式核心：通过Redis查询接收方所在服务器 =====
	// Redis是全局用户位置中心，所有服务器共享用户在线状态
	auto to_str = std::to_string(touid);
	auto to_ip_key = USERIPPREFIX + to_str;
	std::string to_ip_value = "";
	// 查询接收方所在的服务器名称
	bool b_ip = RedisMgr::GetInstance()->Get(to_ip_key, to_ip_value);
	// Redis查询失败 → 接收方**离线** → 直接返回，不发送实时消息
	if (!b_ip) {
		return;
	}

	// 获取当前服务器自身名称
	auto& cfg = ConfigMgr::Inst();
	auto self_name = cfg["SelfServer"]["Name"];


	// ===== 场景1：接收方在【本服务器】在线 =====
	if (to_ip_value == self_name) {
		// 通过UserMgr获取接收方的通信会话
		auto session = UserMgr::GetInstance()->GetSession(touid);
		if (session) {
			// 直接将消息推送给接收方客户端
			std::string return_str = rtvalue.toStyledString();
			session->Send(return_str, ID_NOTIFY_TEXT_CHAT_MSG_REQ);
		}
		return;
	}


	// ===== 场景2：接收方在【其他服务器】在线（跨服转发） =====
	// 组装gRPC跨服消息请求结构体
	TextChatMsgReq text_msg_req;
	text_msg_req.set_fromuid(uid);
	text_msg_req.set_touid(touid);
	// 遍历消息数组，封装所有文本消息到gRPC请求中
	for (const auto& txt_obj : arrays) {
		auto content = txt_obj["content"].asString();  // 消息内容
		auto msgid = txt_obj["msgid"].asString();      // 消息唯一ID
		std::cout << "content is " << content << std::endl;
		std::cout << "msgid is " << msgid << std::endl;
		// 向gRPC请求中添加单条文本消息
		auto* text_msg = text_msg_req.add_textmsgs();
		text_msg->set_msgid(msgid);
		text_msg->set_msgcontent(content);
	}


	// 发起gRPC远程调用，将消息转发给接收方所在服务器
	ChatGrpcClient::GetInstance()->NotifyTextChatMsg(to_ip_value, text_msg_req, rtvalue);
}