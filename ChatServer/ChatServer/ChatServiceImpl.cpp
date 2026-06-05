#include "ChatServiceImpl.h"
#include "UserMgr.h"
#include "CSession.h"
#include <json/json.h>
#include <json/value.h>
#include <json/reader.h>
#include "RedisMgr.h"
#include "MysqlMgr.h"

ChatServiceImpl::ChatServiceImpl()
{

}

Status ChatServiceImpl::NotifyAddFriend(ServerContext* context, const AddFriendReq* request,
    AddFriendRsp* reply) {
    //查找用户是否在本服务器
    auto touid = request->touid();
    auto session = UserMgr::GetInstance()->GetSession(touid);

    Defer defer([request, reply]() {
        reply->set_error(ErrorCodes::Success);
        reply->set_applyuid(request->applyuid());
        reply->set_touid(request->touid());
        });

    //用户不在内存中则直接返回
    if (session == nullptr) {
        return Status::OK;
    }

    //在内存中则直接发送通知对方
    Json::Value  rtvalue;
    rtvalue["error"] = ErrorCodes::Success;
    rtvalue["applyuid"] = request->applyuid();
    rtvalue["name"] = request->name();
    rtvalue["desc"] = request->desc();
    rtvalue["icon"] = request->icon();
    rtvalue["sex"] = request->sex();
    rtvalue["nick"] = request->nick();

    std::string return_str = rtvalue.toStyledString();

    session->Send(return_str, ID_NOTIFY_ADD_FRIEND_REQ);

    return Status::OK;
}


// gRPC服务端接口：接收【跨服务器好友认证通知】
// context: gRPC服务端上下文  request: 远程服务器发来的好友认证请求数据  reply: 返回给调用方的响应
Status ChatServiceImpl::NotifyAuthFriend(ServerContext* context, const AuthFriendReq* request,
    AuthFriendRsp* reply) {
    // 1. 提取核心UID：被通知人（好友申请人）、通知人（同意申请的用户）
    auto touid = request->touid();
    auto fromuid = request->fromuid();
    // 2. 通过UserMgr查询【目标用户】是否在【本服务器】在线（获取通信会话）
    auto session = UserMgr::GetInstance()->GetSession(touid);


    // 3. Defer延迟机制：函数退出前，自动给远程服务器返回标准响应
    // 无论后续逻辑如何，都保证回填数据、返回成功状态，规范RPC通信
    Defer defer([request, reply]() {
        reply->set_error(ErrorCodes::Success);
        reply->set_fromuid(request->fromuid());
        reply->set_touid(request->touid());
        });

    // 4. 会话为空 → 用户不在本服务器在线 → 直接返回，不发送任何通知
    if (session == nullptr) {
        return Status::OK;
    }

    // 5. 用户在本服务器在线 → 组装客户端可识别的JSON通知消息
    Json::Value  rtvalue;
    rtvalue["error"] = ErrorCodes::Success;
    rtvalue["fromuid"] = request->fromuid();
    rtvalue["touid"] = request->touid();

    // 6. 查询同意方的基础信息（头像、昵称、性别等），完善通知内容
    std::string base_key = USER_BASE_INFO + std::to_string(fromuid);
    auto user_info = std::make_shared<UserInfo>();
    bool b_info = GetBaseInfo(base_key, fromuid, user_info);
    if (b_info) {
        rtvalue["name"] = user_info->name;
        rtvalue["nick"] = user_info->nick;
        rtvalue["icon"] = user_info->icon;
        rtvalue["sex"] = user_info->sex;
    }
    else {
        rtvalue["error"] = ErrorCodes::UidInvalid;
    }
    // 7. 将JSON对象转为字符串，通过用户的通信会话推送给客户端
    std::string return_str = rtvalue.toStyledString();

    session->Send(return_str, ID_NOTIFY_AUTH_FRIEND_REQ);

    return Status::OK;
}


// gRPC服务端接口：接收【跨服务器转发的文本聊天消息】
// context: gRPC服务端上下文  request: 远程服务器发来的聊天消息数据  reply: 返回给调用方的响应
Status ChatServiceImpl::NotifyTextChatMsg(::grpc::ServerContext* context,
    const TextChatMsgReq* request, TextChatMsgRsp* reply) {
    
    auto touid = request->touid();
    // 2. 核心：通过UserMgr查询【接收方是否在本服务器在线】
   // 获取用户的通信会话CSession，nullptr代表用户不在线/不在本服
    auto session = UserMgr::GetInstance()->GetSession(touid);
    reply->set_error(ErrorCodes::Success);

    //用户不在内存中则直接返回
    if (session == nullptr) {
        return Status::OK;
    }

    // 5. 用户在本服务器在线 → 组装客户端可识别的JSON格式消息
    Json::Value  rtvalue;
    rtvalue["error"] = ErrorCodes::Success;
    rtvalue["fromuid"] = request->fromuid();
    rtvalue["touid"] = request->touid();


    // 6. 遍历gRPC请求中的所有文本消息，封装为JSON数组（兼容批量消息）
    Json::Value text_array;
    for (auto& msg : request->textmsgs()) {
        Json::Value element;
        element["content"] = msg.msgcontent();
        element["msgid"] = msg.msgid();
        text_array.append(element);
    }
    rtvalue["text_array"] = text_array;  // 把消息数组放入响应体

    // 7. 将JSON对象转为字符串，准备发送给客户端
    std::string return_str = rtvalue.toStyledString();


    // 8. 核心：通过用户的CSession会话，将消息**实时推送给接收方客户端**
    session->Send(return_str, ID_NOTIFY_TEXT_CHAT_MSG_REQ);
    return Status::OK;
}

bool ChatServiceImpl::GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo) {
    return true;
}