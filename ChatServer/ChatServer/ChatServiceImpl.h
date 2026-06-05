#pragma once

#include <grpcpp/grpcpp.h>
#include "message.grpc.pb.h"
#include "message.pb.h"
#include <mutex>
#include "data.h"

// 简化gRPC服务端核心类的命名空间，方便代码书写
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::Status;

// 简化protobuf定义的 所有请求/响应 消息结构体
using message::AddFriendReq;
using message::AddFriendRsp;

using message::AuthFriendReq;
using message::AuthFriendRsp;

using message::ChatService;
using message::TextChatMsgReq;
using message::TextChatMsgRsp;
using message::TextChatData;

// ====================== gRPC服务端实现类 ======================
// 继承 protobuf 自动生成的 ChatService::Service 基类
// 作用：实现gRPC服务端的所有接口，接收并处理其他服务的远程RPC调用
class ChatServiceImpl : public ChatService::Service
{
public:
    // 构造函数：初始化服务端相关资源
    ChatServiceImpl();

    // 重写gRPC基类的纯虚函数：处理【添加好友】的远程请求
    // context：gRPC上下文（保存请求元信息、状态等）
    // request：接收客户端/其他服务发来的请求数据
    // reply：封装响应数据，返回给调用方
    Status NotifyAddFriend(ServerContext* context, const AddFriendReq* request,
        AddFriendRsp* reply) override;

    // 重写gRPC基类的纯虚函数：处理【好友认证】的远程请求
    Status NotifyAuthFriend(ServerContext* context,
        const AuthFriendReq* request, AuthFriendRsp* response) override;

    // 重写gRPC基类的纯虚函数：处理【转发文本聊天消息】的远程请求
    Status NotifyTextChatMsg(::grpc::ServerContext* context,
        const TextChatMsgReq* request, TextChatMsgRsp* response) override;

    // 普通成员函数：预留接口，用于查询用户基础信息（业务辅助）
    bool GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo);

private:
};

