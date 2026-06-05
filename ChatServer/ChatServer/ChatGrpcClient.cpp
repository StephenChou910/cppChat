#include "ChatGrpcClient.h"

#include "RedisMgr.h"
#include "ConfigMgr.h"
#include "UserMgr.h"

#include "CSession.h"
#include "MysqlMgr.h"


// ====================== 构造函数：初始化gRPC连接池 ======================
// 核心作用：读取配置文件，解析所有集群内的服务节点，为每个节点创建连接池
ChatGrpcClient::ChatGrpcClient()
{
    // 获取配置管理器单例，读取配置文件
    auto& cfg = ConfigMgr::Inst();
    auto server_list = cfg["PeerServer"]["Servers"];

    // 定义字符串数组，存储分割后的服务名称
    std::vector<std::string> words;
    // 字符串流，用于分割逗号分隔的服务列表
    std::stringstream ss(server_list);
    std::string word;

    // 按逗号分割配置文件中的服务列表，存入vector
    while (std::getline(ss, word, ',')) {
        words.push_back(word);
    }

    // 遍历所有服务名称，为每个有效服务创建连接池
    for (auto& word : words) {
        if (cfg[word]["Name"].empty()) {
            continue;
        }
        // 核心：创建连接池（大小5），存入 _pools 映射表
        // key：服务名称  value：该服务对应的gRPC连接池
        _pools[cfg[word]["Name"]] = std::make_unique<ChatConPool>(5, cfg[word]["Host"], cfg[word]["Port"]);
    }

}

// 【gRPC客户端】跨服务器通知添加好友请求
// 作用：目标用户不在本服务器时，通过RPC远程调用，将好友申请通知发送到目标服务器
// server_ip：目标用户所在的服务器名称
// req：封装好的好友申请请求数据
// 返回值：RPC调用的响应结果
AddFriendRsp ChatGrpcClient::NotifyAddFriend(std::string server_ip, const AddFriendReq& req) {
    // 定义RPC响应对象
    AddFriendRsp rsp;
    // Defer延迟机制：函数退出前，默认设置响应为成功状态
    Defer defer([&rsp, &req]() {
        rsp.set_error(ErrorCodes::Success);
        rsp.set_applyuid(req.applyuid());
        rsp.set_touid(req.touid());
        });

    // 1. 在连接池映射表中，查找目标服务器对应的gRPC连接池
    auto find_iter = _pools.find(server_ip);
    // 未找到目标服务器的连接池（无此服务节点），直接返回默认响应
    if (find_iter == _pools.end()) {
        return rsp;
    }

    // 2. 获取目标服务器的连接池
    auto& pool = find_iter->second;
    // gRPC请求上下文（管理调用状态、元数据）
    ClientContext context;
    // 3. 从连接池中**获取一个可用的gRPC客户端连接(Stub)**
    auto stub = pool->getConnection();
    // 4. 发起gRPC远程调用：通知目标服务器处理好友申请
    Status status = stub->NotifyAddFriend(&context, req, &rsp);

    // Defer延迟机制：函数退出前，**自动将gRPC连接归还到连接池**
    Defer defercon([&stub, this, &pool]() {
        pool->returnConnection(std::move(stub));
        });

    // 5. 判断RPC调用是否失败（网络异常/目标服务宕机）
    if (!status.ok()) {
        rsp.set_error(ErrorCodes::RPCFailed);
        return rsp;
    }

    return rsp;
}


// gRPC客户端：跨服务器通知【好友申请已同意】
// server_ip：目标用户所在的服务器名称
// req：封装好的好友认证请求数据（双方UID、聊天记录等）
// 返回值：RPC调用的响应结果
AuthFriendRsp ChatGrpcClient::NotifyAuthFriend(std::string server_ip, const AuthFriendReq& req) {
    // 1. 初始化RPC响应对象，默认设置错误码为【成功】
    AuthFriendRsp rsp;
    rsp.set_error(ErrorCodes::Success);

    // 2. Defer延迟机制：函数退出前，自动回填响应数据（双方UID）
    Defer defer([&rsp, &req]() {
        rsp.set_fromuid(req.fromuid());// 回填同意方UID
        rsp.set_touid(req.touid());// 回填申请方UID
        });

    // 3. 从连接池映射表中，查找目标服务器的gRPC连接池
    auto find_iter = _pools.find(server_ip);
    // 未找到目标服务器连接池（无该服务节点），直接返回默认响应
    if (find_iter == _pools.end()) {
        return rsp;
    }


    // 4. 获取目标服务器的gRPC连接池
    auto& pool = find_iter->second;
    // gRPC客户端上下文（管理请求状态、超时、元数据）
    ClientContext context;
    // 5. 从连接池中【获取一个可用的gRPC客户端连接(Stub)】
    auto stub = pool->getConnection();
    // 6. 发起gRPC远程调用：通知目标服务器处理好友认证
    Status status = stub->NotifyAuthFriend(&context, req, &rsp);

    // 7. Defer延迟机制：函数退出前，【自动将gRPC连接归还到连接池】
    // 核心作用：杜绝连接泄漏，保证连接池连接循环复用
    Defer defercon([&stub, this, &pool]() {
        pool->returnConnection(std::move(stub));
        });

    // 8. 判断RPC调用是否失败（网络异常、目标服务宕机、调用超时）
    if (!status.ok()) {
        rsp.set_error(ErrorCodes::RPCFailed);
        return rsp;
    }

    return rsp;
}

bool ChatGrpcClient::GetBaseInfo(std::string base_key, int uid, std::shared_ptr<UserInfo>& userinfo) {
    return true;
}




// gRPC客户端：跨服务器转发【文本聊天消息】
// server_ip: 接收方所在的目标服务器名称
// req: 封装好的文本消息gRPC请求体（发送方UID、接收方UID、消息列表）
// rtvalue: 本地响应JSON（本函数未直接使用，为上层业务预留）
// 返回值: RPC调用的响应结果
TextChatMsgRsp ChatGrpcClient::NotifyTextChatMsg(std::string server_ip,
    const TextChatMsgReq& req, const Json::Value& rtvalue) {

    // 1. 初始化gRPC响应对象，默认设置错误码为【成功】
    TextChatMsgRsp rsp;
    rsp.set_error(ErrorCodes::Success);


    // 2. Defer延迟机制：函数退出前自动回填响应数据（兜底保障）
   // 无论RPC调用成功/失败，都保证响应包含核心数据：收发方UID、消息列表
    Defer defer([&rsp, &req]() {
        rsp.set_fromuid(req.fromuid());
        rsp.set_touid(req.touid());

        // 遍历请求中的所有文本消息，复制到响应体中
        for (const auto& text_data : req.textmsgs()) {
            TextChatData* new_msg = rsp.add_textmsgs();  // 新增消息节点
            new_msg->set_msgid(text_data.msgid());       // 消息唯一ID
            new_msg->set_msgcontent(text_data.msgcontent());  // 消息内容
        }
        });


    // 3. 查找目标服务器对应的gRPC连接池
    // _pools是全局连接池映射表：key=服务器名，value=对应gRPC连接池
    auto find_iter = _pools.find(server_ip);
    // 未找到目标服务器连接池（无该节点），直接返回默认响应
    if (find_iter == _pools.end()) {
        return rsp;
    }

    // 4. 获取目标服务器的gRPC连接池
    auto& pool = find_iter->second;
    // gRPC客户端上下文（管理请求超时、元数据、状态）
    ClientContext context;
    // 5. 从连接池中**获取一个空闲的gRPC客户端连接(Stub)**
    auto stub = pool->getConnection();
    // 6. 发起gRPC远程调用：通知目标服务器处理文本消息
    Status status = stub->NotifyTextChatMsg(&context, req, &rsp);

    // 7. Defer延迟机制：函数退出前**自动归还gRPC连接到连接池**
    // 核心作用：杜绝连接泄漏，保证连接池连接循环复用，支撑高并发
    Defer defercon([&stub, this, &pool]() {
        pool->returnConnection(std::move(stub));
        });

    if (!status.ok()) {
        rsp.set_error(ErrorCodes::RPCFailed);
        return rsp;
    }

    return rsp;
}