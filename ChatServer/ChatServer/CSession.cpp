#include "CSession.h"
#include "CServer.h"
#include <iostream>
#include <sstream>
#include <json/json.h>
#include <json/value.h>
#include <json/reader.h>
#include "LogicSystem.h"

// 构造函数：初始化用户会话
// 参数：io_context网络上下文，server所属服务器
CSession::CSession(boost::asio::io_context& io_context,CServer* server):
    _socket(io_context), _server(server), _b_close(false), _b_head_parse(false) {
    // 生成唯一的UUID作为会话ID
    boost::uuids::uuid a_uuid = boost::uuids::random_generator()();
    _session_id = boost::uuids::to_string(a_uuid);
    // 初始化消息头接收节点（固定长度）
    _recv_head_node = make_shared<MsgNode>(HEAD_TOTAL_LEN);
}

CSession::~CSession() {
    std::cout << "~CSession destruct" << endl;
}

// 获取用户的网络套接字
tcp::socket& CSession::GetSocket() {
    return _socket;
}

// 获取会话唯一ID
std::string& CSession::GetSessionId() {
    return _session_id;
}

// 设置绑定的用户ID
void CSession::SetUserId(int uid) {
    _user_uid = uid;
}

// 获取绑定的用户ID
int CSession::GetUserUid() {
    return _user_uid;
}

// 启动会话：开始读取消息头
void CSession::Start() {
    AsyncReadHead(HEAD_TOTAL_LEN);
}

// 发送消息（字符串重载）
void CSession::Send(std::string msg, short msgid) {
    std::lock_guard<std::mutex> lock(_send_lock);
    int send_que_size = _send_que.size();
    // 发送队列溢出，拒绝发送
    if (send_que_size > MAX_SENDQUE) {
        std::cout << "session: " << _session_id << " send que fulled, size is " << MAX_SENDQUE << endl;
        return;
    }

    // 将消息加入发送队列
    _send_que.push(make_shared<SendNode>(msg.c_str(), msg.length(), msgid));
    // 队列已有消息，直接返回（等待上一条发送完成）
    if (send_que_size > 0) {
        return;
    }
    // 发送队列第一条消息
    auto& msgnode = _send_que.front();
    boost::asio::async_write(_socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
        std::bind(&CSession::HandleWrite, this, std::placeholders::_1, SharedSelf()));
}

// 发送消息（字符数组重载）
void CSession::Send(char* msg, short max_length, short msgid) {
    std::lock_guard<std::mutex> lock(_send_lock);
    int send_que_size = _send_que.size();
    if (send_que_size > MAX_SENDQUE) {
        std::cout << "session: " << _session_id << " send que fulled, size is " << MAX_SENDQUE << endl;
        return;
    }

    _send_que.push(make_shared<SendNode>(msg, max_length, msgid));
    if (send_que_size > 0) {
        return;
    }
    auto& msgnode = _send_que.front();
    boost::asio::async_write(_socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
        std::bind(&CSession::HandleWrite, this, std::placeholders::_1, SharedSelf()));
}

// 关闭会话：关闭网络套接字
void CSession::Close() {
    _socket.close();
    _b_close = true;
}

// 获取自身的智能指针（安全共享）
std::shared_ptr<CSession>CSession::SharedSelf() {
    return shared_from_this();
}

// 异步读取【消息头】（消息固定头部）
void CSession::AsyncReadHead(int total_len)
{
    auto self = shared_from_this();
    asyncReadFull(HEAD_TOTAL_LEN, [self, this](const boost::system::error_code& ec, std::size_t bytes_transfered) {
        try {
            // 读取失败：关闭会话
            if (ec) {
                std::cout << "handle read failed, error is " << ec.what() << endl;
                Close();
                _server->ClearSession(_session_id);
                return;
            }
            // 头部长度不匹配：关闭会话
            if (bytes_transfered < HEAD_TOTAL_LEN) {
                std::cout << "read length not match, read [" << bytes_transfered << "] , total ["
                    << HEAD_TOTAL_LEN << "]" << endl;
                Close();
                _server->ClearSession(_session_id);
                return;
            }

            // 解析消息ID（网络字节序转本地）
            _recv_head_node->Clear();
            memcpy(_recv_head_node->_data, _data, bytes_transfered);

            //获取头部MSGID数据
            short msg_id = 0;
            memcpy(&msg_id, _recv_head_node->_data, HEAD_ID_LEN);
            //网络字节序转化为本地字节序
            msg_id = boost::asio::detail::socket_ops::network_to_host_short(msg_id);
            std::cout << "msg_id is " << msg_id << endl;
            // 消息ID非法，清理会话
            if (msg_id > MAX_LENGTH) {
                std::cout << "invalid msg_id is " << msg_id << endl;
                _server->ClearSession(_session_id);
                return;
            }

            // 解析消息体长度
            short msg_len = 0;
            memcpy(&msg_len, _recv_head_node->_data + HEAD_ID_LEN, HEAD_DATA_LEN);
            //网络字节序转化为本地字节序
            msg_len = boost::asio::detail::socket_ops::network_to_host_short(msg_len);
            std::cout << "msg_len is " << msg_len << endl;
            // 消息体长度非法，清理会话
            if (msg_len > MAX_LENGTH) {
                std::cout << "invalid data length is " << msg_len << endl;
                _server->ClearSession(_session_id);
                return;
            }

            // 创建消息体接收节点，开始读取消息体
            _recv_msg_node = make_shared<RecvNode>(msg_len, msg_id);
            AsyncReadBody(msg_len);
        }
        catch (std::exception& e) {
            std::cout << "Exception code is " << e.what() << endl;
        }
        });
}

// 异步读取【消息体】
void CSession::AsyncReadBody(int total_len)
{
    auto self = shared_from_this();
    // 读取完整消息体
    asyncReadFull(total_len, [self, this, total_len](const boost::system::error_code& ec, std::size_t bytes_transfered) {
        try {
            if (ec) {
                // 读取失败：关闭会话，清理服务器中的会话记录
                std::cout << "handle read failed, error is " << ec.what() << endl;
                Close();
                _server->ClearSession(_session_id);
                return;
            }

            // 数据长度不匹配：关闭会话
            if (bytes_transfered < total_len) {
                std::cout << "read length not match, read [" << bytes_transfered << "] , total ["
                    << total_len << "]" << endl;
                Close();
                _server->ClearSession(_session_id);
                return;
            }

            // 复制消息体数据
            memcpy(_recv_msg_node->_data, _data, bytes_transfered);
            _recv_msg_node->_cur_len += bytes_transfered;
            _recv_msg_node->_data[_recv_msg_node->_total_len] = '\0';
            cout << "receive data is " << _recv_msg_node->_data << endl;

            // 将消息投递到逻辑系统，处理业务逻辑
            LogicSystem::GetInstance()->PostMsgToQue(make_shared<LogicNode>(shared_from_this(), _recv_msg_node));
            // 继续读取下一个消息头
            AsyncReadHead(HEAD_TOTAL_LEN);
        }
        catch (std::exception& e) {
            std::cout << "Exception code is " << e.what() << endl;
        }
        });
}

// 消息发送完成后的回调函数
void CSession::HandleWrite(const boost::system::error_code& error, std::shared_ptr<CSession> shared_self) {
    //增加异常处理
    try {
        auto self = shared_from_this();
        //发送成功
        if (!error) {
            std::lock_guard<std::mutex> lock(_send_lock);
            //cout << "send data " << _send_que.front()->_data+HEAD_LENGTH << endl;
            // 弹出已发送完成的消息
            _send_que.pop();
            // 队列还有消息，继续发送
            if (!_send_que.empty()) {
                auto& msgnode = _send_que.front();
                boost::asio::async_write(_socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
                    std::bind(&CSession::HandleWrite, this, std::placeholders::_1, shared_self));
            }
        }
        // 发送失败：关闭会话
        else {
            std::cout << "handle write failed, error is " << error.what() << endl;
            Close();
            _server->ClearSession(_session_id);
        }
    }
    catch (std::exception& e) {
        std::cerr << "Exception code : " << e.what() << endl;
    }

}

// 读取完整长度的数据（封装底层读取）
void CSession::asyncReadFull(std::size_t maxLength, std::function<void(const boost::system::error_code&, std::size_t)> handler)
{
    //清空接收缓冲区
    ::memset(_data, 0, MAX_LENGTH);
    // 启动循环补读，从0字节开始，读取maxLength长度
    asyncReadLen(0, maxLength, handler);
}

// 循环读取指定字节数（保证读满数据，解决半包问题）
void CSession::asyncReadLen(
    std::size_t read_len, //已读取完成的字节
    std::size_t total_len,//目标总长度（必须读满的字节数）
    std::function<void(const boost::system::error_code&, std::size_t)> handler)//完成回调（读满/出错时执行）
{
    auto self = shared_from_this();
    // 异步读取数据
    _socket.async_read_some(boost::asio::buffer(_data + read_len, total_len - read_len),
        //回调函数
        [read_len, total_len, handler, self](const boost::system::error_code& ec, std::size_t  bytesTransfered) {
            if (ec) {
                // 出现错误，调用回调函数
                handler(ec, read_len + bytesTransfered);
                return;
            }
            // 读满指定长度，执行回调
            if (read_len + bytesTransfered >= total_len) {
                //长度够了就调用回调函数
                handler(ec, read_len + bytesTransfered);
                return;
            }
            // 没有错误，且长度不足则继续读取
            self->asyncReadLen(read_len + bytesTransfered, total_len, handler);
        });
}

// LogicNode构造函数：绑定会话和接收的消息
LogicNode::LogicNode(shared_ptr<CSession> session,
    shared_ptr<RecvNode> recvnode) :_session(session), _recvnode(recvnode) {

}


//void CSession::AsyncReadBody(int total_len)
//{
//    auto self = shared_from_this();
//    asyncReadFull(total_len, [self, this, total_len](const boost::system::error_code& ec, std::size_t bytes_transfered) {
//        try {
//            if (ec) {
//                std::cout << "handle read failed, error is " << ec.what() << endl;
//                Close();
//                _server->ClearSession(_uuid);
//                return;
//            }
//            if (bytes_transfered < total_len) {
//                std::cout << "read length not match, read [" << bytes_transfered << "] , total ["
//                    << total_len << "]" << endl;
//                Close();
//                _server->ClearSession(_uuid);
//                return;
//            }
//            memcpy(_recv_msg_node->_data, _data, bytes_transfered);
//            _recv_msg_node->_cur_len += bytes_transfered;
//            _recv_msg_node->_data[_recv_msg_node->_total_len] = '\0';
//            cout << "receive data is " << _recv_msg_node->_data << endl;
//            //此处将消息投递到逻辑队列中
//            LogicSystem::GetInstance()->PostMsgToQue(make_shared<LogicNode>(shared_from_this(), _recv_msg_node));
//            //继续监听头部接受事件
//            AsyncReadHead(HEAD_TOTAL_LEN);
//        }
//        catch (std::exception& e) {
//            std::cout << "Exception code is " << e.what() << endl;
//        }
//        });
//}