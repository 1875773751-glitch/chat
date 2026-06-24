#include "chatserver.hpp"
#include "chatservice.hpp"
#include "json.hpp"

#include <iostream>
#include <functional>
#include <string>

using namespace std;
using namespace std::placeholders;
using json = nlohmann::json;

ChatServer::ChatServer(EventLoop *loop,
        const InetAddress &listenAddr,
        const string &nameArg):_server(loop , listenAddr , nameArg),
        _loop(loop)
        {
            //注册链接回调
            _server.setConnectionCallback(std::bind(&ChatServer::onConnection,this,_1));
            //注册消息回调
            _server.setMessageCallback(std::bind(&ChatServer::onMessage,this,_1,_2,_3));
            //设置线程数量
            _server.setThreadNum(4);
        }

          //启动服务
    void ChatServer::start()
    {
        _server.start();
    }

    //上报连接相关信息的回调函数
    void ChatServer::onConnection(const TcpConnectionPtr &con)
    {
        if(!con->connected())
        {
            ChatService::instance()->clientCloseException(con);
            con->shutdown();
        }
    }

    //上报读写事件相关信息的回调单数

    void ChatServer::onMessage(const TcpConnectionPtr &con,
        Buffer *buffer,
       muduo::Timestamp time)
    {
        string buf = buffer->retrieveAllAsString();
        //数据的反序列化
        json js = json::parse(buf);
        //这样就实现了网络模块和业务模块的代码
        auto msgHandler = ChatService::instance()->getHandler(js["msgid"].get<int>());
        msgHandler(con,js,time);
    }