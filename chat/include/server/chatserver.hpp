#ifndef CHATSERVER_H
#define CHATSERVER_H

#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>
#include <string>

using namespace muduo;
using namespace muduo::net;

class ChatServer
{
public:
    ChatServer(EventLoop *loop,
               const InetAddress &listenAddr,
               const std::string &nameArg);

    void start();

private:
    void onConnection(const TcpConnectionPtr &con);
    void onMessage(const TcpConnectionPtr &con,
                   Buffer *buffer,
                   muduo::Timestamp time);

    TcpServer _server;
    EventLoop *_loop;
};

#endif
