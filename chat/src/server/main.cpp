#include "chatserver.hpp"
#include "chatservice.hpp"
#include <cstdlib>
#include <iostream>
#include <signal.h>

using namespace std;

void resetHandler(int)
{
    ChatService::instance()->reset();
    exit(0);
}

int main(int argc, char** argv)
{
    signal(SIGINT, resetHandler); //操作系统在帮你监听信号，一旦有信号就异步打断当前流程，执行 handler


    if(argc < 4)
    {
        cerr << "Usage: "
             << argv[0]
             << " <ip> <port> <serverId>"
             << endl;

        return -1;
    }

    // ====================================
    // 读取启动参数
    // ====================================

    string ip = argv[1];
    uint16_t port = atoi(argv[2]);
    string serverId = argv[3];

    ChatService::instance()->init(serverId);

    // ====================================
    // 启动muduo
    // ====================================
    EventLoop loop;
    InetAddress addr(ip , port);
    ChatServer server(&loop , addr , "Chatserver");
    server.start();
    loop.loop();

    return 0;
}
