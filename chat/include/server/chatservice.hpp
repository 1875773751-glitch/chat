#ifndef CHATSERVICE_H
#define CHATSERVICE_H

#include <muduo/net/TcpConnection.h>
#include <functional>
#include <mutex>
#include <array>
#include <string>
#include <unordered_map>
#include "KafkaProducer.hpp"
#include "KafkaConsumer.hpp"
#include "redis/redis.h"


// using namespace std;
// using namespace muduo;
// using namespace muduo::net;

#include "usermodel.hpp"
#include "offlinemessagemodel.hpp"
#include "friendmodel.hpp"
#include "groupmodel.hpp"
#include "json.hpp"

using json = nlohmann::json;
using MsgHandler =  std::function<void(const muduo::net::TcpConnectionPtr &con, json &js,muduo::Timestamp time )>;

//单例模式
class ChatService
{
public:
    //获取单例对象的接口
    static ChatService *instance();

    //进行kafka初始化
    void init(const std::string& serverId);

    //处理登录业务
    void login(const muduo::net::TcpConnectionPtr  &con,json &js,muduo::Timestamp time);
    //处理注册业务
    void reg(const muduo::net::TcpConnectionPtr  &con,json &js,muduo::Timestamp time);
    // 一对一聊天业务
    void oneChat(const muduo::net::TcpConnectionPtr &con, json &js, muduo::Timestamp time);
    // 添加好友业务
    void addFriend(const muduo::net::TcpConnectionPtr &con, json &js, muduo::Timestamp time);
    // 创建群组业务
    void createGroup(const muduo::net::TcpConnectionPtr &con, json &js, muduo::Timestamp time);
    // 加入群组业务
    void addGroup(const muduo::net::TcpConnectionPtr &con, json &js, muduo::Timestamp time);
    // 群组聊天业务
    void groupChat(const muduo::net::TcpConnectionPtr &con, json &js, muduo::Timestamp time);
    
    // 处理注销业务
    void loginout(const muduo::net::TcpConnectionPtr &conn, json &js, muduo::Timestamp time);

    // 处理客户端异常退出
    void clientCloseException(const muduo::net::TcpConnectionPtr &con);
    // 处理服务器异常退出   
    void reset();
    // 获取消息对应的处理器
    MsgHandler getHandler(int msgid);

    void handleKafkaMessage(int userid, std::string msg);

private:
    ChatService();

    // 存储消息id和其对应的业务处理方法
    std::unordered_map<int , MsgHandler> _msgHandlerMap;
    //存储在线用户的通信连接
    std::unordered_map<int , muduo::net::TcpConnectionPtr> _userConnMap;

    // 定义分段互斥锁（sharded mutex）以提高并发性能。
    // 通过用户 id 计算分段索引，对应分段上的互斥锁保护该分段内的连接。
    static constexpr std::size_t ConnShardCount = 64;
    std::array<std::mutex, ConnShardCount> _connMutexes;

    // 根据用户 id 计算分段索引（非负 id 假定）。
    inline std::size_t _getConnShard(int userid) const
    {
        return static_cast<std::size_t>(userid) % ConnShardCount;
    }

    // 返回针对某个用户分段的 unique_lock（按值返回，调用者会持有锁直到析构）
    inline std::unique_lock<std::mutex> _lockConn(int userid)
    {
        return std::unique_lock<std::mutex>(_connMutexes[_getConnShard(userid)]);
    }

    // 数据操作类对象
    UserModel _userModel;
    FriendModel _friendModel;
    GroupModel _groupModel;
    OfflineMsgModel _offlineMsgModel;

    KafkaProducer _kafkaProducer;
    KafkaConsumer _kafkaConsumer;

    // redis操作对象
    Redis _redis;
    
    std::string _serverId;
};

#endif
