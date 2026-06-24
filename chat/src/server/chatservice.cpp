#include "chatservice.hpp"
#include "public.hpp"

#include <muduo/base/Logging.h>
#include <exception>
#include <iostream>
#include <string>
#include <vector>

using namespace muduo;
using namespace muduo::net;
using namespace std;
using namespace std::placeholders;

ChatService *ChatService::instance()
{
    static ChatService service;
    return &service;
}

ChatService::ChatService()
    : _kafkaProducer("localhost:9092"),
      _kafkaConsumer("localhost:9092", "chat_group")
{
    _msgHandlerMap.insert({LOGIN_MSG, bind(&ChatService::login, this, _1, _2, _3)});
    _msgHandlerMap.insert({LOGINOUT_MSG, bind(&ChatService::loginout, this, _1, _2, _3)});
    _msgHandlerMap.insert({REG_MSG, bind(&ChatService::reg, this, _1, _2, _3)});
    _msgHandlerMap.insert({ONE_CHAT_MSG, bind(&ChatService::oneChat, this, _1, _2, _3)});
    _msgHandlerMap.insert({ADD_FRIEND_MSG, bind(&ChatService::addFriend, this, _1, _2, _3)});
    _msgHandlerMap.insert({CREATE_GROUP_MSG, bind(&ChatService::createGroup, this, _1, _2, _3)});
    _msgHandlerMap.insert({ADD_GROUP_MSG, bind(&ChatService::addGroup, this, _1, _2, _3)});
    _msgHandlerMap.insert({GROUP_CHAT_MSG, bind(&ChatService::groupChat, this, _1, _2, _3)});
    _msgHandlerMap.insert({HEARTBEAT_MSG, [this](const TcpConnectionPtr &, json &js, Timestamp) {
        if (js.contains("id"))
        {
            _redis.expireUserRoute(js["id"].get<int>());
        }
    }});
}

void ChatService::init(const string &serverId)
{
    _serverId = serverId;

    if (!_redis.connect())
    {
        cerr << "Redis connect failed" << endl;
        exit(-1);
    }

    if (!_kafkaProducer.init())
    {
        cerr << "KafkaProducer init failed" << endl;
    }

    const string topic = serverId + "_topic";
    if (_kafkaConsumer.init(topic))
    {
        _kafkaConsumer.setMessageHandler(
            bind(&ChatService::handleKafkaMessage, this, _1, _2));
        _kafkaConsumer.start();
    }
}

void ChatService::login(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int id = js["id"].get<int>();
    string pwd = js["password"];
    User user = _userModel.query(id);

    if (user.getId() != id || user.getPwd() != pwd)
    {
        json response;
        response["msgid"] = LOGIN_MSG_ACK;
        response["errno"] = 1;
        response["errmsg"] = "id or password is invalid!";
        con->send(response.dump());
        return;
    }

    string serverId = _redis.get(id);
    if (!serverId.empty())
    {
        json response;
        response["msgid"] = LOGIN_MSG_ACK;
        response["errno"] = 2;
        response["errmsg"] = "this account is using, input another!";
        con->send(response.dump());
        return;
    }

    {
        auto lk = _lockConn(id);
        _userConnMap[id] = con;
    }

    _redis.set(id, _serverId);

    json response;
    response["msgid"] = LOGIN_MSG_ACK;
    response["errno"] = 0;
    response["id"] = user.getId();
    response["name"] = user.getName();

    vector<User> userVec = _friendModel.query(id);
    if (!userVec.empty())
    {
        vector<string> friends;
        for (User &friendUser : userVec)
        {
            json item;
            item["id"] = friendUser.getId();
            item["name"] = friendUser.getName();
            item["state"] = _redis.get(friendUser.getId()).empty() ? "offline" : "online";
            friends.push_back(item.dump());
        }
        response["friends"] = friends;
    }

    vector<string> offlineMsgs = _offlineMsgModel.query(id);
    if (!offlineMsgs.empty())
    {
        response["offlinemsg"] = offlineMsgs;
    }

    vector<Group> groups = _groupModel.queryGroups(id);
    if (!groups.empty())
    {
        vector<string> groupV;
        for (Group &group : groups)
        {
            json groupJson;
            groupJson["id"] = group.getId();
            groupJson["groupname"] = group.getName();
            groupJson["groupdesc"] = group.getDesc();

            vector<string> userV;
            for (GroupUser &groupUser : group.getUsers())
            {
                json item;
                item["id"] = groupUser.getId();
                item["name"] = groupUser.getName();
                item["state"] = _redis.get(groupUser.getId()).empty() ? "offline" : "online";
                item["role"] = groupUser.getRole();
                userV.push_back(item.dump());
            }
            groupJson["users"] = userV;
            groupV.push_back(groupJson.dump());
        }
        response["groups"] = groupV;
    }

    con->send(response.dump());
}

void ChatService::reg(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    string name = js["name"];
    string pwd = js["password"];

    User user;
    user.setName(name);
    user.setPwd(pwd);

    json response;
    response["msgid"] = REG_MSG_ACK;
    if (_userModel.insert(user))
    {
        response["errno"] = 0;
        response["id"] = user.getId();
    }
    else
    {
        response["errno"] = 1;
    }
    con->send(response.dump());
}

MsgHandler ChatService::getHandler(int msgid)
{
    auto it = _msgHandlerMap.find(msgid);
    if (it == _msgHandlerMap.end())
    {
        return [=](const TcpConnectionPtr &con, json &js, Timestamp time) {
            LOG_ERROR << "msgid:" << msgid << " can not find handler!";
        };
    }
    return it->second;
}

void ChatService::addFriend(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int userid = js["id"].get<int>();
    int friendid = js["friendid"].get<int>();

    _friendModel.insert(userid, friendid);
    _friendModel.insert(friendid, userid);
}

void ChatService::clientCloseException(const TcpConnectionPtr &con)
{
    User user;
    {
        // 遍历每个分段，按分段加锁并只扫描属于该分段的键，从而避免一次锁住所有分段。
        //这也是个优化的点，避免在用户数量较多时一次性锁住整个连接映射。
        bool found = false;
        for (std::size_t shard = 0; shard < ConnShardCount && !found; ++shard)
        {
            std::unique_lock<std::mutex> lk(_connMutexes[shard]);
            for (auto it = _userConnMap.begin(); it != _userConnMap.end(); ++it)
            {
                if (_getConnShard(it->first) != static_cast<std::size_t>(shard))
                    continue;
                if (it->second == con)
                {
                    user.setId(it->first);
                    _userConnMap.erase(it);
                    found = true;
                    break;
                }
            }
        }
    }

    if (user.getId() != -1)
    {
        _redis.del(user.getId());
        user.setState("offline");
        _userModel.updateState(user);
    }
}

void ChatService::reset()
{
    _userModel.resetState();
}

void ChatService::oneChat(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int toid = js["toid"].get<int>();

    {
        auto lk = _lockConn(toid);
        auto it = _userConnMap.find(toid);
        if (it != _userConnMap.end())
        {
            it->second->send(js.dump());
            return;
        }
    }

    string serverId = _redis.get(toid);
    if (serverId.empty())
    {
        int fromid = js["id"].get<int>();
        _offlineMsgModel.insert(fromid, toid, js.dump());
        return;
    }

    string topic = serverId + "_topic";
    if (!_kafkaProducer.sendMessage(topic, to_string(toid), js.dump()))
    {
        int fromid = js["id"].get<int>();
        _offlineMsgModel.insert(fromid, toid, js.dump());
    }
}

void ChatService::createGroup(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int userid = js["id"].get<int>();
    string name = js["groupname"];
    string desc = js["groupdesc"];

    Group group(-1, name, desc);
    if (_groupModel.createGroup(group))
    {
        _groupModel.addGroup(userid, group.getId(), "creator");
    }
}

void ChatService::addGroup(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int userid = js["id"].get<int>();
    int groupid = js["groupid"].get<int>();
    _groupModel.addGroup(userid, groupid, "normal");
}

void ChatService::groupChat(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int userid = js["id"].get<int>();
    int groupid = js["groupid"].get<int>();
    vector<int> useridVec = _groupModel.queryGroupUsers(userid, groupid);

    for (int id : useridVec)
    {
        auto lk = _lockConn(id);
        auto it = _userConnMap.find(id);
        if (it != _userConnMap.end())
        {
            it->second->send(js.dump());
        }
        else
        {
            _offlineMsgModel.insert(userid, id, js.dump());
        }
    }
}

void ChatService::loginout(const TcpConnectionPtr &con, json &js, Timestamp time)
{
    int userid = js["id"].get<int>();

    {
        auto lk = _lockConn(userid);
        auto it = _userConnMap.find(userid);
        if (it != _userConnMap.end())
        {
            _userConnMap.erase(it);
        }
    }

    _redis.del(userid);
}

void ChatService::handleKafkaMessage(int userid, string msg)
{
    {
        auto lk = _lockConn(userid);
        auto it = _userConnMap.find(userid);
        if (it != _userConnMap.end())
        {
            it->second->send(msg);
            return;
        }
    }

    int fromid = 0;
    try
    {
        json js = json::parse(msg);
        if (js.contains("id"))
        {
            fromid = js["id"].get<int>();
        }
    }
    catch (const std::exception &ex)
    {
        LOG_ERROR << "parse kafka message failed: " << ex.what();
    }

    _offlineMsgModel.insert(fromid, userid, msg);
}
