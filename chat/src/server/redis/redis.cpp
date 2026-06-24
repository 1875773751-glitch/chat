#include "redis/redis.h"

#include <iostream>

using namespace std;


        Redis::Redis():_context(nullptr)
        {}
        Redis::~Redis()
        {
            if(_context != nullptr)
            {
                redisFree(_context);
            }
        }

        //连接Redis
        bool Redis::connect()
        {
            _context = redisConnect("127.0.0.1", 6379);

            if(_context == nullptr)
            {
                cerr << "redis connect failed"
                << endl;
                return false;
            }
            
             if(_context->err)
            {
                cerr << _context->errstr
                << endl;

                return false;
            }

            cout << "redis connect success"
            << endl;

            return true;
        }

        // ====================================
        // 用户在线路由
        // ====================================
        bool Redis::set(
            int userid,
            const std::string& serverId,
            int ttl)
            {
                string key = to_string(userid);
                redisReply* reply = (redisReply*)redisCommand(
                    _context,
                    "SETEX %s %d %s",
                    key.c_str(),
                    ttl,
                    serverId.c_str());
                if(reply == nullptr)
                {
                    return false;
                }
                freeReplyObject(reply);
                return true;
            }
        
        //获取用户所在的服务器
        string Redis::get(int userid)
        {
            string key = to_string(userid);
             redisReply* reply =
                (redisReply*)redisCommand(
                _context,
                "GET %s",
                key.c_str());
            
            if(reply == nullptr)
            {
                return "";
            }

            string result;

            if(reply->type == REDIS_REPLY_STRING)
            {
                result = reply->str;
            }

            freeReplyObject(reply);

            return result;
            
        }

        //删除在线路由
        bool Redis::del(int userid)
        {
            string key = to_string(userid);

            redisReply* reply =
                (redisReply*)redisCommand(
                _context,
                "DEL %s",
                key.c_str());

            if(reply == nullptr)
            {
                return false;
            }

            freeReplyObject(reply);

            return true;
        }

        bool Redis::expireUserRoute(int userid, int ttl)
        {
            string key = to_string(userid);
            redisReply* reply =
                (redisReply*)redisCommand(
                _context,
                "EXPIRE %s %d",
                key.c_str(),
                ttl);

            if(reply == nullptr)
            {
                return false;
            }

            bool ok = reply->integer == 1;
            freeReplyObject(reply);

            return ok;
        }
