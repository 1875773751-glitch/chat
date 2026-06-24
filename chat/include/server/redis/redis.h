#ifndef REDIS_H
#define REDIS_H

#include <hiredis/hiredis.h>

#include <string>

class Redis
{
    public:
        Redis();
        ~Redis();

        //连接Redis
        bool connect();

        // ====================================
        // 用户在线路由
        // ====================================
        bool set(
            int userid,
            const std::string& serverId,
            int ttl = 60);
        
        //获取用户所在的服务器
        std::string get(int userid);

        //删除在线路由
        bool del(int userid);

        bool expireUserRoute(int userid, int ttl = 60);
    private:
        redisContext* _context;
};

#endif
