#include "offlinemessagemodel.hpp"
#include "db.h"

#include <cstdio>

bool OfflineMsgModel::insert(int fromid, int toid, const string &msg)
{
    char sql[2048] = {0};
    sprintf(sql,
            "insert into offline_message(from_id, to_id, message, status) "
            "values(%d, %d, '%s', 0)",
            fromid, toid, msg.c_str());

    MySQL mysql;
    if (mysql.connect())
    {
        return mysql.update(sql);
    }

    return false;
}

vector<string> OfflineMsgModel::query(int userid)
{
    char sql[1024] = {0};
    sprintf(sql,
            "select message from offline_message where to_id = %d and status != 2",
            userid);

    vector<string> vec;

    MySQL mysql;
    if (mysql.connect())
    {
        MYSQL_RES *res = mysql.query(sql);
        if (res != nullptr)
        {
            MYSQL_ROW row;
            while ((row = mysql_fetch_row(res)) != nullptr)
            {
                vec.push_back(row[0]);
            }
            mysql_free_result(res);
        }
    }

    return vec;
}

bool OfflineMsgModel::updateStatus(long messageid)
{
    char sql[1024] = {0};
    sprintf(sql,
            "update offline_message set status = 1 where message_id = %ld",
            messageid);

    MySQL mysql;
    if (mysql.connect())
    {
        return mysql.update(sql);
    }

    return false;
}

bool OfflineMsgModel::remove(long messageid)
{
    char sql[1024] = {0};
    sprintf(sql,
            "delete from offline_message where message_id = %ld",
            messageid);

    MySQL mysql;
    if (mysql.connect())
    {
        return mysql.update(sql);
    }

    return false;
}

bool OfflineMsgModel::removeAckedMsg(int userid)
{
    char sql[1024] = {0};
    sprintf(sql,
            "delete from offline_message where to_id = %d and status = 1",
            userid);

    MySQL mysql;
    if (mysql.connect())
    {
        return mysql.update(sql);
    }

    return false;
}
