#ifndef OFFLINEMESSAGEMODEL_H
#define OFFLINEMESSAGEMODEL_H

#include <string>
#include <vector>
using namespace std;

//提供离线消息表的操作接口方法
class OfflineMsgModel
{
public:

    // 插入离线消息
    bool insert(int fromid,
                int toid,
                const string &msg);

    // 查询未ACK消息
    vector<string> query(int userid);

    // 更新消息状态
    bool updateStatus(long messageid);

    // 删除ACK消息
    bool remove(long messageid);

    // 批量删除已ACK消息
    bool removeAckedMsg(int userid);
};



#endif





/* 重构后的离线消息表 主键消息id 加入 status 
CREATE TABLE offline_message
(
    message_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    
    from_id INT NOT NULL,
    to_id INT NOT NULL,

    message TEXT NOT NULL,

    status TINYINT DEFAULT 0,
        0 -> 未投递
        1 -> 已投递未ACK

    create_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
*/
