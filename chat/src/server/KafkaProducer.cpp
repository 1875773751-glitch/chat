#include "KafkaProducer.hpp"
#include <iostream>

KafkaProducer::KafkaProducer(const std::string& brokers)
    : _brokers(brokers), _producer(nullptr), _conf(nullptr)
{
}

KafkaProducer::~KafkaProducer()
{
    if (_producer)
    {
        _producer->flush(1000); //阻塞等待 讲所有的消息发送完成
        delete _producer;
    }
    if (_conf)
        delete _conf;
}

bool KafkaProducer::init()
{
    std::string errstr;

    _conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL); // 创建一个 全局配置对象

    if (_conf->set("bootstrap.servers", _brokers, errstr) != RdKafka::Conf::CONF_OK) //设置 Kafka Broker 地址
    {
        std::cerr << errstr << std::endl;
        return false;
    }

    // 强可靠
    _conf->set("acks", "all", errstr); // ack = 0 : 不确认等待 ack = 1 : leader写成功就返回 ack = all / -1 ： 所有副本写成功

    _producer = RdKafka::Producer::create(_conf, errstr); // 真正创建 Kafka 生产者实例
    if (!_producer)
    {
        std::cerr << "create producer failed: " << errstr << std::endl;
        return false;
    }

    return true;
}


bool KafkaProducer::sendMessage(const std::string& topic,
                                const std::string& key,
                                const std::string& message)
{
    if (!_producer)
    {
        std::cerr << "producer is not initialized" << std::endl;
        return false;
    }

    // Use the overload that accepts topic name and explicit key pointer/length
    RdKafka::ErrorCode resp = _producer->produce(
        topic,                                // topic name
        RdKafka::Topic::PARTITION_UA,         // 自动分区
        RdKafka::Producer::RK_MSG_COPY,
        const_cast<char*>(message.c_str()),
        message.size(),
        key.empty() ? nullptr : key.data(),   // key pointer
        key.empty() ? 0 : key.size(),         // key length
        0,                                    // timestamp (int64_t), 0 = unset
        nullptr                               // message-opaque
    );

    if (resp != RdKafka::ERR_NO_ERROR)
    {
        std::cerr << "produce failed: " << RdKafka::err2str(resp) << std::endl;
        return false;
    }

    // 触发发送
    _producer->poll(0);

    return true;
}
