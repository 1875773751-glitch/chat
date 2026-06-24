#include "KafkaConsumer.hpp"
#include <iostream>
#include <stdexcept>
#include <thread>

KafkaConsumer::KafkaConsumer(const std::string& brokers, const std::string& groupId)
    : _brokers(brokers),
      _groupId(groupId),
      _consumer(nullptr),
      _running(false)
{
}

KafkaConsumer::~KafkaConsumer()
{
    stop();
    if (_consumer)
    {
        _consumer->close();
        delete _consumer;
    }
}

bool KafkaConsumer::init(const std::string& topic)
{
    _topic = topic;

    std::string errstr;

    //创建全局配置
    RdKafka::Conf* conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL); // 创建一个 全局配置对象

    //设置 broker
    if (conf->set("bootstrap.servers", _brokers, errstr) != RdKafka::Conf::CONF_OK)
    {
        std::cerr << "bootstrap.servers error: " << errstr << std::endl;
        return false;
    }

    //设置消费者组
    if (conf->set("group.id", _groupId, errstr) != RdKafka::Conf::CONF_OK)
    {
        std::cerr << "group.id error: " << errstr << std::endl;
        return false;
    }

    //自动提交 offset（可以根据需求调整）
    conf->set("enable.auto.commit", "true", errstr);


    //从最早开始消费（避免新消费者收不到历史数据）
    conf->set("auto.offset.reset", "earliest", errstr);


    //创建消费者
    _consumer = RdKafka::KafkaConsumer::create(conf, errstr);
    if (!_consumer)
    {
        std::cerr << "create consumer failed: " << errstr << std::endl;
        return false;
    }

    delete conf;

    //订阅 topic
    std::vector<std::string> topics = {_topic};
    RdKafka::ErrorCode err = _consumer->subscribe(topics);
    if (err)
    {
        std::cerr << "subscribe failed: " << RdKafka::err2str(err) << std::endl;
        return false;
    }

    return true;
}

void KafkaConsumer::start()
{
    _running = true;
    // 开一个独立线程消费
    std::thread t(&KafkaConsumer::consumeLoop, this);
    t.detach();
}

void KafkaConsumer::stop()
{
    _running = false;
}

void KafkaConsumer::setMessageHandler(MessageHandler handler)
{
    _handler = handler;
}

void KafkaConsumer::consumeLoop()
{
    while (_running)  //利用wakeuo()打断循环
    {
        //拉取消息
        RdKafka::Message* msg = _consumer->consume(1000);
        if (msg == nullptr)
        {
            continue;
        }

        switch (msg->err())
        {
        case RdKafka::ERR_NO_ERROR:
        {
            // 正常消息
            std::string key = msg->key() ? *msg->key() : "";
            std::string payload(
                static_cast<const char*>(msg->payload()),
                msg->len());

            //回调业务层
            if (_handler && !key.empty())
            {
                try
                {
                    _handler(stoi(key), payload);
                }
                catch (const std::exception &ex)
                {
                    std::cerr << "invalid kafka message key: " << key
                              << ", " << ex.what() << std::endl;
                }
            }

            break;
        }
        case RdKafka::ERR__TIMED_OUT:
            // 超时正常，不处理
            break;

        case RdKafka::ERR__PARTITION_EOF:
            // 分区读完了
            break;

        case RdKafka::ERR__INTR:  // wakeup 会触发这个
            break;

        default:
            std::cerr << "consume error: " << msg->errstr() << std::endl;
            break;
        }

        delete msg;
    }
}
