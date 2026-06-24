#ifndef KAFKACONSUMER_H
#define KAFKACONSUMER_H

#include <librdkafka/rdkafkacpp.h>
#include <atomic>
#include <functional>
#include <string>
#include <vector>

class KafkaConsumer
{
public:
    using MessageHandler = std::function<void(int, std::string)>;

    KafkaConsumer(const std::string& brokers, const std::string& groupId);
    ~KafkaConsumer();

    bool init(const std::string& topic);

    void start();

    void stop();

    void setMessageHandler(MessageHandler handler);

private:
    void consumeLoop();

    std::string _brokers;
    std::string _groupId;
    std::string _topic;
    std::atomic<bool> _running;

    RdKafka::KafkaConsumer* _consumer;
    MessageHandler _handler;
};
#endif
