#ifndef KAFKAPRODUCER_H
#define KAFKAPRODUCER_H

#include <librdkafka/rdkafkacpp.h>
#include <string>

class KafkaProducer
{
public:
    KafkaProducer(const std::string& brokers);
    ~KafkaProducer();

    bool init();

    bool sendMessage(const std::string& topic,
                     const std::string& key,
                     const std::string& message);

private:
    std::string _brokers;

    RdKafka::Producer* _producer;
    RdKafka::Conf* _conf;
};

#endif
