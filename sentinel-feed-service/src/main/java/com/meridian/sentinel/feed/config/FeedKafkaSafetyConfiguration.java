package com.meridian.sentinel.feed.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.ContainerProperties.AckMode;

@Configuration(proxyBeanMethods = false)
public class FeedKafkaSafetyConfiguration {
    public FeedKafkaSafetyConfiguration(KafkaProperties properties) {
        Object autoCommit = properties.buildConsumerProperties().get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);
        if (!Boolean.FALSE.equals(autoCommit) && !"false".equalsIgnoreCase(String.valueOf(autoCommit))) {
            throw new IllegalStateException("spring.kafka consumer enable.auto.commit must be false.");
        }
        AckMode ackMode = properties.getListener().getAckMode();
        if (ackMode != AckMode.MANUAL && ackMode != AckMode.MANUAL_IMMEDIATE) {
            throw new IllegalStateException("spring.kafka.listener.ack-mode must be MANUAL or MANUAL_IMMEDIATE.");
        }
    }
}
