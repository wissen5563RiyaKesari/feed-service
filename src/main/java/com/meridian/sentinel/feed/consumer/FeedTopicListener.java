package com.meridian.sentinel.feed.consumer;

import java.util.Objects;

import com.meridian.sentinel.feed.observability.FeedProcessingHealth;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class FeedTopicListener {
    private final FeedEnvelopeCoordinator coordinator;
    private final FeedProcessingHealth health;

    public FeedTopicListener(FeedEnvelopeCoordinator coordinator, FeedProcessingHealth health) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.health = Objects.requireNonNull(health, "health");
    }

    @KafkaListener(
            topics = "#{@feedTopicResolver.signTopic}",
            groupId = "#{@feedTopicResolver.signGroupId}",
            concurrency = "${sentinel.feed.consumer.concurrency:1}")
    public void onSign(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
        processAndAcknowledge(record, acknowledgment);
    }

    @KafkaListener(
            topics = "#{@feedTopicResolver.alertTopic}",
            groupId = "#{@feedTopicResolver.alertGroupId}",
            concurrency = "${sentinel.feed.consumer.concurrency:1}")
    public void onAlert(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
        processAndAcknowledge(record, acknowledgment);
    }

    @KafkaListener(
            topics = "#{@feedTopicResolver.breachTopic}",
            groupId = "#{@feedTopicResolver.breachGroupId}",
            concurrency = "${sentinel.feed.consumer.concurrency:1}")
    public void onBreach(ConsumerRecord<String, byte[]> record, Acknowledgment acknowledgment) {
        processAndAcknowledge(record, acknowledgment);
    }

    private void processAndAcknowledge(
            ConsumerRecord<String, byte[]> record,
            Acknowledgment acknowledgment) {
        try {
            coordinator.process(FeedDelivery.from(record));
            acknowledgment.acknowledge();
            health.recovered(record.topic(), record.partition());
        } catch (RuntimeException exception) {
            health.blocked(record.topic(), record.partition());
            throw exception;
        }
    }
}
