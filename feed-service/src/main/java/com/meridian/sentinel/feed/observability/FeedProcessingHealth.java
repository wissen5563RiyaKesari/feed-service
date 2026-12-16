package com.meridian.sentinel.feed.observability;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

@Component
public final class FeedProcessingHealth implements HealthIndicator {
    private final KafkaListenerEndpointRegistry listeners;
    private final ObjectProvider<DataSource> dataSources;
    private final KafkaBrokerProbe broker;
    private final boolean storeEnabled;
    private final int validationTimeoutSeconds;
    private final Set<TopicPartition> blockedPartitions = ConcurrentHashMap.newKeySet();

    public FeedProcessingHealth(KafkaListenerEndpointRegistry listeners, ObjectProvider<DataSource> dataSources,
            KafkaBrokerProbe broker,
            @Value("${sentinel.feed.store.enabled:false}") boolean storeEnabled,
            @Value("${sentinel.feed.health.store-validation-timeout-seconds:2}") int validationTimeoutSeconds) {
        if (validationTimeoutSeconds < 1) {
            throw new IllegalArgumentException("Store health validation timeout must be positive.");
        }
        this.listeners = listeners;
        this.dataSources = dataSources;
        this.broker = java.util.Objects.requireNonNull(broker, "broker");
        this.storeEnabled = storeEnabled;
        this.validationTimeoutSeconds = validationTimeoutSeconds;
    }

    public void blocked(String topic, int partition) {
        blockedPartitions.add(new TopicPartition(topic, partition));
    }

    public void recovered(String topic, int partition) {
        blockedPartitions.remove(new TopicPartition(topic, partition));
    }

    @Override
    public Health health() {
        Collection<MessageListenerContainer> containers = listeners.getListenerContainers();
        Set<TopicPartition> assigned = new HashSet<>();
        boolean running = !containers.isEmpty();
        boolean assignedAll = !containers.isEmpty();
        for (MessageListenerContainer container : containers) {
            running &= container.isRunning();
            Collection<TopicPartition> partitions = container.getAssignedPartitions();
            assignedAll &= partitions != null && !partitions.isEmpty();
            if (partitions != null) {
                assigned.addAll(partitions);
            }
        }
        boolean blocked = assigned.stream().anyMatch(blockedPartitions::contains);
        DataSource source = dataSources.getIfAvailable();
        boolean storeReady = !storeEnabled;
        String storeStatus = storeEnabled ? "unavailable" : "disabled";
        if (storeEnabled && source != null) {
            try (Connection connection = source.getConnection()) {
                storeReady = connection.isValid(validationTimeoutSeconds);
                storeStatus = storeReady ? "available" : "unavailable";
            } catch (SQLException exception) {
                return Health.down().withDetail("store", "unavailable")
                        .withDetail("assignedPartitions", assigned.size()).build();
            }
        }
        boolean brokerAvailable = storeReady && broker.isAvailable();
        Health.Builder result = running && assignedAll && !blocked && storeReady && brokerAvailable
                ? Health.up() : Health.outOfService();
        return result.withDetail("listenersRunning", running)
                .withDetail("assignedPartitions", assigned.size())
                .withDetail("allListenersAssigned", assignedAll)
                .withDetail("processingBlocked", blocked)
                .withDetail("broker", brokerAvailable ? "available" : "unavailable")
                .withDetail("store", storeStatus).build();
    }
}
