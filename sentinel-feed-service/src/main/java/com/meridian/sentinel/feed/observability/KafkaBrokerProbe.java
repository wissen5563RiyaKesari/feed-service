package com.meridian.sentinel.feed.observability;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

@Component
public final class KafkaBrokerProbe {
    private final KafkaAdmin kafkaAdmin;
    private final int timeoutSeconds;

    public KafkaBrokerProbe(KafkaAdmin kafkaAdmin,
            @Value("${sentinel.feed.health.kafka-validation-timeout-seconds:2}") int timeoutSeconds) {
        this.kafkaAdmin = Objects.requireNonNull(kafkaAdmin, "kafkaAdmin");
        if (timeoutSeconds < 1) {
            throw new IllegalArgumentException("Kafka health validation timeout must be positive.");
        }
        this.timeoutSeconds = timeoutSeconds;
    }

    public boolean isAvailable() {
        try {
            Admin client = Admin.create(kafkaAdmin.getConfigurationProperties());
            try {
                return !client.describeCluster().nodes().get(timeoutSeconds, TimeUnit.SECONDS).isEmpty();
            } finally {
                client.close(Duration.ofSeconds(timeoutSeconds));
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | KafkaException exception) {
            return false;
        }
    }
}
