package com.meridian.sentinel.feed.retry;

import java.util.Objects;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.KafkaConventions;
import org.springframework.kafka.core.KafkaTemplate;

public final class RetryMarkerKafkaPublisher implements RetryErrorHandlerFactory.MarkerPublisher {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public RetryMarkerKafkaPublisher(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper");
    }

    @Override
    public void publish(RetryMarker marker) {
        Objects.requireNonNull(marker, "marker");
        String payload;
        try {
            payload = objectMapper.writeValueAsString(marker);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not serialize retry marker.", exception);
        }
        try {
            kafkaTemplate.send(KafkaConventions.RETRY_TOPIC, marker.key(), payload).get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Retry marker publication was interrupted.", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("Retry marker publication failed.", exception.getCause());
        }
    }
}
