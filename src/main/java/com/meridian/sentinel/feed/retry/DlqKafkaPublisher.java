package com.meridian.sentinel.feed.retry;

import java.util.Objects;
import java.util.concurrent.ExecutionException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.KafkaConventions;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.core.KafkaOperations;

public final class DlqKafkaPublisher {
    public static final String SIDECAR_HEADER = "sentinel-error-sidecar";

    private final KafkaOperations<String, byte[]> kafka;
    private final ObjectMapper mapper;

    public DlqKafkaPublisher(KafkaOperations<String, byte[]> kafka, ObjectMapper mapper) {
        this.kafka = Objects.requireNonNull(kafka, "kafka");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
    }

    public void publish(DlqMessage message) {
        Objects.requireNonNull(message, "message");
        byte[] sidecar;
        try {
            sidecar = mapper.writeValueAsBytes(new ErrorSidecar(message.sourceTopic(), message.sourcePartition(),
                    message.sourceOffset(), message.recordIndex(), message.messageId(), message.reasonCode(),
                    message.failureClass(), message.outcome(), message.caseId(), message.originalKey()));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not serialize DLQ sidecar.", exception);
        }
        RecordHeaders headers = new RecordHeaders();
        for (DlqMessage.OriginalHeader header : message.originalHeaders()) {
            headers.add(header.name(), header.value());
        }
        headers.add(SIDECAR_HEADER, sidecar);
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                KafkaConventions.DLQ_TOPIC, null, null, message.key(), message.rawBytes(), headers);
        try {
            kafka.send(record).get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("DLQ publication was interrupted.", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("DLQ publication failed.", exception.getCause());
        }
    }

    private record ErrorSidecar(String sourceTopic, int sourcePartition, long sourceOffset, int recordIndex,
            String messageId, String reasonCode, String failureClass, String outcome, String caseId,
            String originalKey) {
    }
}
