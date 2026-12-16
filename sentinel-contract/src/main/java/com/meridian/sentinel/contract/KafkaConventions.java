package com.meridian.sentinel.contract;

import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.ModelCode;

import java.util.Objects;

public final class KafkaConventions {
    public static final String SIGN_TOPIC = "sentinel.feed.sign";
    public static final String ALERT_TOPIC = "sentinel.feed.alert";
    public static final String BREACH_TOPIC = "sentinel.feed.breach";
    public static final String RETRY_TOPIC = "sentinel.feed.retry";
    public static final String DLQ_TOPIC = "sentinel.feed.dlq";
    public static final String SOURCE_SYSTEM_HEADER = "sourceSystem";
    public static final String CONTRACT_VERSION_HEADER = "contractVersion";
    public static final String REPLAYED_FROM_HEADER = "replayed-from";

    private KafkaConventions() {
    }

    public static String topicFor(String modelCode) {
        if (modelCode == null) {
            throw new IllegalArgumentException("Unknown model code: null");
        }
        return switch (modelCode) {
            case "M-SIGN" -> SIGN_TOPIC;
            case "M-ALERT" -> ALERT_TOPIC;
            case "M-BREACH" -> BREACH_TOPIC;
            default -> throw new IllegalArgumentException("Unknown model code: " + modelCode);
        };
    }

    public static String topicFor(ModelCode modelCode) {
        return topicFor(wireModel(modelCode));
    }

    static String wireModel(ModelCode modelCode) {
        if (modelCode == null) {
            throw new IllegalArgumentException("Unknown model code: null");
        }
        return switch (modelCode) {
            case SIGN -> "M-SIGN";
            case ALERT -> "M-ALERT";
            case BREACH -> "M-BREACH";
        };
    }

    public static String kafkaKey(Envelope envelope) {
        Objects.requireNonNull(envelope, "envelope");
        if (envelope.records().isEmpty()) {
            throw new IllegalArgumentException("Cannot choose a Kafka key from an empty envelope");
        }
        String key = envelope.records().get(0).common().eventKey();
        if (key == null) {
            throw new IllegalArgumentException("First record has no eventKey");
        }
        return key;
    }
}
