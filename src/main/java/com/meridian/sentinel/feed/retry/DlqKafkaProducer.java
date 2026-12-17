package com.meridian.sentinel.feed.retry;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

public final class DlqKafkaProducer implements AutoCloseable {
    private final DefaultKafkaProducerFactory<String, byte[]> factory;
    private final DlqKafkaPublisher publisher;

    public DlqKafkaProducer(Map<String, Object> properties, ObjectMapper mapper) {
        Map<String, Object> producerProperties = new HashMap<>(Objects.requireNonNull(properties, "properties"));
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProperties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        factory = new DefaultKafkaProducerFactory<>(producerProperties);
        publisher = new DlqKafkaPublisher(new KafkaTemplate<>(factory), mapper);
    }

    public DlqKafkaPublisher publisher() {
        return publisher;
    }

    @Override
    public void close() {
        factory.destroy();
    }
}
