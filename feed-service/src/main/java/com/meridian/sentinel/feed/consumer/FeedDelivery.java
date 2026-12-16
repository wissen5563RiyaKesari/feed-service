package com.meridian.sentinel.feed.consumer;

import java.util.Objects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;

public record FeedDelivery(
        String key,
        byte[] rawBytes,
        Headers headers,
        String topic,
        int partition,
        long offset,
        long timestamp) {
    public FeedDelivery {
        Objects.requireNonNull(headers, "headers");
        Objects.requireNonNull(topic, "topic");
        rawBytes = rawBytes == null ? null : rawBytes.clone();
    }

    public static FeedDelivery from(ConsumerRecord<String, byte[]> record) {
        Objects.requireNonNull(record, "record");
        return new FeedDelivery(record.key(), record.value(), record.headers(), record.topic(),
                record.partition(), record.offset(), record.timestamp());
    }

    @Override
    public byte[] rawBytes() {
        return rawBytes == null ? null : rawBytes.clone();
    }
}
