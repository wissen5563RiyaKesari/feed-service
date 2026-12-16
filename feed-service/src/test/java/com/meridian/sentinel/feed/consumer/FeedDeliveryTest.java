package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.meridian.sentinel.contract.KafkaConventions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;

class FeedDeliveryTest {
    @Test
    void retainsRawBytesKeyHeadersAndKafkaCoordinates() {
        byte[] payload = "{\"raw\":true}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> record =
                new ConsumerRecord<>("sentinel.feed.alert", 2, 17L, "event-1", payload);
        record.headers().add(new RecordHeader(
                KafkaConventions.SOURCE_SYSTEM_HEADER, "WATCHTOWER".getBytes()));
        record.headers().add(new RecordHeader(
                KafkaConventions.CONTRACT_VERSION_HEADER, "1.0".getBytes()));

        FeedDelivery delivery = FeedDelivery.from(record);

        assertThat(delivery.key()).isEqualTo("event-1");
        assertThat(delivery.rawBytes()).containsExactly(payload);
        assertThat(delivery.headers().lastHeader(KafkaConventions.SOURCE_SYSTEM_HEADER).value())
                .containsExactly("WATCHTOWER".getBytes());
        assertThat(delivery.headers().lastHeader(KafkaConventions.CONTRACT_VERSION_HEADER).value())
                .containsExactly("1.0".getBytes());
        assertThat(delivery.topic()).isEqualTo("sentinel.feed.alert");
        assertThat(delivery.partition()).isEqualTo(2);
        assertThat(delivery.offset()).isEqualTo(17L);
    }
}
