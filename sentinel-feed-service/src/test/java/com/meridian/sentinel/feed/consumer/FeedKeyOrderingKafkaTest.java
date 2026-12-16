package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_ORDER_BROKER", matches = ".+")
class FeedKeyOrderingKafkaTest {
    @Test
    void twoConsumersPreserveSameKeyOrderWithinItsPartition() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
            throw new IllegalStateException("Use an approved isolated broker and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
        }
        String broker = System.getenv("SENTINEL_FEED_ORDER_BROKER");
        String topic = "phase7-order-" + UUID.randomUUID();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        String group = "phase7-order-" + UUID.randomUUID();
        var factory = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        var events = new ConcurrentLinkedQueue<Received>();
        var received = new CountDownLatch(40);
        var first = container(factory, topic, "first", events, received);
        var second = container(factory, topic, "second", events, received);
        first.start();
        second.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < deadline
                    && (first.getAssignedPartitions().size() != 1 || second.getAssignedPartitions().size() != 1)) {
                Thread.sleep(100);
            }
            assertThat(first.getAssignedPartitions()).hasSize(1);
            assertThat(second.getAssignedPartitions()).hasSize(1);
            assertThat(first.getAssignedPartitions()).doesNotContainAnyElementsOf(second.getAssignedPartitions());

            String firstKey = "event-key-0";
            String secondKey = IntStream.range(1, 1000).mapToObj(index -> "event-key-" + index)
                    .filter(key -> partition(key) != partition(firstKey)).findFirst().orElseThrow();
            try (var producer = new KafkaProducer<String, String>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
                for (int sequence = 0; sequence < 20; sequence++) {
                    producer.send(new ProducerRecord<>(topic, firstKey, Integer.toString(sequence))).get(30, TimeUnit.SECONDS);
                    producer.send(new ProducerRecord<>(topic, secondKey, Integer.toString(sequence))).get(30, TimeUnit.SECONDS);
                }
            }
            assertThat(received.await(60, TimeUnit.SECONDS)).isTrue();
            for (String key : List.of(firstKey, secondKey)) {
                List<Received> sameKey = events.stream().filter(event -> event.key().equals(key)).toList();
                assertThat(sameKey).extracting(Received::sequence)
                        .containsExactlyElementsOf(IntStream.range(0, 20).boxed().toList());
                assertThat(sameKey).extracting(Received::partition).containsOnly(partition(key));
                assertThat(sameKey).extracting(Received::consumer).containsOnly(sameKey.get(0).consumer());
            }
            assertThat(events).extracting(Received::consumer).contains("first", "second");
        } finally {
            first.stop();
            second.stop();
        }
    }

    private static KafkaMessageListenerContainer<String, String> container(
            DefaultKafkaConsumerFactory<String, String> factory, String topic, String name,
            ConcurrentLinkedQueue<Received> events, CountDownLatch received) {
        var properties = new ContainerProperties(topic);
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        properties.setMessageListener((MessageListener<String, String>) record -> {
            events.add(new Received(name, record.key(), record.partition(), Integer.parseInt(record.value())));
            received.countDown();
        });
        return new KafkaMessageListenerContainer<>(factory, properties);
    }

    private static int partition(String key) {
        return Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % 2;
    }

    private record Received(String consumer, String key, int partition, int sequence) {
    }
}
