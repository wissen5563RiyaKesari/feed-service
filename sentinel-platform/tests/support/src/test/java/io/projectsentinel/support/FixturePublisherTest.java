package io.projectsentinel.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

class FixturePublisherTest {
    @Test
    void recordsPreservePoisonKeyAndNormalHeaders() throws Exception {
        Path poison = Path.of("../../fixtures/scenarios/unparseable_line.jsonl").toAbsolutePath().normalize();
        List<ProducerRecord<String, String>> poisonRecords = FixturePublisher.records(poison);
        assertFalse(poisonRecords.isEmpty());
        assertEquals("poison", poisonRecords.get(0).key());
        assertEquals(0, poisonRecords.get(0).headers().toArray().length);

        Path normal = Path.of("../../fixtures/scenarios/model_workflow_mismatch.jsonl").toAbsolutePath().normalize();
        ProducerRecord<String, String> normalRecord = FixturePublisher.records(normal).get(0);
        assertNotNull(normalRecord.key());
        assertTrue(normalRecord.headers().lastHeader("sourceSystem") != null);
        assertTrue(normalRecord.headers().lastHeader("contractVersion") != null);
    }

    @Test
    void recordsHandleHeaderlessAndEmptyRecordPayload() throws Exception {
        var fixture = Files.createTempFile("sentinel-fixture", ".jsonl");
        Files.writeString(fixture,
                "{\"header\":{\"sourceSystem\":\"X\",\"contractVersion\":\"1.0\"},\"records\":[]}\n"
                + "not-json\n");
        var records = FixturePublisher.records(fixture);
        assertEquals(2, records.size());
        assertEquals("poison", records.get(0).key());
        assertEquals("poison", records.get(1).key());
        assertEquals(0, records.get(0).headers().toArray().length);
    }

    @Test
    void publishReportsUnavailableBroker() throws Exception {
        var fixture = Path.of("../../fixtures/scenarios/model_workflow_mismatch.jsonl").toAbsolutePath().normalize();
        assertThrows(Exception.class, () ->
                FixturePublisher.publish("127.0.0.1:1", "fixture-offline", fixture));
    }

    @Test
    void publishesAndReadsNormalFixtureThroughKafkaContainer() throws Exception {
        var kafka = SharedContainers.kafka();
        String topic = "sentinel-fixture-" + System.nanoTime();
        Topics.create(kafka.getBootstrapServers(), Collections.singleton(topic));
        FixturePublisher.publish(kafka.getBootstrapServers(), topic,
                Path.of("../../fixtures/scenarios/model_workflow_mismatch.jsonl").toAbsolutePath().normalize());

        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "fixture-test-" + System.nanoTime());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties)) {
            consumer.subscribe(Collections.singleton(topic));
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(30));
            assertFalse(records.isEmpty());
            var record = records.iterator().next();
            assertEquals("LEDGERONE-20261104-900003", FixtureLoader.parse(record.value()).path("header").path("messageId").asText());
            assertNotNull(record.headers().lastHeader("sourceSystem"));
            assertNotNull(record.headers().lastHeader("contractVersion"));
            assertEquals(StandardCharsets.UTF_8.decode(java.nio.ByteBuffer.wrap(record.headers().lastHeader("sourceSystem").value())).toString(), "LEDGERONE");
        }
    }
}
