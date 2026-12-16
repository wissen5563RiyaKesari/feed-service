package io.projectsentinel.support;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public final class FixturePublisher {
    public static List<ProducerRecord<String, String>> records(Path fixture) throws Exception {
        List<ProducerRecord<String, String>> records = new ArrayList<>();
        for (String line : FixtureLoader.lines(fixture)) {
            JsonNode message = FixtureLoader.parse(line);
            if (message == null || message.path("header").path("messageId").isMissingNode()) {
                records.add(new ProducerRecord<>("fixture", "poison", line));
                continue;
            }
            JsonNode header = message.path("header");
            JsonNode recordsNode = message.path("records");
            String key = recordsNode.isArray() && !recordsNode.isEmpty()
                    ? recordsNode.get(0).path("common").path("eventKey").asText("poison")
                    : "poison";
            ProducerRecord<String, String> record = new ProducerRecord<>("fixture", key, line);
            record.headers().add("sourceSystem", header.path("sourceSystem").asText("").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            record.headers().add("contractVersion", header.path("contractVersion").asText("").getBytes(java.nio.charset.StandardCharsets.UTF_8));
            records.add(record);
        }
        return records;
    }

    public static void publish(String bootstrap, String topic, Path fixture) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrap);
        properties.put("key.serializer", StringSerializer.class.getName());
        properties.put("value.serializer", StringSerializer.class.getName());
        properties.put("delivery.timeout.ms", "1000");
        properties.put("request.timeout.ms", "1000");
        properties.put("default.api.timeout.ms", "1000");
        properties.put("max.block.ms", "1000");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            for (ProducerRecord<String, String> record : records(fixture)) {
                ProducerRecord<String, String> copy = new ProducerRecord<>(topic, record.key(), record.value());
                record.headers().forEach(header -> copy.headers().add(header));
                producer.send(copy).get();
            }
        }
    }
}
