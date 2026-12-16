package io.projectsentinel.system;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.projectsentinel.support.Db;
import io.projectsentinel.support.DbProfile;
import io.projectsentinel.support.SharedContainers;
import io.projectsentinel.support.Topics;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

class ContainersSmokeIT {
    @Test
    void kafkaDbAndMailpitReachability() throws Exception {
        var kafka = SharedContainers.kafka();
        String topic = "sentinel-smoke-" + System.nanoTime();
        Topics.create(kafka.getBootstrapServers(), Collections.singleton(topic));

        Properties producerProperties = new Properties();
        producerProperties.put("bootstrap.servers", kafka.getBootstrapServers());
        producerProperties.put("key.serializer", StringSerializer.class.getName());
        producerProperties.put("value.serializer", StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties)) {
            producer.send(new ProducerRecord<>(topic, "key", "value")).get();
        }

        Properties consumerProperties = new Properties();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "smoke-" + System.nanoTime());
        consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            consumer.subscribe(Collections.singleton(topic));
            var records = consumer.poll(Duration.ofSeconds(30));
            assertFalse(records.isEmpty());
            assertEquals("value", records.iterator().next().value());
        }

        try (Connection connection = Db.profile(DbProfile.fromSystemProperty());
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT 1")) {
            assertTrue(result.next());
            assertEquals(1, result.getInt(1));
        }

        var mailpit = SharedContainers.mailpit();
        try (Socket socket = new Socket(mailpit.getHost(), mailpit.getMappedPort(1025))) {
            assertTrue(socket.isConnected());
            socket.getOutputStream().write(("EHLO sentinel\r\n").getBytes(StandardCharsets.UTF_8));
        }
    }
}
