package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.feed.FeedServiceApplication;
import com.meridian.sentinel.feed.observability.KafkaBrokerProbe;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.ContextConfiguration;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_E2E_BROKER", matches = ".+")
@SpringBootTest(classes = FeedServiceApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "management.server.port=0",
                "sentinel.feed.store.enabled=true",
                "sentinel.feed.consumer.group-prefix=sentinel-feed-phase8-${random.uuid}",
                "sentinel.feed.archive.root=target\\phase8-live-archive",
                "spring.kafka.bootstrap-servers=${SENTINEL_FEED_E2E_BROKER}",
                "spring.kafka.consumer.auto-offset-reset=earliest",
                "spring.datasource.url=${SENTINEL_FEED_TEST_URL}",
                "spring.datasource.username=${SENTINEL_FEED_TEST_USERNAME}",
                "spring.datasource.password=${SENTINEL_FEED_TEST_PASSWORD}",
                "spring.liquibase.change-log=classpath:db/changelog/db.changelog-master.xml"
        })
@ContextConfiguration(initializers = FeedLiveObservabilityTest.IsolatedEnvironment.class)
class FeedLiveObservabilityTest {
    @LocalManagementPort
    private int managementPort;
    @Autowired
    private TestRestTemplate http;
    @Autowired
    private MeterRegistry meters;
    @Autowired
    private KafkaBrokerProbe broker;

    @Test
    void exposesActualAssignmentsOutcomesAndKafkaLag() throws Exception {
        assertThat(broker.isAvailable()).isTrue();
        await(() -> http.getForEntity(healthUrl(), JsonNode.class).getStatusCode() == HttpStatus.OK);
        byte[] raw = ("{invalid-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        try (var producer = new KafkaProducer<String, byte[]>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("SENTINEL_FEED_E2E_BROKER"),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            producer.send(new ProducerRecord<>("sentinel.feed.alert", "phase8", raw)).get(30, TimeUnit.SECONDS);
        }
        await(() -> meters.find("sentinel.feed.rejected").tag("topic", "sentinel.feed.alert").counter() != null);
        assertThat(meters.get("sentinel.feed.received").tag("topic", "sentinel.feed.alert").counter().count())
                .isGreaterThanOrEqualTo(1);
        assertThat(meters.get("sentinel.feed.rejected").tag("topic", "sentinel.feed.alert").counter().count())
                .isGreaterThanOrEqualTo(1);
        try {
            await(() -> meters.getMeters().stream().anyMatch(meter -> meter.getId().getName().contains("records.lag")
                    && "sentinel.feed.alert".equals(meter.getId().getTag("topic"))));
        } catch (AssertionError failure) {
            throw new AssertionError("Kafka meters: " + meters.getMeters().stream()
                    .map(meter -> meter.getId().toString()).filter(id -> id.contains("kafka.consumer") && id.contains("lag"))
                    .sorted().toList(), failure);
        }
        String lagName = meters.getMeters().stream()
                .filter(meter -> meter.getId().getName().contains("records.lag")
                        && "sentinel.feed.alert".equals(meter.getId().getTag("topic")))
                .findFirst().orElseThrow().getId().getName();
        var lagResponse = http.getForEntity("http://127.0.0.1:" + managementPort
                + "/actuator/metrics/" + lagName + "?tag=topic:sentinel.feed.alert", JsonNode.class);
        assertThat(lagResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(lagResponse.getBody().path("measurements").isEmpty()).isFalse();
        assertThat(http.getForEntity(healthUrl(), JsonNode.class).getStatusCode()).isEqualTo(HttpStatus.OK);
        try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            var unavailable = new KafkaBrokerProbe(
                    new KafkaAdmin(Map.of("bootstrap.servers", "127.0.0.1:" + socket.getLocalPort())), 1);
            assertThat(unavailable.isAvailable()).isFalse();
        }
    }

    private String healthUrl() {
        return "http://127.0.0.1:" + managementPort + "/actuator/health";
    }

    private static void await(Check condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (!condition.ready()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Timed out waiting for isolated observability condition.");
            }
            Thread.sleep(200);
        }
    }

    @FunctionalInterface
    private interface Check {
        boolean ready() throws Exception;
    }

    static class IsolatedEnvironment implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        @Override
        public void initialize(ConfigurableApplicationContext context) {
            if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))
                    || System.getenv("SENTINEL_FEED_TEST_URL") == null) {
                throw new IllegalStateException("Use approved isolated Kafka/PostgreSQL and allow test writes.");
            }
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", System.getenv("SENTINEL_FEED_E2E_BROKER")))) {
                var existing = admin.listTopics().names().get(30, TimeUnit.SECONDS);
                var topics = List.of("sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach").stream()
                        .filter(topic -> !existing.contains(topic))
                        .map(topic -> new NewTopic(topic, 1, (short) 1)).toList();
                if (!topics.isEmpty()) {
                    admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted creating isolated test topics.", exception);
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException exception) {
                throw new IllegalStateException("Could not create isolated test topics.", exception);
            }
        }
    }
}
