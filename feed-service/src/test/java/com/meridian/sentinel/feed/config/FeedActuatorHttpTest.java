package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.feed.FeedServiceApplication;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.http.HttpStatus;

@SpringBootTest(classes = FeedServiceApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "management.server.port=0",
                "spring.kafka.listener.auto-startup=false",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.liquibase.LiquibaseAutoConfiguration"
        })
class FeedActuatorHttpTest {
    @LocalManagementPort
    private int managementPort;
    @Autowired
    private TestRestTemplate http;
    @Autowired
    private FeedMetrics metrics;
    @MockBean
    private StoreTransactionPort store;
    @MockBean
    private Admin admin;

    @Test
    void exposesMetricsAndReportsUnavailableWhenProcessingIsNotReady() {
        var cluster = mock(DescribeClusterResult.class);
        when(admin.describeCluster()).thenReturn(cluster);
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(List.of()));

        metrics.received("sentinel.feed.alert");
        var metric = http.getForEntity("http://127.0.0.1:" + managementPort
                + "/actuator/metrics/sentinel.feed.received?tag=topic:sentinel.feed.alert", JsonNode.class);
        assertThat(metric.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(metric.getBody().path("measurements").get(0).path("value").asDouble()).isEqualTo(1);

        var health = http.getForEntity("http://127.0.0.1:" + managementPort + "/actuator/health", JsonNode.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(health.getBody().path("status").asText()).isEqualTo("OUT_OF_SERVICE");
        assertThat(health.getBody().path("components").isObject()).isTrue();
    }
}
