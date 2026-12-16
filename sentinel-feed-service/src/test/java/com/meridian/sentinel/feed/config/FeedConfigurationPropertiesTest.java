package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.meridian.sentinel.feed.FeedServiceApplication;
import com.meridian.sentinel.feed.contract.ContractAdapter;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.consumer.LoggingFeedEnvelopeHandler;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.contract.ParseOutcome;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(
        classes = FeedServiceApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.kafka.listener.auto-startup=false",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.liquibase.LiquibaseAutoConfiguration"
        })
class FeedConfigurationPropertiesTest {
    @Autowired
    private FeedProperties properties;

    @Autowired
    private KafkaBootstrapProperties kafkaProperties;

    @Autowired
    private ContractAdapter contractAdapter;

    @Autowired
    private FeedEnvelopeHandler feedEnvelopeHandler;

    @MockBean
    private StoreTransactionPort storeTransactionPort;

    @Test
    void bindsDefaultsAndCreatesContractAdapter() {
        assertThat(kafkaProperties.getBootstrapServers()).isEqualTo("127.0.0.1:9092");
        assertThat(properties.getConsumer().getGroupPrefix()).isEqualTo("sentinel-feed");
        assertThat(properties.getConsumer().getConcurrency()).isEqualTo(1);
        assertThat(properties.getConsumer().getAckMode()).isEqualTo("MANUAL");
        assertThat(properties.getRetry().getMaxAttempts()).isEqualTo(5);
        assertThat(properties.getRetry().getBackoffSeconds()).containsExactly(2, 5, 10, 20, 40);
        assertThat(properties.getArchive().getRoot()).isEqualTo(java.nio.file.Path.of("archive"));
        assertThat(properties.getDualRun().isEnabled()).isFalse();
        assertThat(contractAdapter).isNotNull();
        assertThat(feedEnvelopeHandler).isInstanceOf(LoggingFeedEnvelopeHandler.class);
    }

    @Test
    void delegatesEnvelopeAndSchemaValidationToContractLibrary() {
        String envelope = """
                {"header":{"modelCode":"M-SIGN","workflowCode":"PNL_SIGNOFF","sourceSystem":"LEDGERONE",
                "messageId":"config-test","generatedAt":"2026-11-02T00:00:00Z","businessDate":"2026-11-02",
                "contractVersion":"1.0","recordCount":1},"records":[{}]}
                """;

        assertThat(contractAdapter.parse(envelope.getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(ParseOutcome.Parsed.class);
        assertThat(contractAdapter.validateRecord("M-SIGN", JsonNodeFactory.instance.objectNode()))
                .isNotEmpty();
    }
}
