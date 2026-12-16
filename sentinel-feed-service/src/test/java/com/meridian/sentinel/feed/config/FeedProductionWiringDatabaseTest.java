package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import com.meridian.sentinel.feed.FeedServiceApplication;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.consumer.FeedTopicListener;
import com.meridian.sentinel.feed.consumer.LoggingFeedEnvelopeHandler;
import com.meridian.sentinel.feed.store.MessageIdentity;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.ContextConfiguration;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_TEST_URL", matches = ".+")
@SpringBootTest(classes = FeedServiceApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "sentinel.feed.store.enabled=true",
                "sentinel.feed.archive.root=target\\oi10-spring-archive",
                "spring.kafka.bootstrap-servers=${SENTINEL_FEED_E2E_BROKER}",
                "spring.kafka.listener.auto-startup=false",
                "spring.datasource.url=${SENTINEL_FEED_TEST_URL}",
                "spring.datasource.username=${SENTINEL_FEED_TEST_USERNAME}",
                "spring.datasource.password=${SENTINEL_FEED_TEST_PASSWORD}",
                "spring.liquibase.change-log=classpath:db/changelog/db.changelog-master.xml"
        })
@ContextConfiguration(initializers = FeedProductionWiringDatabaseTest.IsolatedEnvironmentGuard.class)
class FeedProductionWiringDatabaseTest {
    @Autowired
    private FeedEnvelopeHandler handler;
    @Autowired
    private StoreTransactionPort store;
    @Autowired
    private FeedTopicListener listener;
    @Autowired
    private JdbcTemplate jdbc;

    @Test
    void realApplicationContextCommitsAuditOnlyRejectionsBeforeAcknowledgment() {
        assertThat(handler).isInstanceOf(LoggingFeedEnvelopeHandler.class);
        assertThat(AopUtils.isAopProxy(store)).isTrue();
        int facts = count("FACT_FEED_RECORD");
        int cases = count("HOSPITAL_CASE");
        int outcomes = count("OUTCOME_LOG");
        byte[] raw = ("{invalid-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        var identity = MessageIdentity.unparseable(raw);
        var record = new ConsumerRecord<>("sentinel.feed.alert", 0, 900000L,
                Instant.parse("2026-11-02T12:00:00Z").toEpochMilli(), TimestampType.CREATE_TIME,
                0, raw.length, "test-key", raw, new RecordHeaders(), java.util.Optional.empty());
        var acknowledgment = mock(Acknowledgment.class);
        doAnswer(invocation -> {
            assertThat(jdbc.queryForObject("SELECT IS_COMPLETE FROM PROCESSED_MESSAGE "
                    + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?", Boolean.class,
                    identity.type().name(), identity.value())).isTrue();
            assertThat(count("FACT_FEED_RECORD")).isEqualTo(facts);
            assertThat(count("HOSPITAL_CASE")).isEqualTo(cases);
            return null;
        }).when(acknowledgment).acknowledge();

        listener.onAlert(record, acknowledgment);
        listener.onAlert(record, acknowledgment);

        verify(acknowledgment, times(2)).acknowledge();
        assertThat(count("OUTCOME_LOG")).isEqualTo(outcomes + 2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM DLQ_OUTBOX WHERE IDENTITY_TYPE = ? "
                + "AND IDENTITY_VALUE = ?", Integer.class, identity.type().name(), identity.value())).isZero();
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
    }

    static class IsolatedEnvironmentGuard implements ApplicationContextInitializer<ConfigurableApplicationContext> {
        @Override
        public void initialize(ConfigurableApplicationContext context) {
            if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
                throw new IllegalStateException("Use an approved isolated database and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
            }
            String broker = System.getenv("SENTINEL_FEED_E2E_BROKER");
            if (broker == null || broker.isBlank()) {
                throw new IllegalStateException("An approved isolated Kafka broker is required.");
            }
        }
    }
}
