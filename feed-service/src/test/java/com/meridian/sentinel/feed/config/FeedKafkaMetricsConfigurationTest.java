package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicInteger;

import com.meridian.sentinel.feed.consumer.FeedTopicResolver;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class FeedKafkaMetricsConfigurationTest {
    @Test
    void restoresOwnedKafkaTopicNamesWithoutChangingOtherMetrics() {
        var properties = new FeedProperties();
        properties.getDualRun().setEnabled(true);
        properties.getDualRun().setTopicSuffix(".dual");
        var registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new FeedKafkaMetricsConfiguration()
                .feedKafkaMetricTopicTags(new FeedTopicResolver(properties)));
        registry.gauge("kafka.consumer.fetch.manager.records.lag", java.util.List.of(
                io.micrometer.core.instrument.Tag.of("topic", "sentinel_feed_alert_dual")), new AtomicInteger(1));
        registry.counter("unrelated", "topic", "sentinel_feed_alert_dual").increment();

        assertThat(registry.find("kafka.consumer.fetch.manager.records.lag")
                .tag("topic", "sentinel.feed.alert.dual").gauge()).isNotNull();
        assertThat(registry.find("unrelated").tag("topic", "sentinel_feed_alert_dual").counter()).isNotNull();
    }
}
