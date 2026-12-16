package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;

import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.retry.RetryMarker;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class RetryObservabilityTest {
    @Test
    void countsOnlySuccessfullyPublishedRetryMarkers() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var registry = new SimpleMeterRegistry();
        var publisher = new RetryKafkaConfiguration().retryMarkerPublisher(kafka, new FeedMetrics(registry));
        var marker = new RetryMarker("sentinel.feed.alert", 0, 1, 2, 2000);
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(failed, CompletableFuture.completedFuture(null));

        assertThatThrownBy(() -> publisher.publish(marker)).isInstanceOf(IllegalStateException.class);
        assertThat(registry.find("sentinel.feed.retried").counter()).isNull();
        publisher.publish(marker);
        assertThat(registry.get("sentinel.feed.retried").tag("topic", "sentinel.feed.alert").counter().count())
                .isEqualTo(1);
    }
}
