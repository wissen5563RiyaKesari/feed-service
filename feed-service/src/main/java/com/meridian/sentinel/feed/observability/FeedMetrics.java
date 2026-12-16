package com.meridian.sentinel.feed.observability;

import java.util.Objects;

import com.meridian.sentinel.feed.store.ProcessingResult;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public final class FeedMetrics {
    private final MeterRegistry registry;

    public FeedMetrics(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    public void received(String topic) {
        increment("received", topic);
    }

    public void committed(String topic, ProcessingResult result) {
        Objects.requireNonNull(result, "result");
        if (result.status() != ProcessingResult.ProcessingStatus.APPLIED) {
            return;
        }
        String outcome = Objects.requireNonNull(result.outcome(), "applied outcome");
        if (outcome.startsWith("ACCEPTED")) {
            increment("accepted", topic);
        } else if (outcome.startsWith("REJECT_") || "REFERENTIAL_WAIT".equals(outcome)) {
            increment("rejected", topic);
        }
    }

    public void retried(String topic) {
        increment("retried", topic);
    }

    public void parked(String topic) {
        increment("parked", topic);
    }

    private void increment(String event, String topic) {
        registry.counter("sentinel.feed." + event, "topic", Objects.requireNonNull(topic, "topic")).increment();
    }
}
