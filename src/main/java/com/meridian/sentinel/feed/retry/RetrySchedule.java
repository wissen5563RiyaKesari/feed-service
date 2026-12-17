package com.meridian.sentinel.feed.retry;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

import com.meridian.sentinel.feed.config.FeedProperties;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

public final class RetrySchedule implements BackOff {
    private final int maxAttempts;
    private final List<Long> delaysMillis;

    public RetrySchedule(FeedProperties.Retry retry) {
        Objects.requireNonNull(retry, "retry");
        maxAttempts = retry.getMaxAttempts();
        List<Integer> seconds = Objects.requireNonNull(retry.getBackoffSeconds(), "backoffSeconds");
        if (maxAttempts < 1 || seconds.size() < maxAttempts - 1
                || seconds.stream().anyMatch(value -> value == null || value <= 0)) {
            throw new IllegalArgumentException("Retry schedule requires a positive delay for each retry.");
        }
        delaysMillis = seconds.subList(0, maxAttempts - 1).stream()
                .map(value -> Duration.ofSeconds(value).toMillis()).toList();
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public long delayBeforeAttempt(int attempt) {
        if (attempt < 2 || attempt > maxAttempts) {
            throw new IllegalArgumentException("Attempt must identify a configured retry.");
        }
        return delaysMillis.get(attempt - 2);
    }

    @Override
    public BackOffExecution start() {
        return new BackOffExecution() {
            private int index;

            @Override
            public long nextBackOff() {
                return index < delaysMillis.size() ? delaysMillis.get(index++) : STOP;
            }
        };
    }
}
