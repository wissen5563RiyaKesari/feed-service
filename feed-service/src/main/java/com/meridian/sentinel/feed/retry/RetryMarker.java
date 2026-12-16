package com.meridian.sentinel.feed.retry;

import java.util.Objects;

public record RetryMarker(String sourceTopic, int sourcePartition, long sourceOffset, int nextAttempt, long delayMillis) {
    public RetryMarker {
        Objects.requireNonNull(sourceTopic, "sourceTopic");
        if (sourceTopic.isBlank() || sourcePartition < 0 || sourceOffset < 0 || nextAttempt < 2 || delayMillis <= 0) {
            throw new IllegalArgumentException("Retry marker requires valid source coordinates, attempt and delay.");
        }
    }

    public String key() {
        return sourceTopic + ":" + sourcePartition + ":" + sourceOffset + ":" + nextAttempt;
    }
}
