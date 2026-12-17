package com.meridian.sentinel.feed.retry;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.Objects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.DefaultBackOffHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;

public final class RetryErrorHandlerFactory {
    private final RetrySchedule schedule;
    private final MarkerPublisher markers;
    private final TerminalRecovery recovery;
    private final ConcurrentMap<String, RetryMarker> pendingMarkers = new ConcurrentHashMap<>();

    public RetryErrorHandlerFactory(RetrySchedule schedule, MarkerPublisher markers, TerminalRecovery recovery) {
        this.schedule = Objects.requireNonNull(schedule, "schedule");
        this.markers = Objects.requireNonNull(markers, "markers");
        this.recovery = Objects.requireNonNull(recovery, "recovery");
    }

    public DefaultErrorHandler create() {
        return create(new DefaultBackOffHandler());
    }

    DefaultErrorHandler create(BackOffHandler backOffHandler) {
        var handler = new DefaultErrorHandler(recovery::recover, schedule, Objects.requireNonNull(backOffHandler));
        handler.setSeekAfterError(false);
        handler.setResetStateOnExceptionChange(false);
        handler.setRetryListeners((record, exception, attempt) -> {
            if (attempt < schedule.maxAttempts()) {
                publishRetryMarkers(record, attempt + 1);
            } else {
                publishPendingMarker(record);
            }
        });
        return handler;
    }

    private void publishRetryMarkers(ConsumerRecord<?, ?> record, int nextAttempt) {
        String deliveryKey = deliveryKey(record);
        RetryMarker pending = pendingMarkers.get(deliveryKey);
        if (pending != null) {
            markers.publish(pending);
            pendingMarkers.remove(deliveryKey, pending);
        }
        RetryMarker marker = new RetryMarker(record.topic(), record.partition(), record.offset(),
                nextAttempt, schedule.delayBeforeAttempt(nextAttempt));
        try {
            markers.publish(marker);
        } catch (RuntimeException exception) {
            pendingMarkers.put(deliveryKey, marker);
            throw exception;
        }
    }

    private void publishPendingMarker(ConsumerRecord<?, ?> record) {
        String deliveryKey = deliveryKey(record);
        RetryMarker pending = pendingMarkers.get(deliveryKey);
        if (pending != null) {
            markers.publish(pending);
            pendingMarkers.remove(deliveryKey, pending);
        }
    }

    private String deliveryKey(ConsumerRecord<?, ?> record) {
        return record.topic() + ":" + record.partition() + ":" + record.offset();
    }

    @FunctionalInterface
    public interface MarkerPublisher {
        void publish(RetryMarker marker);
    }

    @FunctionalInterface
    public interface TerminalRecovery {
        void recover(ConsumerRecord<?, ?> record, Exception failure);
    }
}
