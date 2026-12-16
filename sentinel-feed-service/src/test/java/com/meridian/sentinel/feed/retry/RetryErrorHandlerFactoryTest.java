package com.meridian.sentinel.feed.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.meridian.sentinel.feed.config.FeedProperties;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.BackOffExecution;

class RetryErrorHandlerFactoryTest {
    @Test
    void retriesFourTimesWithConfiguredDelaysAndRecoversAfterFifthFailure() {
        List<Long> delays = new ArrayList<>();
        List<RetryMarker> markers = new ArrayList<>();
        AtomicInteger recoveries = new AtomicInteger();
        RetrySchedule schedule = new RetrySchedule(new FeedProperties.Retry());
        var factory = new RetryErrorHandlerFactory(schedule, markers::add,
                (record, exception) -> recoveries.incrementAndGet());
        var handler = factory.create(clock(delays));
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("sentinel.feed.alert", 2, 17L, "key", new byte[] {1});
        Consumer<?, ?> consumer = mock(Consumer.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        RuntimeException failure = new RuntimeException("store unavailable");

        for (int attempt = 1; attempt <= 4; attempt++) {
            assertThat(handler.handleOne(failure, record, consumer, container)).isFalse();
            assertThat(recoveries).hasValue(0);
        }
        assertThat(handler.handleOne(failure, record, consumer, container)).isTrue();

        assertThat(delays).containsExactly(2000L, 5000L, 10000L, 20000L);
        assertThat(markers).extracting(RetryMarker::nextAttempt).containsExactly(2, 3, 4, 5);
        assertThat(markers).extracting(RetryMarker::delayMillis).containsExactlyElementsOf(delays);
        assertThat(markers).extracting(RetryMarker::key).containsExactly(
                "sentinel.feed.alert:2:17:2", "sentinel.feed.alert:2:17:3",
                "sentinel.feed.alert:2:17:4", "sentinel.feed.alert:2:17:5");
        assertThat(recoveries).hasValue(1);
        verifyNoInteractions(consumer);
    }

    @Test
    void markerOrRecoveryFailureDoesNotReportTheRecordRecovered() {
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("sentinel.feed.alert", 0, 3L, "key", new byte[] {1});
        Consumer<?, ?> consumer = mock(Consumer.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        RuntimeException failure = new RuntimeException("store unavailable");
        AtomicInteger recoveries = new AtomicInteger();
        RetrySchedule schedule = new RetrySchedule(new FeedProperties.Retry());
        var markerFailure = new RetryErrorHandlerFactory(schedule, marker -> {
            throw new IllegalStateException("marker publication failed");
        }, (item, error) -> recoveries.incrementAndGet()).create(clock(new ArrayList<>()));
        assertThat(markerFailure.handleOne(failure, record, consumer, container)).isFalse();
        assertThat(recoveries).hasValue(0);

        var recoveryFailure = new RetryErrorHandlerFactory(schedule, marker -> {}, (item, error) -> {
            recoveries.incrementAndGet();
            throw new IllegalStateException("terminal publication failed");
        }).create(clock(new ArrayList<>()));
        for (int attempt = 1; attempt <= 5; attempt++) {
            assertThat(recoveryFailure.handleOne(failure, record, consumer, container)).isFalse();
        }
        assertThat(recoveries).hasValue(1);
        verifyNoInteractions(consumer);
    }

    @Test
    void failedMarkerIsRepublishedBeforeTheLaterRetryMarker() {
        List<RetryMarker> markers = new ArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        var handler = new RetryErrorHandlerFactory(new RetrySchedule(new FeedProperties.Retry()), marker -> {
            if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("marker publication failed");
            }
            markers.add(marker);
        }, (item, error) -> {}).create(clock(new ArrayList<>()));
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>("sentinel.feed.alert", 0, 3L, "key", new byte[] {1});
        Consumer<?, ?> consumer = mock(Consumer.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);

        assertThat(handler.handleOne(new RuntimeException("store unavailable"), record, consumer, container)).isFalse();
        assertThat(handler.handleOne(new RuntimeException("store unavailable"), record, consumer, container)).isFalse();
        assertThat(markers).extracting(RetryMarker::nextAttempt).containsExactly(2, 3);
    }

    @Test
    void scheduleUsesConfiguredAttemptCountAndIndependentExecutions() {
        FeedProperties.Retry properties = new FeedProperties.Retry();
        properties.setMaxAttempts(1);
        RetrySchedule schedule = new RetrySchedule(properties);
        assertThat(schedule.start().nextBackOff()).isEqualTo(BackOffExecution.STOP);
        assertThatThrownBy(() -> new RetrySchedule(properties).delayBeforeAttempt(2))
                .isInstanceOf(IllegalArgumentException.class);

        properties.setMaxAttempts(3);
        properties.setBackoffSeconds(List.of(7, 9));
        schedule = new RetrySchedule(properties);
        var first = schedule.start();
        assertThat(first.nextBackOff()).isEqualTo(7000);
        assertThat(first.nextBackOff()).isEqualTo(9000);
        assertThat(first.nextBackOff()).isEqualTo(BackOffExecution.STOP);
        assertThat(schedule.start().nextBackOff()).isEqualTo(7000);

        properties.setBackoffSeconds(List.of(7));
        assertThatThrownBy(() -> new RetrySchedule(properties)).isInstanceOf(IllegalArgumentException.class);
    }

    private static BackOffHandler clock(List<Long> delays) {
        return new BackOffHandler() {
            @Override
            public void onNextBackOff(MessageListenerContainer container, Exception exception, long nextBackOff) {
                delays.add(nextBackOff);
            }
        };
    }
}
