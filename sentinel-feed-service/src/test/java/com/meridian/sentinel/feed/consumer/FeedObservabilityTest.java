package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.observability.FeedProcessingHealth;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

class FeedObservabilityTest {
    private static final String TOPIC = "sentinel.feed.alert";

    @Test
    void countsCommittedRecordsAndEnvelopeRejectionsButNotDuplicateEffects() throws Exception {
        var registry = new SimpleMeterRegistry();
        var coordinator = coordinator(new FeedStoreStandIn(true), registry);
        var mapper = new ObjectMapper();
        String fixture = Files.readAllLines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                StandardCharsets.UTF_8).get(0);
        ObjectNode envelope = (ObjectNode) mapper.readTree(fixture);
        ((ObjectNode) envelope.path("header")).put("recordCount", 1);
        ArrayNode records = (ArrayNode) envelope.path("records");
        var first = records.get(0).deepCopy();
        records.removeAll();
        records.add(first);
        byte[] accepted = mapper.writeValueAsBytes(envelope);
        coordinator.process(delivery(accepted, 1));
        coordinator.process(delivery(accepted, 1));

        ((ObjectNode) envelope.path("header")).put("messageId", "observability-rejected");
        ((ObjectNode) records.get(0).path("common")).remove("status");
        coordinator.process(delivery(mapper.writeValueAsBytes(envelope), 2));
        coordinator.process(delivery("{invalid".getBytes(StandardCharsets.UTF_8), 3));

        assertThat(count(registry, "received")).isEqualTo(4);
        assertThat(count(registry, "accepted")).isEqualTo(1);
        assertThat(count(registry, "rejected")).isEqualTo(2);
        assertThat(registry.find("sentinel.feed.accepted").tag("topic", "sentinel.feed.sign").counter()).isNull();
    }

    @Test
    void failedTransactionDoesNotCountCommittedOutcomes() throws Exception {
        var registry = new SimpleMeterRegistry();
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        when(store.processDelivery(any(), anyInt(), any())).thenThrow(new IllegalStateException("store unavailable"));
        byte[] raw = Files.readAllLines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                StandardCharsets.UTF_8).get(0).getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> coordinator(store, registry).process(delivery(raw, 4)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(count(registry, "received")).isEqualTo(1);
        assertThat(registry.find("sentinel.feed.accepted").counter()).isNull();
        assertThat(registry.find("sentinel.feed.rejected").counter()).isNull();
    }

    @Test
    void listenerTracksFailureUntilSuccessfulAcknowledgment() {
        var coordinator = mock(FeedEnvelopeCoordinator.class);
        var health = mock(FeedProcessingHealth.class);
        var acknowledgment = mock(Acknowledgment.class);
        var listener = new FeedTopicListener(coordinator, health);
        var record = new ConsumerRecord<>(TOPIC, 0, 7L, "key", new byte[] {1});
        doThrow(new IllegalStateException("store unavailable")).doNothing().when(coordinator).process(any());

        assertThatThrownBy(() -> listener.onAlert(record, acknowledgment)).isInstanceOf(IllegalStateException.class);
        verify(health).blocked(TOPIC, 0);
        verify(acknowledgment, never()).acknowledge();
        listener.onAlert(record, acknowledgment);
        verify(acknowledgment).acknowledge();
        verify(health).recovered(TOPIC, 0);
    }

    private static FeedEnvelopeCoordinator coordinator(StoreTransactionPort store, SimpleMeterRegistry registry) {
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        return new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class), store,
                new FeedRecordValidator(contract), new FeedProperties(), new FeedMetrics(registry));
    }

    private static FeedDelivery delivery(byte[] raw, long offset) {
        return new FeedDelivery("key", raw, new RecordHeaders(), TOPIC, 0, offset,
                Instant.parse("2026-11-02T12:00:00Z").toEpochMilli());
    }

    private static double count(SimpleMeterRegistry registry, String event) {
        return registry.get("sentinel.feed." + event).tag("topic", TOPIC).counter().count();
    }
}
