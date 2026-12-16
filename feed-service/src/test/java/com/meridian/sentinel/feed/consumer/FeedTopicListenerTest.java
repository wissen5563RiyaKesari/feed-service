package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.store.EnvelopeFailure;
import com.meridian.sentinel.feed.store.MessageIdentity;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

class FeedTopicListenerTest {
    @Test
    void archivesEmptyRejectedEnvelopeAndPersistsBeforeHandlingAndAcknowledgment() {
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        byte[] raw = new byte[0];
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenReturn("archive/empty.json");
        when(store.processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(false))).thenReturn(new ProcessingResult(
                ProcessingResult.ProcessingStatus.APPLIED, "REJECT_ENVELOPE", "ENV_NOT_JSON", null, null));

        listener(handler, store).onAlert(alertRecord(17L, raw), acknowledgment);

        var failure = org.mockito.ArgumentCaptor.forClass(EnvelopeFailure.class);
        var order = org.mockito.Mockito.inOrder(store, handler, acknowledgment);
        order.verify(store).archiveEnvelope(org.mockito.ArgumentMatchers.eq("sentinel.feed.alert"),
                org.mockito.ArgumentMatchers.eq(java.time.LocalDate.of(2026, 11, 2)),
                org.mockito.ArgumentMatchers.eq(identity), org.mockito.AdditionalMatchers.aryEq(raw));
        order.verify(store).processEnvelopeFailureWithOutbox(failure.capture(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(false));
        order.verify(store).dispatchPending(identity);
        order.verify(handler).processEnvelopeFailure(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(new ProcessingResult(
                        ProcessingResult.ProcessingStatus.APPLIED, "REJECT_ENVELOPE", "ENV_NOT_JSON", null, null)));
        order.verify(acknowledgment).acknowledge();
        assertThat(failure.getValue()).isEqualTo(new EnvelopeFailure(identity, "UNPARSEABLE", "ENV_NOT_JSON",
                "archive/empty.json", null, null, "sentinel.feed.alert", 0, 17L));
    }

    @Test
    void usesRawIdentityForParseableUnsupportedEnvelope() throws Exception {
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenReturn("archive/raw.json");
        when(store.processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(false))).thenReturn(new ProcessingResult(
                ProcessingResult.ProcessingStatus.APPLIED, "REJECT_ENVELOPE", "CONTRACT_UNSUPPORTED", null, null));
        String first = Files.readAllLines(
                Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8).get(0);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var envelope = mapper.readTree(first);
        ((com.fasterxml.jackson.databind.node.ObjectNode) envelope.path("header")).put("contractVersion", "999");
        byte[] raw = mapper.writeValueAsBytes(envelope);

        listener(mock(FeedEnvelopeHandler.class), store).onAlert(alertRecord(18L, raw), mock(Acknowledgment.class));

        var failure = org.mockito.ArgumentCaptor.forClass(EnvelopeFailure.class);
        verify(store).processEnvelopeFailureWithOutbox(failure.capture(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(false));
        assertThat(failure.getValue().identity()).isEqualTo(MessageIdentity.unparseable(raw));
        assertThat(failure.getValue().messageId()).isEqualTo("UNPARSEABLE");
        assertThat(failure.getValue().reasonCode()).isEqualTo("CONTRACT_UNSUPPORTED");
    }

    @Test
    void archiveAndPersistenceFailuresDoNotAcknowledgeRejectedEnvelopes() {
        for (boolean archiveFails : new boolean[] {true, false}) {
            StoreTransactionPort store = mock(StoreTransactionPort.class);
            FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
            Acknowledgment acknowledgment = mock(Acknowledgment.class);
            if (archiveFails) {
                when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any()))
                        .thenThrow(new IllegalStateException("archive failed"));
            } else {
                when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenReturn("archive/raw.json");
                when(store.processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(false)))
                        .thenThrow(new IllegalStateException("store failed"));
            }

            assertThatThrownBy(() -> listener(handler, store).onAlert(
                    alertRecord(17L, "{bad".getBytes(StandardCharsets.UTF_8)), acknowledgment))
                    .isInstanceOf(IllegalStateException.class);
            verify(handler, never()).processEnvelopeFailure(
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
            verify(acknowledgment, never()).acknowledge();
            if (archiveFails) {
                verify(store, never()).processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyBoolean());
            }
        }
    }

    @Test
    void rejectsMissingTimestampOrNullPayloadWithoutAcknowledging() {
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        FeedTopicListener listener = listener(mock(FeedEnvelopeHandler.class), store);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        var missingTimestamp = new ConsumerRecord<>("sentinel.feed.alert", 0, 17L, "alert-key",
                "{bad".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> listener.onAlert(missingTimestamp, acknowledgment))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("timestamp");
        assertThatThrownBy(() -> listener.onAlert(alertRecord(18L, null), acknowledgment))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("payload");
        org.mockito.Mockito.verifyNoInteractions(store);
        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    void completedEnvelopeSkipsHandlerAndAcknowledges() {
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenReturn("archive/raw.json");
        when(store.processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(false))).thenReturn(new ProcessingResult(
                ProcessingResult.ProcessingStatus.DUPLICATE_DELIVERY, "DUPLICATE_DELIVERY_IGNORED", null, null, null));

        listener(handler, store).onAlert(alertRecord(17L, "{bad".getBytes(StandardCharsets.UTF_8)), acknowledgment);

        verify(handler, never()).processEnvelopeFailure(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void failedPendingDispatchOnDuplicateLeavesOffsetUnacknowledgedUntilRetried() {
        StoreTransactionPort store = mock(StoreTransactionPort.class);
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        byte[] raw = "{bad".getBytes(StandardCharsets.UTF_8);
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        when(store.archiveEnvelope(org.mockito.ArgumentMatchers.anyString(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any())).thenReturn("archive/raw.json");
        when(store.processEnvelopeFailureWithOutbox(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.eq(false)))
                .thenReturn(new ProcessingResult(ProcessingResult.ProcessingStatus.DUPLICATE_DELIVERY,
                        "DUPLICATE_DELIVERY_IGNORED", null, null, null));
        org.mockito.Mockito.doThrow(new IllegalStateException("DLQ unavailable")).doNothing()
                .when(store).dispatchPending(identity);
        FeedTopicListener listener = listener(handler, store);
        ConsumerRecord<String, byte[]> delivery = alertRecord(17, raw);

        assertThatThrownBy(() -> listener.onAlert(delivery, acknowledgment))
                .isInstanceOf(IllegalStateException.class).hasMessage("DLQ unavailable");
        verify(acknowledgment, never()).acknowledge();

        listener.onAlert(delivery, acknowledgment);
        verify(store, org.mockito.Mockito.times(2)).dispatchPending(identity);
        verify(acknowledgment).acknowledge();
        verify(handler, never()).processEnvelopeFailure(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void acknowledgesOnlyAfterProgressOutcomesAndCasesCommit() throws Exception {
        TransactionalStore store = new TransactionalStore();
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        FeedTopicListener listener = listener(handler, store);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        org.mockito.Mockito.doAnswer(invocation -> {
            assertThat(store.committed).hasSize(10);
            assertThat(store.committed).anySatisfy(effect -> {
                assertThat(effect.index()).isZero();
                assertThat(effect.outcome()).isEqualTo("REJECT_VALIDATION");
                assertThat(effect.hasCase()).isTrue();
            });
            return null;
        }).when(acknowledgment).acknowledge();

        listener.onAlert(alertWithRejectedFirstRecord(), acknowledgment);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void transactionFailureRollsBackAndRedeliveryRetriesBeforeAcknowledgment() throws Exception {
        TransactionalStore store = new TransactionalStore();
        store.failOnSecondRecord = true;
        FeedTopicListener listener = listener(mock(FeedEnvelopeHandler.class), store);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ConsumerRecord<String, byte[]> delivery = alertWithRejectedFirstRecord();

        assertThatThrownBy(() -> listener.onAlert(delivery, acknowledgment))
                .isInstanceOf(IllegalStateException.class).hasMessage("transaction failed");
        assertThat(store.committed).isEmpty();
        verify(acknowledgment, never()).acknowledge();

        listener.onAlert(delivery, acknowledgment);

        assertThat(store.attemptedIndexes).startsWith(0, 1, 0, 1);
        assertThat(store.committed).hasSize(10);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void acknowledgesMalformedEnvelopeAfterFailureHandlerReturnsAndProcessesLaterValidAlert() throws Exception {
        RecordingHandler handler = new RecordingHandler();
        FeedTopicListener listener = new FeedTopicListener(
                coordinator(handler), mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ConsumerRecord<String, byte[]> malformed = alertRecord(17L, "{not-json".getBytes(StandardCharsets.UTF_8));

        listener.onAlert(malformed, acknowledgment);

        assertThat(handler.rejections).hasSize(1);
        assertThat(handler.rejections.get(0).reasonCode()).isEqualTo("ENV_NOT_JSON");
        assertThat(handler.records).isZero();
        verify(acknowledgment).acknowledge();

        byte[] validAlert = Files.readAllLines(
                        Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8)
                .get(0)
                .getBytes(StandardCharsets.UTF_8);
        listener.onAlert(new ConsumerRecord<>("sentinel.feed.alert", 0, 18L, "alert-key", validAlert),
                acknowledgment);

        assertThat(handler.records).isGreaterThan(0);
        verify(acknowledgment, org.mockito.Mockito.times(2)).acknowledge();
    }

    @Test
    void doesNotAcknowledgeWhenEnvelopeFailureHandlerThrows() {
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        org.mockito.Mockito.doThrow(new IllegalStateException("store unavailable"))
                .when(handler).processEnvelopeFailure(
                        org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        FeedTopicListener listener = new FeedTopicListener(
                coordinator(handler), mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ConsumerRecord<String, byte[]> malformed = alertRecord(17L, "{not-json".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> listener.onAlert(malformed, acknowledgment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("store unavailable");
        verify(handler).processEnvelopeFailure(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verify(handler, never()).processRecord(
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.anyInt(),
                org.mockito.ArgumentMatchers.anyInt(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any());
        verify(acknowledgment, never()).acknowledge();
    }

    private static ContractLibraryAdapter contractAdapter() {
        ContractOptions options = ContractOptions.builder().build();
        return new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
    }

    private static FeedEnvelopeCoordinator coordinator(FeedEnvelopeHandler handler) {
        ContractLibraryAdapter adapter = contractAdapter();
        return new FeedEnvelopeCoordinator(adapter, handler, new FeedStoreStandIn(false),
                new FeedRecordValidator(adapter), new FeedProperties(),
                mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
    }

    private static FeedTopicListener listener(FeedEnvelopeHandler handler, StoreTransactionPort store) {
        ContractLibraryAdapter adapter = contractAdapter();
        return new FeedTopicListener(new FeedEnvelopeCoordinator(adapter, handler, store,
                new FeedRecordValidator(adapter), new FeedProperties(),
                mock(com.meridian.sentinel.feed.observability.FeedMetrics.class)),
                mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
    }

    private static ConsumerRecord<String, byte[]> alertWithRejectedFirstRecord() throws Exception {
        String first = Files.readAllLines(
                Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8).get(0);
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var envelope = mapper.readTree(first);
        ((com.fasterxml.jackson.databind.node.ObjectNode) envelope.path("records").get(0).path("mandatory"))
                .put("escalatedTo", "HR");
        return new ConsumerRecord<>("sentinel.feed.alert", 0, 17L, "alert-key",
                mapper.writeValueAsBytes(envelope));
    }

    private static ConsumerRecord<String, byte[]> alertRecord(long offset, byte[] raw) {
        return new ConsumerRecord<>("sentinel.feed.alert", 0, offset,
                java.time.Instant.parse("2026-11-02T12:00:00Z").toEpochMilli(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, 0, raw == null ? -1 : raw.length, "alert-key", raw,
                new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());
    }

    private static final class TransactionalStore implements StoreTransactionPort {
        private final List<Effect> committed = new ArrayList<>();
        private final List<Integer> attemptedIndexes = new ArrayList<>();
        private boolean failOnSecondRecord;

        @Override
        public DeliveryResult processDelivery(MessageIdentity identity, int recordCount, DeliveryWork work) {
            List<Effect> staged = new ArrayList<>();
            List<ProcessingResult> results = work.process(new RecordOperations() {
                @Override
                public ProcessingResult processRecord(MessageIdentity currentIdentity, int count,
                        com.meridian.sentinel.feed.store.RecordInput input,
                        com.meridian.sentinel.feed.store.Rejection rejection) {
                    attemptedIndexes.add(input.recordIndex());
                    String outcome = rejection == null ? "ACCEPTED_CREATE" : rejection.outcome();
                    staged.add(new Effect(input.recordIndex(), outcome, rejection != null));
                    if (failOnSecondRecord && input.recordIndex() == 1) {
                        failOnSecondRecord = false;
                        throw new IllegalStateException("transaction failed");
                    }
                    return new ProcessingResult(ProcessingResult.ProcessingStatus.APPLIED, outcome,
                            rejection == null ? null : rejection.reasonCode(), null, rejection == null ? null : "case-1");
                }

                @Override
                public void stageDlq(com.meridian.sentinel.feed.retry.DlqMessage message) {
                }
            });
            committed.addAll(staged);
            return new DeliveryResult(false, results);
        }

        @Override
        public ProcessingResult processEnvelopeFailure(EnvelopeFailure failure) {
            throw new UnsupportedOperationException("Not used for record transaction tests.");
        }

        @Override
        public ProcessingResult processEnvelopeFailureWithOutbox(EnvelopeFailure failure, FeedDelivery delivery,
                boolean transientFailure) {
            throw new UnsupportedOperationException("Not used for record transaction tests.");
        }

        @Override
        public void dispatchPending(MessageIdentity identity) {
        }

        @Override
        public String archiveEnvelope(String topic, java.time.LocalDate archiveDate,
                MessageIdentity identity, byte[] rawBytes) {
            throw new UnsupportedOperationException("Not used for record transaction tests.");
        }
    }

    private record Effect(int index, String outcome, boolean hasCase) {
    }

    private static final class RecordingHandler implements FeedEnvelopeHandler {
        private int records;
        private final java.util.List<ParseOutcome.Rejected> rejections = new java.util.ArrayList<>();

        @Override
        public void processRecord(
                FeedDelivery delivery,
                com.fasterxml.jackson.databind.JsonNode header,
                com.fasterxml.jackson.databind.JsonNode record,
                int recordIndex,
                int recordCount,
                FeedRecordValidator.Result validation,
                ProcessingResult processingResult,
                DlqSidecarRequest sidecarRequest) {
            records++;
        }

        @Override
        public void processEnvelopeFailure(FeedDelivery delivery, ParseOutcome.Rejected rejection,
                ProcessingResult processingResult) {
            rejections.add(rejection);
        }
    }
}
