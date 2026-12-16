package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;

class StoreTransactionAdapterTest {
    @Test
    void archiveRejectsMismatchedIdentityAndPropagatesIoFailure() throws Exception {
        RecordTransactionService service = mock(RecordTransactionService.class);
        ArchiveWriter writer = mock(ArchiveWriter.class);
        StoreTransactionAdapter adapter = new StoreTransactionAdapter(service, writer, mock(FeedDlqOutbox.class));
        byte[] raw = new byte[] {1};
        LocalDate date = LocalDate.of(2026, 11, 2);
        assertThatThrownBy(() -> adapter.archiveEnvelope("sentinel.feed.alert", date,
                MessageIdentity.unparseable(new byte[] {2}), raw))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        verifyNoInteractions(writer, service);
        when(writer.archive(any(), any(), any(), eq(0), any())).thenThrow(new IOException("disk unavailable"));

        assertThatThrownBy(() -> adapter.archiveEnvelope("sentinel.feed.alert", date,
                MessageIdentity.unparseable(raw), raw))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("archive")
                .hasCauseInstanceOf(IOException.class);
    }

    @ParameterizedTest
    @EnumSource(MessageIdentity.Type.class)
    void mapsWholeEnvelopeFailureToItsOwnStoreTransaction(MessageIdentity.Type type) {
        RecordTransactionService service = mock(RecordTransactionService.class);
        when(service.processEnvelopeFailure(any())).thenReturn(new RecordTransactionService.ProcessingResult(
                RecordTransactionService.ProcessingStatus.APPLIED, "REJECT_ENVELOPE", "ENV_INVALID", null, null));
        MessageIdentity identity = new MessageIdentity(type,
                type == MessageIdentity.Type.RAW_SHA256 ? "a".repeat(64) : "message-1");
        String messageId = type == MessageIdentity.Type.RAW_SHA256 ? "UNPARSEABLE" : identity.value();
        EnvelopeFailure failure = new EnvelopeFailure(identity, messageId, "ENV_INVALID", "archive/raw.json",
                "WATCHTOWER", "COMMS_ALERT", "sentinel.feed.alert", 2, 17L);

        ProcessingResult result = adapter(service).processEnvelopeFailure(failure);

        ArgumentCaptor<RecordTransactionService.EnvelopeFailure> captured =
                ArgumentCaptor.forClass(RecordTransactionService.EnvelopeFailure.class);
        verify(service).processEnvelopeFailure(captured.capture());
        var stored = captured.getValue();
        assertThat(stored.identity().type().name()).isEqualTo(type.name());
        assertThat(stored.identity().value()).isEqualTo(identity.value());
        assertThat(stored.messageId()).isEqualTo(messageId);
        assertThat(stored.reasonCode()).isEqualTo(failure.reasonCode());
        assertThat(stored.rawFilePath()).isEqualTo(failure.rawFilePath());
        assertThat(stored.sourceSystem()).isEqualTo(failure.sourceSystem());
        assertThat(stored.workflowCode()).isEqualTo(failure.workflowCode());
        assertThat(stored.topic()).isEqualTo(failure.topic());
        assertThat(stored.partition()).isEqualTo(failure.partition());
        assertThat(stored.offset()).isEqualTo(failure.offset());
        assertThat(result).isEqualTo(new ProcessingResult(ProcessingResult.ProcessingStatus.APPLIED,
                "REJECT_ENVELOPE", "ENV_INVALID", null, null));
    }

    @Test
    void propagatesEnvelopePersistenceFailure() {
        RecordTransactionService service = mock(RecordTransactionService.class);
        when(service.processEnvelopeFailure(any())).thenThrow(new IllegalStateException("store unavailable"));
        EnvelopeFailure failure = new EnvelopeFailure(MessageIdentity.deliveryId("message-1"), "message-1",
                "ENV_INVALID", "archive/raw.json", null, null, "sentinel.feed.alert", 0, 1L);
        assertThatThrownBy(() -> adapter(service).processEnvelopeFailure(failure))
                .isInstanceOf(IllegalStateException.class).hasMessage("store unavailable");
    }

    @Test
    void envelopeOutboxFailsBeforePersistenceWhenTransactionProxyIsMissing() {
        RecordTransactionService service = mock(RecordTransactionService.class);
        FeedDlqOutbox outbox = mock(FeedDlqOutbox.class);
        var adapter = new StoreTransactionAdapter(service, mock(ArchiveWriter.class), outbox);
        var delivery = new com.meridian.sentinel.feed.consumer.FeedDelivery("key", new byte[] {1},
                new org.apache.kafka.common.header.internals.RecordHeaders(), "sentinel.feed.alert", 0, 1, 0);
        var failure = new EnvelopeFailure(MessageIdentity.unparseable(new byte[] {1}), "UNPARSEABLE",
                "ENV_INVALID", "archive/raw.json", null, null, "sentinel.feed.alert", 0, 1L);

        assertThatThrownBy(() -> adapter.processEnvelopeFailureWithOutbox(failure, delivery, false))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("active transaction");
        verifyNoInteractions(service, outbox);
    }

    @Test
    void mapsValidationDecisionAndStoreResultWithinCallback() {
        RecordTransactionService service = mock(RecordTransactionService.class);
        when(service.processDeliveryBatch(any(), eq(1), any())).thenAnswer(invocation -> {
            RecordTransactionService.DeliveryWork work = invocation.getArgument(2);
            List<RecordTransactionService.ProcessingResult> results = work.process((input, rejection) -> {
                assertThat(input.header().path("messageId").asText()).isEqualTo("message-1");
                assertThat(input.rawBytes()).containsExactly((byte) 1, (byte) 2);
                assertThat(rejection.reasonCode()).isEqualTo("RULE_ALERT_01");
                assertThat(rejection.failureClass().name()).isEqualTo("VALIDATION");
                return new RecordTransactionService.ProcessingResult(
                        RecordTransactionService.ProcessingStatus.APPLIED, "REJECT_VALIDATION",
                        rejection.reasonCode(), 12L, "case-1");
            });
            return new RecordTransactionService.DeliveryResult(false, results);
        });
        StoreTransactionAdapter adapter = adapter(service);
        MessageIdentity identity = MessageIdentity.deliveryId("message-1");
        var header = JsonNodeFactory.instance.objectNode().put("messageId", "message-1");
        RecordInput input = new RecordInput(header, JsonNodeFactory.instance.objectNode(), 0, 0,
                false, false, "RULE_ALERT_01", OffsetDateTime.now(), "sentinel.feed.alert",
                0, 4L, "archive", new byte[] {1, 2});
        Rejection rejection = new Rejection(Rejection.FailureClass.VALIDATION, "RULE_ALERT_01", "REJECT_VALIDATION");

        var delivery = adapter.processDelivery(identity, 1,
                operations -> List.of(operations.processRecord(identity, 1, input, rejection)));

        assertThat(delivery.duplicate()).isFalse();
        assertThat(delivery.results()).containsExactly(new ProcessingResult(
                ProcessingResult.ProcessingStatus.APPLIED, "REJECT_VALIDATION", "RULE_ALERT_01", 12L, "case-1"));
    }

    @Test
    void duplicateDoesNotInvokeFeedWorkAndInvalidIdentityIsRejected() {
        RecordTransactionService service = mock(RecordTransactionService.class);
        when(service.processDeliveryBatch(any(), eq(1), any()))
                .thenReturn(new RecordTransactionService.DeliveryResult(true, List.of()));
        StoreTransactionAdapter adapter = adapter(service);
        AtomicBoolean called = new AtomicBoolean();

        var delivery = adapter.processDelivery(MessageIdentity.deliveryId("message-1"), 1, operations -> {
            called.set(true);
            return List.of();
        });

        assertThat(delivery.duplicate()).isTrue();
        assertThat(called).isFalse();
        assertThatThrownBy(() -> adapter.processDelivery(MessageIdentity.unparseable(new byte[] {1}), 1,
                operations -> List.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void mapsTheStoreScopedDirectoryDecision(boolean known) {
        RecordTransactionService service = mock(RecordTransactionService.class);
        when(service.processDeliveryBatch(any(), eq(1), any())).thenAnswer(invocation -> {
            RecordTransactionService.DeliveryWork work = invocation.getArgument(2);
            List<RecordTransactionService.ProcessingResult> results = work.process(
                    new RecordTransactionService.DeliveryRecordOperations() {
                        @Override
                        public RecordTransactionService.ProcessingResult processRecord(
                                com.meridian.sentinel.store.feed.FeedRecordInput input,
                                RecordTransactionService.Rejection rejection) {
                            throw new AssertionError("Stateful callback was not supplied.");
                        }

                        @Override
                        public RecordTransactionService.ProcessingResult processRecord(
                                com.meridian.sentinel.store.feed.FeedRecordInput input,
                                RecordTransactionService.Rejection rejection, WorkflowEngine.StatefulCheck check) {
                            assertThat(rejection).isNull();
                            Optional<String> decision = check.validate(Optional.empty(), uid -> {
                                assertThat(uid).isEqualTo("u12345");
                                return known;
                            });
                            assertThat(decision).isEqualTo(known ? Optional.empty() : Optional.of("UNKNOWN_UID:ownerUid"));
                            return new RecordTransactionService.ProcessingResult(
                                    RecordTransactionService.ProcessingStatus.APPLIED,
                                    known ? "ACCEPTED_CREATE" : "REFERENTIAL_WAIT",
                                    decision.orElse(null), 12L, known ? null : "case-1");
                        }
                    });
            return new RecordTransactionService.DeliveryResult(false, results);
        });
        var header = JsonNodeFactory.instance.objectNode().put("messageId", "message-1").put("modelCode", "M-SIGN");
        var record = JsonNodeFactory.instance.objectNode();
        record.putObject("common").put("eventKey", "event-1").put("action", "CREATE");
        record.putObject("mandatory").put("ownerUid", "u12345");
        RecordInput input = new RecordInput(header, record, 0, 0, false, true, null,
                OffsetDateTime.now(), "sentinel.feed.sign", 0, 4L, "archive", new byte[] {1});
        MessageIdentity identity = MessageIdentity.deliveryId("message-1");

        var result = adapter(service).processDelivery(identity, 1,
                operations -> List.of(operations.processRecord(identity, 1, input, null)));

        assertThat(result.results().get(0).outcome()).isEqualTo(known ? "ACCEPTED_CREATE" : "REFERENTIAL_WAIT");
    }

    private static StoreTransactionAdapter adapter(RecordTransactionService service) {
        return new StoreTransactionAdapter(service, mock(ArchiveWriter.class), mock(FeedDlqOutbox.class));
    }
}
