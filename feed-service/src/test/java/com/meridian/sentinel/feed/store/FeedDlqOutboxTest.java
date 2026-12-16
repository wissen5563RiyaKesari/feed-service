package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.List;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.feed.retry.DlqKafkaPublisher;
import com.meridian.sentinel.feed.retry.DlqMessage;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.store.transaction.DlqOutboxDispatcher;
import com.meridian.sentinel.store.transaction.DlqOutboxRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class FeedDlqOutboxTest {
    private final DlqOutboxRepository repository = mock(DlqOutboxRepository.class);
    private final DlqOutboxDispatcher dispatcher = mock(DlqOutboxDispatcher.class);
    private final DlqKafkaPublisher publisher = mock(DlqKafkaPublisher.class);
    private final ObjectMapper mapper = new ObjectMapper();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final FeedDlqOutbox outbox = new FeedDlqOutbox(repository, dispatcher, publisher, mapper,
            new FeedMetrics(registry));
    private final MessageIdentity identity = MessageIdentity.deliveryId("message-1");

    @Test
    void stagesAndPublishesTheExactMessage() throws Exception {
        DlqMessage original = message("message-1");
        outbox.stage(identity, original);
        ArgumentCaptor<DlqOutboxRepository.Entry> captured =
                ArgumentCaptor.forClass(DlqOutboxRepository.Entry.class);
        verify(repository).append(captured.capture());
        var entry = captured.getValue();
        assertThat(entry.key()).isEqualTo(original.key());
        assertThat(entry.caseId()).isEqualTo("case-1");
        assertThat(mapper.readValue(entry.payload(), DlqMessage.class).rawBytes()).containsExactly(0, 1, -1);
        doAnswer(invocation -> {
            Consumer<DlqOutboxRepository.Entry> callback = invocation.getArgument(1);
            callback.accept(entry);
            return null;
        }).when(dispatcher).dispatch(any(), any());

        outbox.dispatch(identity);

        ArgumentCaptor<DlqMessage> published = ArgumentCaptor.forClass(DlqMessage.class);
        verify(publisher).publish(published.capture());
        assertThat(published.getValue().key()).isEqualTo(original.key());
        assertThat(published.getValue().rawBytes()).containsExactly(0, 1, -1);
        assertThat(published.getValue().originalHeaders().get(0).value()).containsExactly(7);
        assertThat(registry.get("sentinel.feed.parked").tag("topic", "sentinel.feed.alert").counter().count())
                .isEqualTo(1);
    }

    @Test
    void rejectsMismatchedIdentityOrCorruptStoredMetadata() throws Exception {
        assertThatThrownBy(() -> outbox.stage(identity, message("different")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("identity");
        verify(repository, never()).append(any());
        DlqMessage message = message("message-1");
        var entry = new DlqOutboxRepository.Entry("wrong-key",
                com.meridian.sentinel.store.workflow.MessageIdentity.deliveryId(identity.value()),
                message.recordIndex(), message.caseId(), mapper.writeValueAsString(message));
        doAnswer(invocation -> {
            Consumer<DlqOutboxRepository.Entry> callback = invocation.getArgument(1);
            callback.accept(entry);
            return null;
        }).when(dispatcher).dispatch(any(), any());

        assertThatThrownBy(() -> outbox.dispatch(identity))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata");
        verify(publisher, never()).publish(any());
    }

    @Test
    void rejectsUnparseableIdentityWhenRawBytesDiffer() {
        MessageIdentity rawIdentity = MessageIdentity.unparseable(new byte[] {3});
        DlqMessage message = new DlqMessage("sentinel.feed.alert", 0, 7, -1, "UNPARSEABLE",
                "TRANSIENT_RETRIES_EXHAUSTED", "TRANSIENT", "REJECT_TRANSIENT", "case-1", null,
                new byte[] {4}, List.of());
        assertThatThrownBy(() -> outbox.stage(rawIdentity, message))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original bytes");
        verify(repository, never()).append(any());
    }

    @Test
    void refusesToPublishLegacyValidationEnvelopeSidecar() throws Exception {
        byte[] raw = new byte[] {3};
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        DlqMessage message = new DlqMessage("sentinel.feed.alert", 0, 7, -1, "UNPARSEABLE",
                "ENV_INVALID", "VALIDATION", "REJECT_ENVELOPE", "case-1", null, raw, List.of());
        var storedIdentity = com.meridian.sentinel.store.workflow.MessageIdentity.unparseable(raw);
        var entry = new DlqOutboxRepository.Entry(message.key(), storedIdentity, -1,
                message.caseId(), mapper.writeValueAsString(message));
        doAnswer(invocation -> {
            Consumer<DlqOutboxRepository.Entry> callback = invocation.getArgument(1);
            callback.accept(entry);
            return null;
        }).when(dispatcher).dispatch(any(), any());

        assertThatThrownBy(() -> outbox.dispatch(identity))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("manual reconciliation");
        verify(publisher, never()).publish(any());
    }

    @Test
    void stagesUnparseableEnvelopeAndPropagatesPublicationFailure() throws Exception {
        byte[] raw = new byte[] {3};
        MessageIdentity rawIdentity = MessageIdentity.unparseable(raw);
        DlqMessage message = new DlqMessage("sentinel.feed.alert", 0, 7, -1, "UNPARSEABLE",
                "TRANSIENT_RETRIES_EXHAUSTED", "TRANSIENT", "REJECT_TRANSIENT", "case-1", null,
                raw, List.of());
        outbox.stage(rawIdentity, message);
        ArgumentCaptor<DlqOutboxRepository.Entry> captured =
                ArgumentCaptor.forClass(DlqOutboxRepository.Entry.class);
        verify(repository).append(captured.capture());
        var entry = captured.getValue();
        assertThat(entry.itemIndex()).isEqualTo(-1);
        assertThat(entry.identity().value()).isEqualTo(rawIdentity.value());
        doAnswer(invocation -> {
            Consumer<DlqOutboxRepository.Entry> callback = invocation.getArgument(1);
            callback.accept(entry);
            return null;
        }).when(dispatcher).dispatch(any(), any());
        doThrow(new IllegalStateException("broker unavailable")).when(publisher).publish(any());

        assertThatThrownBy(() -> outbox.dispatch(rawIdentity))
                .isInstanceOf(IllegalStateException.class).hasMessage("broker unavailable");
        assertThat(registry.find("sentinel.feed.parked").counter()).isNull();
    }

    private static DlqMessage message(String messageId) {
        return new DlqMessage("sentinel.feed.alert", 0, 7, 0, messageId, "TRANSIENT_RETRIES_EXHAUSTED",
                "TRANSIENT", "REJECT_TRANSIENT", "case-1", "key",
                new byte[] {0, 1, -1}, List.of(new DlqMessage.OriginalHeader("example", new byte[] {7})));
    }
}
