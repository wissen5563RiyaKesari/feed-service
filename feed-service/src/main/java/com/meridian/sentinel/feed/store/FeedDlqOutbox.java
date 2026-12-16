package com.meridian.sentinel.feed.store;

import java.util.Objects;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.feed.retry.DlqKafkaPublisher;
import com.meridian.sentinel.feed.retry.DlqMessage;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.store.transaction.DlqOutboxDispatcher;
import com.meridian.sentinel.store.transaction.DlqOutboxRepository;

public final class FeedDlqOutbox {
    private final DlqOutboxRepository repository;
    private final DlqOutboxDispatcher dispatcher;
    private final DlqKafkaPublisher publisher;
    private final ObjectMapper mapper;
    private final FeedMetrics metrics;

    public FeedDlqOutbox(DlqOutboxRepository repository, DlqOutboxDispatcher dispatcher,
            DlqKafkaPublisher publisher, ObjectMapper mapper, FeedMetrics metrics) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public void stage(MessageIdentity identity, DlqMessage message) {
        validateIdentity(identity, message);
        final String payload;
        try {
            payload = mapper.writeValueAsString(message);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not serialize the DLQ outbox message.", exception);
        }
        repository.append(new DlqOutboxRepository.Entry(message.key(), toStore(identity),
                message.recordIndex(), message.caseId(), payload));
    }

    public void dispatch(MessageIdentity identity) {
        Objects.requireNonNull(identity, "identity");
        dispatcher.dispatch(toStore(identity), entry -> {
            final DlqMessage message;
            try {
                message = mapper.readValue(entry.payload(), DlqMessage.class);
            } catch (JsonProcessingException exception) {
                throw new IllegalStateException("Could not deserialize the DLQ outbox message.", exception);
            }
            validateIdentity(identity, message);
            if (!entry.identity().equals(toStore(identity)) || !entry.key().equals(message.key())
                    || entry.itemIndex() != message.recordIndex() || !entry.caseId().equals(message.caseId())) {
                throw new IllegalStateException("DLQ outbox metadata does not match the stored message.");
            }
            if (message.recordIndex() == -1 && "VALIDATION".equals(message.failureClass())) {
                throw new IllegalStateException(
                        "A legacy validation-envelope DLQ entry requires manual reconciliation; publication is disabled.");
            }
            publisher.publish(message);
            metrics.parked(message.sourceTopic());
        });
    }

    private static void validateIdentity(MessageIdentity identity, DlqMessage message) {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(message, "message");
        if (identity.type() == MessageIdentity.Type.DELIVERY_ID) {
            if (!identity.value().equals(message.messageId())) {
                throw new IllegalArgumentException("DLQ message ID must match the delivery identity.");
            }
        } else if (message.recordIndex() != -1 || !"UNPARSEABLE".equals(message.messageId())
                || !identity.equals(MessageIdentity.unparseable(message.rawBytes()))) {
            throw new IllegalArgumentException("DLQ envelope identity and index must match its original bytes.");
        }
    }

    private static com.meridian.sentinel.store.workflow.MessageIdentity toStore(MessageIdentity identity) {
        return new com.meridian.sentinel.store.workflow.MessageIdentity(
                com.meridian.sentinel.store.workflow.MessageIdentity.Type.valueOf(identity.type().name()),
                identity.value());
    }
}
