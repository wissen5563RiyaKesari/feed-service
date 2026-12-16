package com.meridian.sentinel.feed.store;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import com.meridian.sentinel.feed.consumer.FeedDelivery;
import com.meridian.sentinel.feed.retry.DlqMessage;
import com.meridian.sentinel.feed.validation.StatefulRecordValidator;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Component
@ConditionalOnProperty(name = "sentinel.feed.store.enabled", havingValue = "true")
public class StoreTransactionAdapter implements StoreTransactionPort {
    private final RecordTransactionService service;
    private final ArchiveWriter archiveWriter;
    private final FeedDlqOutbox outbox;
    private final StatefulRecordValidator statefulValidator = new StatefulRecordValidator();

    public StoreTransactionAdapter(RecordTransactionService service, ArchiveWriter archiveWriter, FeedDlqOutbox outbox) {
        this.service = Objects.requireNonNull(service, "service");
        this.archiveWriter = Objects.requireNonNull(archiveWriter, "archiveWriter");
        this.outbox = Objects.requireNonNull(outbox, "outbox");
    }

    @Override
    public DeliveryResult processDelivery(MessageIdentity identity, int recordCount, DeliveryWork work) {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(work, "work");
        if (identity.type() != MessageIdentity.Type.DELIVERY_ID) {
            throw new IllegalArgumentException("Parsed deliveries require a delivery-ID identity.");
        }
        var storeIdentity = com.meridian.sentinel.store.workflow.MessageIdentity.deliveryId(identity.value());
        var result = service.processDeliveryBatch(storeIdentity, recordCount, storeOperations -> {
            List<ProcessingResult> feedResults = work.process(new RecordOperations() {
                @Override
                public ProcessingResult processRecord(MessageIdentity currentIdentity, int currentCount,
                        RecordInput input, Rejection rejection) {
                    if (!identity.equals(currentIdentity) || currentCount != recordCount) {
                        throw new IllegalArgumentException("Record identity and count must match the delivery.");
                    }
                    if (rejection != null) {
                        return fromStore(storeOperations.processRecord(toStore(input), toStore(rejection)));
                    }
                    return fromStore(storeOperations.processRecord(toStore(input), null, (event, people) -> {
                        StatefulRecordValidator.Decision decision = statefulValidator.validate(
                                input.header().path("modelCode").textValue(), input.record(),
                                new StatefulRecordValidator.StateLookup() {
                                    @Override
                                    public Optional<StatefulRecordValidator.EventState> lockEvent(String eventKey) {
                                        if (!eventKey.equals(input.record().path("common").path("eventKey").textValue())) {
                                            throw new IllegalArgumentException("State lookup must use the current event key.");
                                        }
                                        return event.map(value -> new StatefulRecordValidator.EventState(
                                                value.lastModified(), value.closed()));
                                    }

                                    @Override
                                    public boolean isKnownPerson(String uid) {
                                        return people.test(uid);
                                    }
                                });
                        if (decision instanceof StatefulRecordValidator.Continue) {
                            return Optional.empty();
                        }
                        if (decision instanceof StatefulRecordValidator.Rejected rejected
                                && rejected.rejection().failureClass() == Rejection.FailureClass.REFERENTIAL) {
                            return Optional.of(rejected.rejection().reasonCode());
                        }
                        throw new IllegalStateException("Feed state decision disagrees with authoritative store checks.");
                    }));
                }

                @Override
                public void stageDlq(DlqMessage message) {
                    outbox.stage(identity, message);
                }
            });
            return feedResults.stream().map(StoreTransactionAdapter::toStore).toList();
        });
        return new DeliveryResult(result.duplicate(), result.results().stream()
                .map(StoreTransactionAdapter::fromStore).toList());
    }

    @Override
    public ProcessingResult processEnvelopeFailure(EnvelopeFailure failure) {
        return fromStore(service.processEnvelopeFailure(toStore(failure)));
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processEnvelopeFailureWithOutbox(EnvelopeFailure failure, FeedDelivery delivery,
            boolean transientFailure) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Envelope and outbox processing requires an active transaction.");
        }
        Objects.requireNonNull(delivery, "delivery");
        var stored = toStore(failure);
        ProcessingResult result = fromStore(transientFailure
                ? service.processTransientEnvelopeFailure(stored) : service.processEnvelopeFailure(stored));
        if (transientFailure && result.status() == ProcessingResult.ProcessingStatus.APPLIED) {
            outbox.stage(failure.identity(), DlqMessage.from(delivery, -1, failure.messageId(), failure.reasonCode(),
                    "TRANSIENT", result.outcome(), result.caseId()));
        }
        return result;
    }

    @Override
    public void dispatchPending(MessageIdentity identity) {
        outbox.dispatch(identity);
    }

    private static RecordTransactionService.EnvelopeFailure toStore(EnvelopeFailure failure) {
        Objects.requireNonNull(failure, "failure");
        MessageIdentity identity = Objects.requireNonNull(failure.identity(), "identity");
        var storeIdentity = new com.meridian.sentinel.store.workflow.MessageIdentity(
                com.meridian.sentinel.store.workflow.MessageIdentity.Type.valueOf(identity.type().name()),
                identity.value());
        return new RecordTransactionService.EnvelopeFailure(
                storeIdentity, failure.messageId(), failure.reasonCode(), failure.rawFilePath(),
                failure.sourceSystem(), failure.workflowCode(), failure.topic(), failure.partition(), failure.offset());
    }

    @Override
    public String archiveEnvelope(String topic, LocalDate archiveDate, MessageIdentity identity, byte[] rawBytes) {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(rawBytes, "rawBytes");
        if (!identity.equals(MessageIdentity.unparseable(rawBytes))) {
            throw new IllegalArgumentException("Envelope archive identity must match the raw bytes.");
        }
        try {
            return archiveWriter.archive(topic, archiveDate, identity.value(), 0,
                    new ByteArrayInputStream(rawBytes)).path().toString();
        } catch (IOException exception) {
            throw new IllegalStateException("Failed to archive rejected envelope.", exception);
        }
    }

    private static FeedRecordInput toStore(RecordInput input) {
        Objects.requireNonNull(input, "input");
        return new FeedRecordInput(input.header(), input.record(), input.recordIndex(), input.versionNumber(),
                input.latest(), input.accepted(), input.reasonCode(), input.receivedAt(), input.topic(),
                input.partition(), input.offset(), input.rawFilePath(), input.rawBytes());
    }

    private static RecordTransactionService.Rejection toStore(Rejection rejection) {
        return rejection == null ? null : new RecordTransactionService.Rejection(
                HospitalCaseRepository.FailureClass.valueOf(rejection.failureClass().name()),
                rejection.reasonCode(), rejection.outcome());
    }

    private static ProcessingResult fromStore(RecordTransactionService.ProcessingResult result) {
        return new ProcessingResult(ProcessingResult.ProcessingStatus.valueOf(result.status().name()),
                result.outcome(), result.reasonCode(), result.factKey(), result.caseId());
    }

    private static RecordTransactionService.ProcessingResult toStore(ProcessingResult result) {
        return new RecordTransactionService.ProcessingResult(
                RecordTransactionService.ProcessingStatus.valueOf(result.status().name()),
                result.outcome(), result.reasonCode(), result.factKey(), result.caseId());
    }
}
