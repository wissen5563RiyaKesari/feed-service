package com.meridian.sentinel.feed.consumer;

import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.feed.contract.ContractAdapter;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.retry.DlqMessage;
import com.meridian.sentinel.feed.store.MessageIdentity;
import com.meridian.sentinel.feed.store.EnvelopeFailure;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.store.RecordInput;
import com.meridian.sentinel.feed.store.Rejection;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.feed.store.StoreTransactionPort.DeliveryResult;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

@Component
public class FeedEnvelopeCoordinator {
    private final ContractAdapter contractAdapter;
    private final FeedEnvelopeHandler handler;
    private final StoreTransactionPort store;
    private final FeedRecordValidator validator;
    private final FeedProperties properties;
    private final FeedMetrics metrics;

    public FeedEnvelopeCoordinator(
            ContractAdapter contractAdapter,
            FeedEnvelopeHandler handler,
            StoreTransactionPort store,
            FeedRecordValidator validator,
            FeedProperties properties,
            FeedMetrics metrics) {
        this.contractAdapter = Objects.requireNonNull(contractAdapter, "contractAdapter");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.store = Objects.requireNonNull(store, "store");
        this.validator = Objects.requireNonNull(validator, "validator");
        this.properties = Objects.requireNonNull(properties, "properties");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public void process(FeedDelivery delivery) {
        Objects.requireNonNull(delivery, "delivery");
        metrics.received(delivery.topic());
        ParseOutcome outcome = contractAdapter.parse(delivery.rawBytes());
        if (outcome instanceof ParseOutcome.Parsed parsed) {
            int recordCount = parsed.records().size();
            MessageIdentity identity = MessageIdentity.deliveryId(parsed.header().path("messageId").asText());
            List<PreparedRecord> prepared = new ArrayList<>();
            DeliveryResult deliveryResult = Objects.requireNonNull(
                    store.processDelivery(identity, recordCount, operations -> {
                        List<ProcessingResult> results = new ArrayList<>(recordCount);
                        var eventKeys = new HashSet<String>();
                        for (int recordIndex = 0; recordIndex < recordCount; recordIndex++) {
                            JsonNode record = parsed.records().get(recordIndex);
                            FeedRecordValidator.Result validation =
                                    validator.validate(parsed.header(), record, eventKeys);
                            RecordInput input = recordInput(delivery, parsed.header(), record,
                                    recordIndex, validation);
                            ProcessingResult processingResult = Objects.requireNonNull(
                                    operations.processRecord(identity, recordCount, input, validation.rejection()),
                                    "store processing result");
                            if (validation.rejection() != null
                                    && processingResult.status() == ProcessingResult.ProcessingStatus.APPLIED) {
                                operations.stageDlq(DlqMessage.from(delivery, recordIndex, identity.value(),
                                        validation.reasonCode(), validation.rejection().failureClass().name(),
                                        processingResult.outcome(), processingResult.caseId()));
                            }
                            results.add(processingResult);
                            prepared.add(new PreparedRecord(record, recordIndex, validation, processingResult));
                        }
                        return results;
                    }),
                    "store delivery result");
            deliveryResult.results().forEach(result -> metrics.committed(delivery.topic(), result));
            store.dispatchPending(identity);
            if (deliveryResult.duplicate()) {
                if (!prepared.isEmpty()) {
                    throw new IllegalStateException("Store marked a delivery duplicate after invoking validation work.");
                }
                return;
            }
            if (prepared.size() != deliveryResult.results().size()) {
                throw new IllegalStateException("Store result count does not match the processed record count.");
            }
            for (PreparedRecord record : prepared) {
                if (record.processingResult().status() == ProcessingResult.ProcessingStatus.RECORD_COMPLETE) {
                    continue;
                }
                DlqSidecarRequest sidecar = record.validation().rejection() == null ? null
                        : new DlqSidecarRequest(delivery.topic(), delivery.partition(), delivery.offset(),
                                parsed.header().path("messageId").asText(), record.recordIndex(),
                                record.validation().reasonCode(), record.validation().rejection().failureClass(),
                                record.validation().rejection().outcome(), record.processingResult().caseId(),
                                parsed.header(), record.record(), delivery.rawBytes());
                handler.processRecord(delivery, parsed.header(), record.record(), record.recordIndex(),
                        recordCount, record.validation(), record.processingResult(), sidecar);
            }
        } else if (outcome instanceof ParseOutcome.Rejected rejected) {
            processRejected(delivery, rejected, false);
        } else {
            throw new IllegalStateException("Contract parser returned an unsupported outcome.");
        }
    }

    public void processTransientFailure(ConsumerRecord<?, ?> record, Exception failure) {
        Objects.requireNonNull(record, "record");
        Objects.requireNonNull(failure, "failure");
        if ((record.key() != null && !(record.key() instanceof String))
                || (record.value() != null && !(record.value() instanceof byte[]))) {
            throw new IllegalArgumentException("Feed retry recovery requires a string key and byte-array payload.");
        }
        FeedDelivery delivery = new FeedDelivery((String) record.key(), (byte[]) record.value(),
                record.headers(), record.topic(), record.partition(), record.offset(), record.timestamp());
        ParseOutcome outcome = contractAdapter.parse(delivery.rawBytes());
        if (outcome instanceof ParseOutcome.Rejected rejected) {
            processRejected(delivery, rejected, true);
            return;
        }
        if (!(outcome instanceof ParseOutcome.Parsed parsed)) {
            throw new IllegalStateException("Contract parser returned an unsupported outcome.", failure);
        }

        int recordCount = parsed.records().size();
        MessageIdentity identity = MessageIdentity.deliveryId(parsed.header().path("messageId").asText());
        Rejection rejection = new Rejection(
                Rejection.FailureClass.TRANSIENT, "TRANSIENT_RETRIES_EXHAUSTED", "REJECT_TRANSIENT");
        FeedRecordValidator.Result validation = new FeedRecordValidator.Result(false, rejection);
        List<PreparedRecord> prepared = new ArrayList<>();
        DeliveryResult deliveryResult = Objects.requireNonNull(
                store.processDelivery(identity, recordCount, operations -> {
                    List<ProcessingResult> results = new ArrayList<>(recordCount);
                    for (int recordIndex = 0; recordIndex < recordCount; recordIndex++) {
                        JsonNode recordNode = parsed.records().get(recordIndex);
                        RecordInput input = recordInput(delivery, parsed.header(), recordNode, recordIndex, validation);
                        ProcessingResult result = Objects.requireNonNull(
                                operations.processRecord(identity, recordCount, input, rejection),
                                "store processing result");
                        if (result.status() == ProcessingResult.ProcessingStatus.APPLIED) {
                            operations.stageDlq(DlqMessage.from(delivery, recordIndex, identity.value(),
                                    rejection.reasonCode(), rejection.failureClass().name(),
                                    result.outcome(), result.caseId()));
                        }
                        results.add(result);
                        prepared.add(new PreparedRecord(recordNode, recordIndex, validation, result));
                    }
                    return results;
                }),
                "store delivery result");
        deliveryResult.results().forEach(result -> metrics.committed(delivery.topic(), result));
        store.dispatchPending(identity);
        if (deliveryResult.duplicate()) {
            if (!prepared.isEmpty()) {
                throw new IllegalStateException("Store marked a delivery duplicate after invoking transient recovery.");
            }
            return;
        }
        if (prepared.size() != deliveryResult.results().size()) {
            throw new IllegalStateException("Store result count does not match the transiently processed record count.");
        }
        for (PreparedRecord item : prepared) {
            if (item.processingResult().status() == ProcessingResult.ProcessingStatus.RECORD_COMPLETE) {
                continue;
            }
            if (item.processingResult().status() != ProcessingResult.ProcessingStatus.APPLIED) {
                throw new IllegalStateException(
                        "Unsupported store status during transient recovery: " + item.processingResult().status());
            }
            DlqSidecarRequest sidecar = new DlqSidecarRequest(delivery.topic(), delivery.partition(),
                    delivery.offset(), parsed.header().path("messageId").asText(), item.recordIndex(),
                    rejection.reasonCode(), rejection.failureClass(), rejection.outcome(),
                    item.processingResult().caseId(), parsed.header(), item.record(), delivery.rawBytes());
            handler.processRecord(delivery, parsed.header(), item.record(), item.recordIndex(),
                    recordCount, validation, item.processingResult(), sidecar);
        }
    }

    private void processRejected(FeedDelivery delivery, ParseOutcome.Rejected rejected, boolean transientFailure) {
        byte[] raw = delivery.rawBytes();
        if (raw == null) {
            throw new IllegalArgumentException("Rejected envelope has no payload to archive.");
        }
        if (delivery.timestamp() < 0) {
            throw new IllegalArgumentException("Rejected envelope has no Kafka timestamp for archiving.");
        }
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        if (rejected.rawSha256().isPresent() && !identity.value().equals(rejected.rawSha256().get())) {
            throw new IllegalStateException("Contract rejection digest does not match the delivery.");
        }
        LocalDate archiveDate = Instant.ofEpochMilli(delivery.timestamp()).atZone(ZoneOffset.UTC).toLocalDate();
        String archivePath = store.archiveEnvelope(delivery.topic(), archiveDate, identity, raw);
        String reason = transientFailure ? "TRANSIENT_RETRIES_EXHAUSTED" : rejected.reasonCode();
        ProcessingResult result = Objects.requireNonNull(store.processEnvelopeFailureWithOutbox(new EnvelopeFailure(
                identity, "UNPARSEABLE", reason, archivePath, null, null,
                delivery.topic(), delivery.partition(), delivery.offset()), delivery, transientFailure),
                "store envelope result");
        metrics.committed(delivery.topic(), result);
        store.dispatchPending(identity);
        if (result.status() == ProcessingResult.ProcessingStatus.APPLIED) {
            handler.processEnvelopeFailure(delivery, rejected, result);
        } else if (result.status() != ProcessingResult.ProcessingStatus.DUPLICATE_DELIVERY
                && result.status() != ProcessingResult.ProcessingStatus.RECORD_COMPLETE) {
            throw new IllegalStateException("Unsupported store envelope status: " + result.status());
        }
    }

    private RecordInput recordInput(
            FeedDelivery delivery,
            JsonNode header,
            JsonNode record,
            int recordIndex,
            FeedRecordValidator.Result validation) {
        LocalDate businessDate = LocalDate.parse(header.path("businessDate").asText());
        String messageId = header.path("messageId").asText();
        Path rawFilePath = properties.getArchive().getRoot()
                .resolve(delivery.topic())
                .resolve(String.format("%04d", businessDate.getYear()))
                .resolve(String.format("%02d", businessDate.getMonthValue()))
                .resolve(messageId + "_rec" + recordIndex + ".json");
        OffsetDateTime receivedAt = OffsetDateTime.ofInstant(Instant.ofEpochMilli(delivery.timestamp()), ZoneOffset.UTC);
        return new RecordInput(header, record, recordIndex, 0, false, validation.accepted(),
                validation.reasonCode(), receivedAt, delivery.topic(), delivery.partition(), delivery.offset(),
                rawFilePath.toString(), delivery.rawBytes());
    }

    private record PreparedRecord(
            JsonNode record,
            int recordIndex,
            FeedRecordValidator.Result validation,
            ProcessingResult processingResult) {
    }
}
