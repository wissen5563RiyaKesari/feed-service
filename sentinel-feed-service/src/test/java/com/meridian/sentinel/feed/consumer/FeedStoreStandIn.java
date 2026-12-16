package com.meridian.sentinel.feed.consumer;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.time.LocalDate;

import com.meridian.sentinel.feed.store.EnvelopeFailure;
import com.meridian.sentinel.feed.store.MessageIdentity;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.store.RecordInput;
import com.meridian.sentinel.feed.store.Rejection;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.feed.retry.DlqMessage;

final class FeedStoreStandIn implements StoreTransactionPort {
    private final Set<MessageIdentity> completed = new HashSet<>();
    private final boolean deduplicate;
    private final boolean firstRecordComplete;
    private int callbackCount;
    private int recordOperationCount;
    private int dispatchCount;
    private final List<DlqMessage> stagedDlq = new ArrayList<>();

    FeedStoreStandIn(boolean deduplicate) {
        this(deduplicate, false);
    }

    FeedStoreStandIn(boolean deduplicate, boolean firstRecordComplete) {
        this.deduplicate = deduplicate;
        this.firstRecordComplete = firstRecordComplete;
    }

    @Override
    public DeliveryResult processDelivery(MessageIdentity identity, int recordCount, DeliveryWork work) {
        if (deduplicate && completed.contains(identity)) {
            return new DeliveryResult(true, List.of());
        }
        callbackCount++;
        List<ProcessingResult> results = new ArrayList<>();
        List<ProcessingResult> callbackResults = work.process(new RecordOperations() {
            @Override
            public ProcessingResult processRecord(
                    MessageIdentity messageIdentity,
                    int count,
                    RecordInput input,
                    Rejection rejection) {
                recordOperationCount++;
                ProcessingResult result = new ProcessingResult(
                        firstRecordComplete && input.recordIndex() == 0
                                ? ProcessingResult.ProcessingStatus.RECORD_COMPLETE
                                : ProcessingResult.ProcessingStatus.APPLIED,
                        rejection == null ? "ACCEPTED" : rejection.outcome(),
                        rejection == null ? null : rejection.reasonCode(),
                        null,
                        rejection == null ? null : "case-1");
                results.add(result);
                return result;
            }

            @Override
            public void stageDlq(DlqMessage message) {
                if (message.caseId() == null) {
                    throw new IllegalArgumentException("DLQ message requires a case.");
                }
                stagedDlq.add(message);
            }
        });
        if (!results.equals(callbackResults)) {
            throw new IllegalStateException("Stand-in result list differs from the callback results.");
        }
        if (deduplicate) {
            completed.add(identity);
        }
        return new DeliveryResult(false, callbackResults);
    }

    @Override
    public ProcessingResult processEnvelopeFailure(EnvelopeFailure failure) {
        if (deduplicate && !completed.add(failure.identity())) {
            return new ProcessingResult(ProcessingResult.ProcessingStatus.DUPLICATE_DELIVERY,
                    "DUPLICATE_DELIVERY_IGNORED", null, null, null);
        }
        return new ProcessingResult(ProcessingResult.ProcessingStatus.APPLIED,
                "REJECT_ENVELOPE", failure.reasonCode(), null, null);
    }

    @Override
    public ProcessingResult processEnvelopeFailureWithOutbox(EnvelopeFailure failure, FeedDelivery delivery,
            boolean transientFailure) {
        ProcessingResult result = processEnvelopeFailure(failure);
        if (transientFailure && result.status() == ProcessingResult.ProcessingStatus.APPLIED) {
            return new ProcessingResult(result.status(), "REJECT_TRANSIENT", failure.reasonCode(), null, "case-1");
        }
        return result;
    }

    @Override
    public void dispatchPending(MessageIdentity identity) {
        dispatchCount++;
    }

    @Override
    public String archiveEnvelope(String topic, LocalDate archiveDate, MessageIdentity identity, byte[] rawBytes) {
        return "stand-in/" + identity.value();
    }

    int callbackCount() {
        return callbackCount;
    }

    int recordOperationCount() {
        return recordOperationCount;
    }

    int dispatchCount() {
        return dispatchCount;
    }

    List<DlqMessage> stagedDlq() {
        return List.copyOf(stagedDlq);
    }
}
