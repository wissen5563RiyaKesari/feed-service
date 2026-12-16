package com.meridian.sentinel.feed.store;

import java.util.List;
import java.time.LocalDate;

import com.meridian.sentinel.feed.consumer.FeedDelivery;
import com.meridian.sentinel.feed.retry.DlqMessage;

public interface StoreTransactionPort {
    DeliveryResult processDelivery(MessageIdentity identity, int recordCount, DeliveryWork work);

    ProcessingResult processEnvelopeFailure(EnvelopeFailure failure);

    ProcessingResult processEnvelopeFailureWithOutbox(EnvelopeFailure failure, FeedDelivery delivery,
            boolean transientFailure);

    void dispatchPending(MessageIdentity identity);

    String archiveEnvelope(String topic, LocalDate archiveDate, MessageIdentity identity, byte[] rawBytes);

    @FunctionalInterface
    interface DeliveryWork {
        List<ProcessingResult> process(RecordOperations operations);
    }

    interface RecordOperations {
        ProcessingResult processRecord(
                MessageIdentity identity,
                int recordCount,
                RecordInput input,
                Rejection rejection);

        void stageDlq(DlqMessage message);
    }

    record DeliveryResult(boolean duplicate, List<ProcessingResult> results) {
        public DeliveryResult {
            results = List.copyOf(results);
        }
    }
}
