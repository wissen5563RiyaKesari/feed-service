package com.meridian.sentinel.feed.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;

public interface FeedEnvelopeHandler {
    // Notifications only: DLQ publishing belongs to the feed outbox.
    void processRecord(
            FeedDelivery delivery,
            JsonNode header,
            JsonNode record,
            int recordIndex,
            int recordCount,
            FeedRecordValidator.Result validation,
            ProcessingResult processingResult,
            DlqSidecarRequest sidecarRequest);

    void processEnvelopeFailure(FeedDelivery delivery, ParseOutcome.Rejected rejection, ProcessingResult processingResult);
}
