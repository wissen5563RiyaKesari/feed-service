package com.meridian.sentinel.feed.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LoggingFeedEnvelopeHandler implements FeedEnvelopeHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(LoggingFeedEnvelopeHandler.class);

    @Override
    public void processRecord(FeedDelivery delivery, JsonNode header, JsonNode record, int recordIndex,
            int recordCount, FeedRecordValidator.Result validation, ProcessingResult processingResult,
            DlqSidecarRequest sidecarRequest) {
        LOGGER.info("Feed record processed topic={} partition={} offset={} messageId={} recordIndex={} eventKey={} outcome={} reason={} caseId={}",
                delivery.topic(), delivery.partition(), delivery.offset(), header.path("messageId").asText(),
                recordIndex, record.path("common").path("eventKey").asText(), processingResult.outcome(),
                processingResult.reasonCode(), processingResult.caseId());
    }

    @Override
    public void processEnvelopeFailure(FeedDelivery delivery, ParseOutcome.Rejected rejection,
            ProcessingResult processingResult) {
        LOGGER.warn("Feed envelope rejected topic={} partition={} offset={} outcome={} reason={} caseId={}",
                delivery.topic(), delivery.partition(), delivery.offset(), processingResult.outcome(),
                processingResult.reasonCode(), processingResult.caseId());
    }
}
