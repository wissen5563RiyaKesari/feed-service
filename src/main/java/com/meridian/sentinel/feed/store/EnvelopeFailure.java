package com.meridian.sentinel.feed.store;

public record EnvelopeFailure(
        MessageIdentity identity,
        String messageId,
        String reasonCode,
        String rawFilePath,
        String sourceSystem,
        String workflowCode,
        String topic,
        Integer partition,
        Long offset) {
}
