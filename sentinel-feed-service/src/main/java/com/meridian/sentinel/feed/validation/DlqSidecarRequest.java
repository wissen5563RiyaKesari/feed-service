package com.meridian.sentinel.feed.validation;

import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.feed.store.Rejection;

public record DlqSidecarRequest(
        String sourceTopic,
        int sourcePartition,
        long sourceOffset,
        String messageId,
        int recordIndex,
        String reasonCode,
        Rejection.FailureClass failureClass,
        String outcome,
        String caseId,
        JsonNode header,
        JsonNode record,
        byte[] rawBytes) {
    public DlqSidecarRequest {
        Objects.requireNonNull(sourceTopic, "sourceTopic");
        Objects.requireNonNull(messageId, "messageId");
        Objects.requireNonNull(reasonCode, "reasonCode");
        Objects.requireNonNull(failureClass, "failureClass");
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(header, "header");
        Objects.requireNonNull(record, "record");
        header = header.deepCopy();
        record = record.deepCopy();
        rawBytes = rawBytes == null ? null : rawBytes.clone();
    }

    @Override
    public byte[] rawBytes() {
        return rawBytes == null ? null : rawBytes.clone();
    }

    public String idempotencyKey() {
        return sourceTopic + ":" + sourcePartition + ":" + sourceOffset + ":" + recordIndex;
    }
}
