package com.meridian.sentinel.feed.store;

public record ProcessingResult(
        ProcessingStatus status,
        String outcome,
        String reasonCode,
        Long factKey,
        String caseId) {
    public enum ProcessingStatus {
        APPLIED, RECORD_COMPLETE, DUPLICATE_DELIVERY
    }
}
