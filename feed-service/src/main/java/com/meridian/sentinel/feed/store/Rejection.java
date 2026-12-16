package com.meridian.sentinel.feed.store;

public record Rejection(FailureClass failureClass, String reasonCode, String outcome) {
    public enum FailureClass {
        VALIDATION, BUSINESS_RULE, REFERENTIAL, TRANSIENT
    }
}
