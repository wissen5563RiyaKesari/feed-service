package com.meridian.sentinel.contract;

import java.util.Objects;
import java.util.Optional;

public enum FailureClass {
    VALIDATION, BUSINESS_RULE, REFERENTIAL, TRANSIENT;

    public static Optional<FailureClass> of(String reasonCode) {
        Objects.requireNonNull(reasonCode, "reasonCode");
        String base = reasonCode.split(":", 2)[0];
        return switch (base) {
            case ReasonCode.ENV_NOT_JSON, ReasonCode.ENV_INVALID, ReasonCode.CONTRACT_UNSUPPORTED,
                    ReasonCode.MODEL_WORKFLOW_MISMATCH, ReasonCode.SCHEMA_MISSING, ReasonCode.SCHEMA_ENUM,
                    ReasonCode.SCHEMA_EMPTY, ReasonCode.SCHEMA_LENGTH, ReasonCode.DUP_KEY_IN_MESSAGE,
                    ReasonCode.RULE_SIGN_01, ReasonCode.RULE_SIGN_02, ReasonCode.RULE_SIGN_03,
                    ReasonCode.RULE_ALERT_01, ReasonCode.RULE_BREACH_01, ReasonCode.RULE_BREACH_02 ->
                    Optional.of(VALIDATION);
            case ReasonCode.NO_OPEN_EVENT, ReasonCode.EVENT_CLOSED -> Optional.of(BUSINESS_RULE);
            case ReasonCode.UNKNOWN_UID -> Optional.of(REFERENTIAL);
            case ReasonCode.TRANSIENT_RETRIES_EXHAUSTED -> Optional.of(TRANSIENT);
            case ReasonCode.DUPLICATE_DELIVERY_IGNORED, ReasonCode.CREATE_EXISTING_IGNORED,
                    ReasonCode.STALE_IGNORED, ReasonCode.PROTECTED_FIELD_IGNORED -> Optional.empty();
            default -> throw new IllegalArgumentException("Unknown reason code: " + reasonCode);
        };
    }
}
