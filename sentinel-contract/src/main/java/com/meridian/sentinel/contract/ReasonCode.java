package com.meridian.sentinel.contract;

public final class ReasonCode {
    public static final String ENV_NOT_JSON = "ENV_NOT_JSON";
    public static final String ENV_INVALID = "ENV_INVALID";
    public static final String CONTRACT_UNSUPPORTED = "CONTRACT_UNSUPPORTED";
    public static final String MODEL_WORKFLOW_MISMATCH = "MODEL_WORKFLOW_MISMATCH";
    public static final String DUPLICATE_DELIVERY_IGNORED = "DUPLICATE_DELIVERY_IGNORED";
    public static final String SCHEMA_MISSING = "SCHEMA_MISSING";
    public static final String SCHEMA_ENUM = "SCHEMA_ENUM";
    public static final String SCHEMA_EMPTY = "SCHEMA_EMPTY";
    public static final String SCHEMA_LENGTH = "SCHEMA_LENGTH";
    public static final String DUP_KEY_IN_MESSAGE = "DUP_KEY_IN_MESSAGE";
    public static final String RULE_SIGN_01 = "RULE_SIGN_01";
    public static final String RULE_SIGN_02 = "RULE_SIGN_02";
    public static final String RULE_SIGN_03 = "RULE_SIGN_03";
    public static final String RULE_ALERT_01 = "RULE_ALERT_01";
    public static final String RULE_BREACH_01 = "RULE_BREACH_01";
    public static final String RULE_BREACH_02 = "RULE_BREACH_02";
    public static final String CREATE_EXISTING_IGNORED = "CREATE_EXISTING_IGNORED";
    public static final String NO_OPEN_EVENT = "NO_OPEN_EVENT";
    public static final String STALE_IGNORED = "STALE_IGNORED";
    public static final String EVENT_CLOSED = "EVENT_CLOSED";
    public static final String UNKNOWN_UID = "UNKNOWN_UID";
    public static final String PROTECTED_FIELD_IGNORED = "PROTECTED_FIELD_IGNORED";
    public static final String TRANSIENT_RETRIES_EXHAUSTED = "TRANSIENT_RETRIES_EXHAUSTED";

    private ReasonCode() {
    }
}
