package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public enum Priority {
    @JsonProperty("Low") LOW,
    @JsonProperty("Medium") MEDIUM,
    @JsonProperty("High") HIGH,
    @JsonProperty("Critical") CRITICAL
}
