package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public enum ModelCode {
    @JsonProperty("M-SIGN") SIGN,
    @JsonProperty("M-ALERT") ALERT,
    @JsonProperty("M-BREACH") BREACH
}
