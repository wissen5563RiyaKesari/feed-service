package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;

public record AlertMandatory(AlertType alertType, List<String> subjectIds, String escalatedTo,
                             String reviewerUid, String policyCode,
                             @JsonIgnore Map<String, JsonNode> additionalProperties) implements Mandatory {
    public AlertMandatory {
        subjectIds = List.copyOf(subjectIds);
        additionalProperties = Map.copyOf(additionalProperties);
    }

    public AlertMandatory(AlertType alertType, List<String> subjectIds, String escalatedTo,
                          String reviewerUid, String policyCode) {
        this(alertType, subjectIds, escalatedTo, reviewerUid, policyCode, Map.of());
    }
}
