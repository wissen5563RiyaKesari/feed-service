package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record SignMandatory(ControlType controlType, String bookOrGroup, BusinessLine businessLine,
                            String ownerUid, String ownerName, Region region, BigDecimal notionalEur,
                            String currency, @JsonIgnore Map<String, JsonNode> additionalProperties)
        implements Mandatory {
    public SignMandatory {
        additionalProperties = Map.copyOf(additionalProperties);
    }

    public SignMandatory(ControlType controlType, String bookOrGroup, BusinessLine businessLine, String ownerUid,
                         String ownerName, Region region, BigDecimal notionalEur, String currency) {
        this(controlType, bookOrGroup, businessLine, ownerUid, ownerName, region, notionalEur, currency, Map.of());
    }
}
