package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.math.BigDecimal;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record BreachMandatory(DeskFamily deskFamily, BreachType breachType, String bookCode,
                              BigDecimal breachValue, BigDecimal limitValue, String strategyOwnerUid,
                              boolean isTechnical, String currency,
                              @JsonIgnore Map<String, JsonNode> additionalProperties) implements Mandatory {
    public BreachMandatory {
        additionalProperties = Map.copyOf(additionalProperties);
    }

    public BreachMandatory(DeskFamily deskFamily, BreachType breachType, String bookCode, BigDecimal breachValue,
                           BigDecimal limitValue, String strategyOwnerUid, boolean isTechnical, String currency) {
        this(deskFamily, breachType, bookCode, breachValue, limitValue, strategyOwnerUid, isTechnical, currency,
                Map.of());
    }
}
