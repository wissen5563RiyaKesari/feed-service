package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Map;

public sealed interface Mandatory permits SignMandatory, AlertMandatory, BreachMandatory {
    Map<String, JsonNode> additionalProperties();
}
