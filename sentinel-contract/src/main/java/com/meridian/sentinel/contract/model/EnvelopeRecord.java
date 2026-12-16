package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

public record EnvelopeRecord(Common common, Mandatory mandatory, Map<String, Object> extra,
                             Map<String, JsonNode> additionalProperties) {
    public EnvelopeRecord {
        Objects.requireNonNull(common, "common");
        Objects.requireNonNull(mandatory, "mandatory");
        extra = extra == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(extra));
        additionalProperties = Map.copyOf(additionalProperties);
    }

    public EnvelopeRecord(Common common, Mandatory mandatory, Map<String, Object> extra) {
        this(common, mandatory, extra, Map.of());
    }
}
