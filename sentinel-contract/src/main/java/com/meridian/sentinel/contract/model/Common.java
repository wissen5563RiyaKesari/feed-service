package com.meridian.sentinel.contract.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record Common(String eventKey, Action action, LocalDate eventDate, String status, Priority priority,
                     OffsetDateTime lastModified, String comments,
                     @JsonIgnore Map<String, JsonNode> additionalProperties) {
    public Common {
        additionalProperties = Map.copyOf(additionalProperties);
    }

    public Common(String eventKey, Action action, LocalDate eventDate, String status, Priority priority,
                  OffsetDateTime lastModified, String comments) {
        this(eventKey, action, eventDate, status, priority, lastModified, comments, Map.of());
    }
}
