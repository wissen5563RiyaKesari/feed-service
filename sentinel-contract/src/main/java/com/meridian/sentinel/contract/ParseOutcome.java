package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

public sealed interface ParseOutcome permits ParseOutcome.Parsed, ParseOutcome.Rejected {
    record Parsed(JsonNode header, List<JsonNode> records, JsonNode original) implements ParseOutcome {
        public Parsed {
            Objects.requireNonNull(header, "header");
            records = List.copyOf(records);
            Objects.requireNonNull(original, "original");
        }
    }

    record Rejected(String reasonCode, String detail, Optional<String> rawSha256) implements ParseOutcome {
        public Rejected {
            Objects.requireNonNull(reasonCode, "reasonCode");
            Objects.requireNonNull(detail, "detail");
            Objects.requireNonNull(rawSha256, "rawSha256");
        }
    }
}
