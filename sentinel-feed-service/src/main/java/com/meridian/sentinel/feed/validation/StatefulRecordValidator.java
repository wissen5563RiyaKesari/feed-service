package com.meridian.sentinel.feed.validation;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.feed.store.Rejection;

public final class StatefulRecordValidator {
    public Decision validate(String modelCode, JsonNode record, StateLookup state) {
        Objects.requireNonNull(modelCode, "modelCode");
        Objects.requireNonNull(record, "record");
        Objects.requireNonNull(state, "state");
        JsonNode common = record.path("common");
        String eventKey = required(common, "eventKey");
        String action = required(common, "action");
        if (!"CREATE".equals(action) && !"UPDATE".equals(action) && !"CLOSE".equals(action)) {
            throw new IllegalArgumentException("Unsupported validated action: " + action);
        }

        Optional<EventState> event = Objects.requireNonNull(state.lockEvent(eventKey), "event state");
        if ("CREATE".equals(action) && event.isPresent()) {
            return new Ignored("CREATE_EXISTING_IGNORED");
        }
        if (!"CREATE".equals(action)) {
            if (event.isEmpty()) {
                return rejected(Rejection.FailureClass.BUSINESS_RULE, "NO_OPEN_EVENT", "REJECT_BUSINESS_RULE");
            }
            OffsetDateTime modified = timestamp(common);
            if (!modified.toInstant().isAfter(event.get().lastModified().toInstant())) {
                return new Ignored("STALE_IGNORED");
            }
            if (event.get().closed()) {
                return rejected(Rejection.FailureClass.BUSINESS_RULE, "EVENT_CLOSED", "REJECT_BUSINESS_RULE");
            }
        }

        String ownerField = switch (modelCode) {
            case "M-SIGN" -> "ownerUid";
            case "M-ALERT" -> "reviewerUid";
            case "M-BREACH" -> "strategyOwnerUid";
            default -> throw new IllegalArgumentException("Unsupported validated model: " + modelCode);
        };
        String uid = required(record.path("mandatory"), ownerField);
        if (!state.isKnownPerson(uid)) {
            return rejected(Rejection.FailureClass.REFERENTIAL, "UNKNOWN_UID:" + ownerField, "REFERENTIAL_WAIT");
        }
        return new Continue();
    }

    private Decision rejected(Rejection.FailureClass failureClass, String reasonCode, String outcome) {
        return new Rejected(new Rejection(failureClass, reasonCode, outcome));
    }

    private String required(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("Validated " + field + " is required.");
        }
        return value.textValue();
    }

    private OffsetDateTime timestamp(JsonNode common) {
        try {
            return OffsetDateTime.parse(required(common, "lastModified"));
        } catch (DateTimeParseException exception) {
            throw new IllegalArgumentException("Validated lastModified requires an offset timestamp.", exception);
        }
    }

    /**
     * The caller must keep the event decision stable through the subsequent store operation.
     * Locking an existing row alone does not provide that guarantee for an absent event.
     */
    public interface StateLookup {
        Optional<EventState> lockEvent(String eventKey);

        boolean isKnownPerson(String uid);
    }

    public record EventState(OffsetDateTime lastModified, boolean closed) {
        public EventState {
            Objects.requireNonNull(lastModified, "lastModified");
        }
    }

    public sealed interface Decision permits Continue, Ignored, Rejected {
    }

    public record Continue() implements Decision {
    }

    public record Ignored(String outcome) implements Decision {
        public Ignored {
            Objects.requireNonNull(outcome, "outcome");
        }
    }

    public record Rejected(Rejection rejection) implements Decision {
        public Rejected {
            Objects.requireNonNull(rejection, "rejection");
        }
    }
}
