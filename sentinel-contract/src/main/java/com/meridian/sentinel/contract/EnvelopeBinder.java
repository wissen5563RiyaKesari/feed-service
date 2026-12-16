package com.meridian.sentinel.contract;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.model.*;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class EnvelopeBinder {
    static final Set<String> RECORD_FIELDS = Set.of("common", "mandatory", "extra");
    static final Set<String> COMMON_FIELDS = Set.of(
            "eventKey", "action", "eventDate", "status", "priority", "lastModified", "comments");
    static final Set<String> SIGN_FIELDS = Set.of(
            "controlType", "bookOrGroup", "businessLine", "ownerUid", "ownerName", "region",
            "notionalEur", "currency");
    static final Set<String> ALERT_FIELDS = Set.of(
            "alertType", "subjectIds", "escalatedTo", "reviewerUid", "policyCode");
    static final Set<String> BREACH_FIELDS = Set.of(
            "deskFamily", "breachType", "bookCode", "breachValue", "limitValue", "strategyOwnerUid",
            "isTechnical", "currency");
    private static final TypeReference<Map<String, Object>> EXTRA_TYPE = new TypeReference<>() {};
    private final ObjectMapper mapper = ContractJson.mapper();
    private final RecordSchemaValidator validator;

    public EnvelopeBinder(ContractOptions options) {
        validator = new RecordSchemaValidator(Objects.requireNonNull(options, "options"));
    }

    public Envelope bind(ParseOutcome.Parsed parsed, List<JsonNode> validatedRecords) {
        Objects.requireNonNull(parsed, "parsed");
        Objects.requireNonNull(validatedRecords, "validatedRecords");
        Header header = read(parsed.header(), Header.class);
        if (header.recordCount() != validatedRecords.size() || validatedRecords.isEmpty()) {
            throw new IllegalStateException("Header count must match the non-empty validated record list");
        }
        String model = parsed.header().path("modelCode").textValue();
        List<EnvelopeRecord> records = new ArrayList<>();
        for (JsonNode record : validatedRecords) {
            List<SchemaViolation> violations = validator.validate(model, record);
            if (!violations.isEmpty()) {
                throw new IllegalStateException("Record failed schema validation: " + violations.get(0).reason());
            }
            records.add(bindRecord(header.modelCode(), record));
        }
        return new Envelope(header, records);
    }

    private EnvelopeRecord bindRecord(ModelCode model, JsonNode record) {
        JsonNode node = record.get("common");
        Common common = new Common(
                text(node, "eventKey"), read(node.get("action"), Action.class),
                read(node.get("eventDate"), java.time.LocalDate.class), text(node, "status"),
                read(node.get("priority"), Priority.class),
                read(node.get("lastModified"), java.time.OffsetDateTime.class), text(node, "comments"),
                additional(node, COMMON_FIELDS));
        JsonNode mandatory = record.get("mandatory");
        Mandatory typed = switch (model) {
            case SIGN -> new SignMandatory(
                    read(mandatory.get("controlType"), ControlType.class), text(mandatory, "bookOrGroup"),
                    read(mandatory.get("businessLine"), BusinessLine.class), text(mandatory, "ownerUid"),
                    text(mandatory, "ownerName"), read(mandatory.get("region"), Region.class),
                    decimal(mandatory, "notionalEur"), text(mandatory, "currency"),
                    additional(mandatory, SIGN_FIELDS));
            case ALERT -> new AlertMandatory(
                    read(mandatory.get("alertType"), AlertType.class), strings(mandatory.get("subjectIds")),
                    text(mandatory, "escalatedTo"), text(mandatory, "reviewerUid"),
                    text(mandatory, "policyCode"), additional(mandatory, ALERT_FIELDS));
            case BREACH -> new BreachMandatory(
                    read(mandatory.get("deskFamily"), DeskFamily.class),
                    read(mandatory.get("breachType"), BreachType.class), text(mandatory, "bookCode"),
                    decimal(mandatory, "breachValue"), decimal(mandatory, "limitValue"),
                    text(mandatory, "strategyOwnerUid"), mandatory.get("isTechnical").booleanValue(),
                    text(mandatory, "currency"), additional(mandatory, BREACH_FIELDS));
        };
        JsonNode extra = record.get("extra");
        if (extra != null && !extra.isObject()) {
            throw new IllegalStateException("Record extra must be an object to bind");
        }
        Map<String, Object> extraMap = extra == null ? null : mapper.convertValue(extra, EXTRA_TYPE);
        return new EnvelopeRecord(common, typed, extraMap, additional(record, RECORD_FIELDS));
    }

    private <T> T read(JsonNode value, Class<T> type) {
        if (value == null) {
            return null;
        }
        try {
            return mapper.treeToValue(value, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot bind " + type.getSimpleName() + " from " + value, e);
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null ? null : value.textValue();
    }

    private static java.math.BigDecimal decimal(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null ? null : value.decimalValue();
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(value -> values.add(value.textValue()));
        return values;
    }

    private static Map<String, JsonNode> additional(JsonNode node, Set<String> known) {
        Map<String, JsonNode> extra = new LinkedHashMap<>();
        node.fields().forEachRemaining(field -> {
            if (!known.contains(field.getKey())) {
                extra.put(field.getKey(), field.getValue().deepCopy());
            }
        });
        return extra;
    }
}
