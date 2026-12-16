package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonNodePath;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.ValidationMessage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class RecordSchemaValidator {
    private final ContractOptions options;
    private final SchemaLoader schemas;

    public RecordSchemaValidator(ContractOptions options) {
        this(options, RecordSchemaValidator.class.getClassLoader());
    }

    RecordSchemaValidator(ContractOptions options, ClassLoader classLoader) {
        this.options = Objects.requireNonNull(options, "options");
        this.schemas = new SchemaLoader(options, classLoader);
    }

    public List<SchemaViolation> validate(String modelCode, JsonNode record) {
        if (modelCode == null || !schemas.mandatorySchemas().containsKey(modelCode)) {
            throw new IllegalArgumentException("Unknown model code: " + modelCode);
        }
        if (record == null || record.isNull() || record.isMissingNode()) {
            return List.of(new SchemaViolation("type", "record", ReasonCode.SCHEMA_EMPTY));
        }
        if (!record.isObject()) {
            return List.of(new SchemaViolation("type", "record", options.otherKeywordCode()));
        }
        List<SchemaViolation> violations = new ArrayList<>();
        validateBlock("common", record.get("common"), schemas.commonSchema(), violations);
        validateBlock("mandatory", record.get("mandatory"), schemas.mandatorySchemas().get(modelCode), violations);
        return List.copyOf(violations);
    }

    private void validateBlock(String block, JsonNode value, JsonSchema schema, List<SchemaViolation> result) {
        if (value == null || value.isMissingNode()) {
            result.add(new SchemaViolation("required", block, ReasonCode.SCHEMA_MISSING));
            return;
        }
        JsonNode definition = resolveReference(schema, schema.getSchemaNode());
        Map<String, Integer> fieldOrder = fieldOrder(definition);
        List<RankedViolation> found = new ArrayList<>();
        for (ValidationMessage message : schema.validate(value)) {
            JsonNodePath location = message.getInstanceLocation();
            List<Object> elements = new ArrayList<>();
            for (int i = 0; i < location.getNameCount(); i++) {
                elements.add(location.getElement(i));
            }
            String keyword = message.getType();
            if ("required".equals(keyword)) {
                elements.add(message.getProperty());
            }
            String path = path(block, elements);
            JsonNode failingValue = value;
            JsonNode fieldSchema = definition;
            for (Object element : elements) {
                if (element instanceof Integer index) {
                    failingValue = failingValue.path(index);
                    fieldSchema = fieldSchema.path("items");
                } else {
                    String field = element.toString();
                    failingValue = failingValue.path(field);
                    fieldSchema = fieldSchema.path("properties").path(field);
                }
                fieldSchema = resolveReference(schema, fieldSchema);
            }
            int fieldRank = elements.isEmpty() ? -1
                    : fieldOrder.getOrDefault(elements.get(0).toString(), Integer.MAX_VALUE);
            int keywordRank = "required".equals(keyword) ? -1 : keywordOrder(fieldSchema, keyword);
            SchemaViolation violation = new SchemaViolation(keyword, path, reasonCode(keyword, failingValue));
            found.add(new RankedViolation(violation, fieldRank, keywordRank));
        }
        found.sort(Comparator.comparingInt(RankedViolation::fieldRank)
                .thenComparing(item -> item.violation().path())
                .thenComparingInt(RankedViolation::keywordRank)
                .thenComparing(item -> item.violation().keyword())
                .thenComparing(item -> item.violation().reasonCode()));
        found.forEach(item -> result.add(item.violation()));
    }

    private String reasonCode(String keyword, JsonNode value) {
        if ("required".equals(keyword)) {
            return ReasonCode.SCHEMA_MISSING;
        }
        if (value.isNull() || (value.isTextual() && value.textValue().isBlank())
                || (value.isArray() && value.isEmpty())) {
            return ReasonCode.SCHEMA_EMPTY;
        }
        return switch (keyword) {
            case "enum" -> ReasonCode.SCHEMA_ENUM;
            case "minItems", "minLength" -> ReasonCode.SCHEMA_EMPTY;
            case "maxLength", "maxItems" -> ReasonCode.SCHEMA_LENGTH;
            default -> options.otherKeywordCode();
        };
    }

    private static String path(String block, List<Object> elements) {
        StringBuilder path = new StringBuilder(block);
        for (Object element : elements) {
            if (element instanceof Integer index) {
                path.append('[').append(index).append(']');
            } else {
                path.append('.').append(element);
            }
        }
        return path.toString();
    }

    private static Map<String, Integer> fieldOrder(JsonNode schema) {
        Map<String, Integer> order = new LinkedHashMap<>();
        schema.path("required").forEach(field -> order.putIfAbsent(field.asText(), order.size()));
        schema.path("properties").fieldNames().forEachRemaining(field -> order.putIfAbsent(field, order.size()));
        return order;
    }

    private static int keywordOrder(JsonNode schema, String keyword) {
        int index = 0;
        var fields = schema.fieldNames();
        while (fields.hasNext()) {
            if (fields.next().equals(keyword)) {
                return index;
            }
            index++;
        }
        return Integer.MAX_VALUE;
    }

    private static JsonNode resolveReference(JsonSchema schema, JsonNode node) {
        var visited = new HashSet<String>();
        while (node.path("$ref").isTextual()) {
            String reference = node.path("$ref").textValue();
            if (!visited.add(reference)) {
                throw new IllegalArgumentException("Cyclic schema reference in ordering: " + reference);
            }
            JsonNode target = schema.getRefSchemaNode(reference);
            if (target == null || target.isMissingNode()) {
                throw new IllegalArgumentException("Cannot resolve schema reference in ordering: " + reference);
            }
            node = target;
        }
        return node;
    }

    private record RankedViolation(SchemaViolation violation, int fieldRank, int keywordRank) {
    }
}
