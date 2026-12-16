package com.meridian.sentinel.contract;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.model.Envelope;
import com.meridian.sentinel.contract.model.EnvelopeRecord;
import com.meridian.sentinel.contract.model.SignMandatory;
import com.meridian.sentinel.contract.model.AlertMandatory;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

public final class EnvelopeSerializer {
    private final ObjectMapper mapper = ContractJson.mapper();

    public byte[] toBytes(Envelope envelope) {
        Objects.requireNonNull(envelope, "envelope");
        ObjectNode root = mapper.createObjectNode();
        root.set("header", mapper.valueToTree(envelope.header()));
        ArrayNode records = root.putArray("records");
        for (EnvelopeRecord record : envelope.records()) {
            ObjectNode output = records.addObject();
            ObjectNode common = mapper.valueToTree(record.common());
            addAdditional(common, record.common().additionalProperties(), EnvelopeBinder.COMMON_FIELDS);
            output.set("common", common);
            ObjectNode mandatory = mapper.valueToTree(record.mandatory());
            Set<String> fields = record.mandatory() instanceof SignMandatory ? EnvelopeBinder.SIGN_FIELDS
                    : record.mandatory() instanceof AlertMandatory ? EnvelopeBinder.ALERT_FIELDS
                    : EnvelopeBinder.BREACH_FIELDS;
            addAdditional(mandatory, record.mandatory().additionalProperties(), fields);
            output.set("mandatory", mandatory);
            if (record.extra() != null) {
                output.set("extra", mapper.valueToTree(record.extra()));
            }
            addAdditional(output, record.additionalProperties(), EnvelopeBinder.RECORD_FIELDS);
        }
        try {
            return mapper.writeValueAsBytes(root);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize envelope", e);
        }
    }

    private static void addAdditional(ObjectNode node, Map<String, JsonNode> additional, Set<String> reserved) {
        new TreeMap<>(additional).forEach((name, value) -> {
            if (reserved.contains(name)) {
                throw new IllegalArgumentException("Additional property conflicts with typed field: " + name);
            }
            node.set(name, value);
        });
    }
}
