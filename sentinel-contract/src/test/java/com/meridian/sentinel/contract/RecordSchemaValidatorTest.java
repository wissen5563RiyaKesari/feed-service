package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordSchemaValidatorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final RecordSchemaValidator validator = new RecordSchemaValidator(ContractOptions.builder().build());

    @Test
    void matchesEveryExpectedSchemaFailureAndAcceptsOtherParsedPackRecords() throws Exception {
        Map<String, String> expected = new HashMap<>();
        try (BufferedReader reader = resource("/pack/expected/expected_outcomes.csv")) {
            reader.readLine();
            for (String line; (line = reader.readLine()) != null;) {
                String[] columns = line.split(",", -1);
                if (columns.length >= 5 && columns[4].startsWith("SCHEMA_")) {
                    expected.put(columns[0] + "#" + columns[1], columns[4]);
                }
            }
        }
        assertThat(expected).hasSize(10);
        Set<String> seen = new HashSet<>();
        int records = 0;
        EnvelopeParser parser = new EnvelopeParser(ContractOptions.builder().build());
        for (String topic : List.of("sign", "alert", "breach")) {
            try (BufferedReader reader = resource("/pack/kafka/sentinel.feed." + topic + ".jsonl")) {
                for (String line; (line = reader.readLine()) != null;) {
                    ParseOutcome outcome = parser.parse(line.getBytes(StandardCharsets.UTF_8));
                    if (!(outcome instanceof ParseOutcome.Parsed parsed)) {
                        continue;
                    }
                    String model = parsed.header().path("modelCode").asText();
                    String messageId = parsed.header().path("messageId").asText();
                    for (int i = 0; i < parsed.records().size(); i++) {
                        records++;
                        String key = messageId + "#" + i;
                        List<SchemaViolation> violations = validator.validate(model, parsed.records().get(i));
                        if (expected.containsKey(key)) {
                            assertThat(violations).as(key).isNotEmpty();
                            assertThat(violations.get(0).reason()).as(key).isEqualTo(expected.get(key));
                            seen.add(key);
                        } else {
                            assertThat(violations).as(key).isEmpty();
                        }
                    }
                }
            }
        }
        assertThat(records).isEqualTo(1250);
        assertThat(seen).containsExactlyInAnyOrderElementsOf(expected.keySet());
    }

    @Test
    void mapsMissingEnumEmptyLengthAndPatternWithFallbackOverride() throws Exception {
        ObjectNode sign = validSign();
        mandatory(sign).remove("ownerUid");
        assertFirst(sign, "SCHEMA_MISSING:mandatory.ownerUid");
        sign = validSign();
        mandatory(sign).put("region", "XX");
        assertFirst(sign, "SCHEMA_ENUM:mandatory.region");
        sign = validSign();
        common(sign).put("eventKey", "");
        assertFirst(sign, "SCHEMA_EMPTY:common.eventKey");
        common(sign).put("eventKey", "x".repeat(65));
        assertFirst(sign, "SCHEMA_LENGTH:common.eventKey");
        sign = validSign();
        mandatory(sign).put("ownerUid", "x123");
        assertFirst(sign, "SCHEMA_ENUM:mandatory.ownerUid");
        RecordSchemaValidator overridden = new RecordSchemaValidator(ContractOptions.builder()
                .otherKeywordCode(ReasonCode.SCHEMA_LENGTH).build());
        assertThat(overridden.validate("M-SIGN", sign).get(0).reason())
                .isEqualTo("SCHEMA_LENGTH:mandatory.ownerUid");
        mandatory(sign).put("ownerUid", "   ");
        assertFirst(sign, "SCHEMA_EMPTY:mandatory.ownerUid");
        mandatory(sign).putNull("ownerUid");
        assertFirst(sign, "SCHEMA_EMPTY:mandatory.ownerUid");
        mandatory(sign).put("ownerUid", 123);
        assertFirst(sign, "SCHEMA_ENUM:mandatory.ownerUid");

        ObjectNode alert = validAlert();
        mandatory(alert).putArray("subjectIds");
        assertThat(validator.validate("M-ALERT", alert).get(0).reason())
                .isEqualTo("SCHEMA_EMPTY:mandatory.subjectIds");
        mandatory(alert).putArray("subjectIds").add("u12345").add("wrong");
        assertThat(validator.validate("M-ALERT", alert).get(0).reason())
                .isEqualTo("SCHEMA_ENUM:mandatory.subjectIds[1]");
    }

    @Test
    void ordersByBlockThenRequiredAndKeywordSchemaOrder() throws Exception {
        ObjectNode sign = validSign();
        common(sign).put("eventKey", "");
        common(sign).remove("action");
        mandatory(sign).put("region", "wrong");
        mandatory(sign).remove("ownerUid");
        List<String> expected = List.of("SCHEMA_EMPTY:common.eventKey", "SCHEMA_MISSING:common.action",
                "SCHEMA_MISSING:mandatory.ownerUid", "SCHEMA_ENUM:mandatory.region");
        for (int i = 0; i < 100; i++) {
            assertThat(validator.validate("M-SIGN", sign).stream().map(SchemaViolation::reason))
                    .containsExactlyElementsOf(expected);
        }
    }

    @Test
    void handlesNonObjectsMissingBlocksAndUnknownModels() throws Exception {
        ObjectNode sign = validSign();
        sign.put("mandatory", "wrong");
        assertFirst(sign, "SCHEMA_ENUM:mandatory");
        sign.putNull("mandatory");
        assertFirst(sign, "SCHEMA_EMPTY:mandatory");
        sign.remove("mandatory");
        assertFirst(sign, "SCHEMA_MISSING:mandatory");
        sign.put("common", 3);
        assertFirst(sign, "SCHEMA_ENUM:common");
        assertThat(validator.validate("M-SIGN", MAPPER.readTree("[]")).get(0).reason())
                .isEqualTo("SCHEMA_ENUM:record");
        assertThat(validator.validate("M-SIGN", null).get(0).reason()).isEqualTo("SCHEMA_EMPTY:record");
        assertThatThrownBy(() -> validator.validate("wrong", sign))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("wrong");
        assertThatThrownBy(() -> validator.validate(null, sign)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void validatesFormatsOnlyWhenConfiguredAndIgnoresExtra() throws Exception {
        ObjectNode sign = validSign();
        common(sign).put("lastModified", "not-a-date");
        assertFirst(sign, "SCHEMA_ENUM:common.lastModified");
        RecordSchemaValidator relaxed = new RecordSchemaValidator(ContractOptions.builder()
                .validateFormats(false).build());
        assertThat(relaxed.validate("M-SIGN", sign)).isEmpty();
        common(sign).put("lastModified", "2026-11-02T09:00:00Z");
        common(sign).put("comments", "");
        sign.put("extra", "not validated");
        assertThat(validator.validate("M-SIGN", sign)).isEmpty();
        assertThatThrownBy(() -> validator.validate("M-SIGN", sign).add(
                new SchemaViolation("type", "x", "SCHEMA_ENUM")))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void wrongModelReportsMissingFields() throws Exception {
        assertThat(validator.validate("M-SIGN", validAlert()).get(0).reason())
                .isEqualTo("SCHEMA_MISSING:mandatory.controlType");
    }

    @Test
    void followsLocalSchemaReferencesForOrderingAndMapsMaxItems() throws Exception {
        ObjectNode document;
        try (InputStream input = getClass().getResourceAsStream("/contract/sentinel-envelope-v1.0.schema.json")) {
            document = (ObjectNode) MAPPER.readTree(input);
        }
        ObjectNode definitions = (ObjectNode) document.get("$defs");
        definitions.putObject("signAlias").put("$ref", "#/$defs/sign");
        ((ObjectNode) document.get("x-model-mandatory")).put("M-SIGN", "#/$defs/signAlias");
        ((ObjectNode) definitions.path("alert").path("properties").path("subjectIds")).put("maxItems", 1);
        byte[] bytes = MAPPER.writeValueAsBytes(document);
        ClassLoader memory = new ClassLoader(getClass().getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String name) {
                return "record-test.json".equals(name) ? new ByteArrayInputStream(bytes)
                        : super.getResourceAsStream(name);
            }
        };
        RecordSchemaValidator custom = new RecordSchemaValidator(
                ContractOptions.builder().schemaResource("/record-test.json").build(), memory);
        ObjectNode sign = validSign();
        mandatory(sign).remove(List.of("ownerUid", "bookOrGroup"));
        assertThat(custom.validate("M-SIGN", sign).stream().map(SchemaViolation::reason))
                .containsExactly("SCHEMA_MISSING:mandatory.bookOrGroup", "SCHEMA_MISSING:mandatory.ownerUid");
        ObjectNode alert = validAlert();
        mandatory(alert).putArray("subjectIds").add("u12345").add("u54321");
        assertThat(custom.validate("M-ALERT", alert).get(0).reason())
                .isEqualTo("SCHEMA_LENGTH:mandatory.subjectIds");
    }

    private void assertFirst(ObjectNode record, String expected) {
        assertThat(validator.validate("M-SIGN", record).get(0).reason()).isEqualTo(expected);
    }

    private static ObjectNode validSign() throws Exception {
        return (ObjectNode) MAPPER.readTree("""
                {"common":{"eventKey":"key","action":"CREATE","eventDate":"2026-11-02",
                 "status":"OPEN","lastModified":"2026-11-02T09:00:00Z"},
                 "mandatory":{"controlType":"SIGN_OFF","bookOrGroup":"book","businessLine":"RATES",
                 "ownerUid":"u12345","ownerName":"name","region":"EMEA"}}
                """);
    }

    private static ObjectNode validAlert() throws Exception {
        ObjectNode record = validSign();
        record.set("mandatory", MAPPER.readTree("""
                {"alertType":"COMMS","subjectIds":["u12345"],"escalatedTo":"COMPLIANCE",
                 "reviewerUid":"u12345","policyCode":"POL-123"}
                """));
        return record;
    }

    private static ObjectNode common(ObjectNode record) {
        return (ObjectNode) record.get("common");
    }

    private static ObjectNode mandatory(ObjectNode record) {
        return (ObjectNode) record.get("mandatory");
    }

    private static BufferedReader resource(String path) {
        InputStream input = RecordSchemaValidatorTest.class.getResourceAsStream(path);
        assertThat(input).as(path).isNotNull();
        return new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8));
    }
}
