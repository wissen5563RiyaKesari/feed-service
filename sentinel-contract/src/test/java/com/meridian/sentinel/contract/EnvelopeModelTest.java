package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.model.*;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EnvelopeModelTest {
    private static final ContractOptions OPTIONS = ContractOptions.builder().build();
    private final ObjectMapper mapper = ContractJson.mapper();
    private final EnvelopeParser parser = new EnvelopeParser(OPTIONS);
    private final RecordSchemaValidator validator = new RecordSchemaValidator(OPTIONS);
    private final EnvelopeBinder binder = new EnvelopeBinder(OPTIONS);
    private final EnvelopeSerializer serializer = new EnvelopeSerializer();
    private final EnvelopeBuilder builder = new EnvelopeBuilder(OPTIONS);

    @Test
    void roundTripsAllSchemaValidPackRecordsAndRejectsInvalidRecords() throws Exception {
        int valid = 0;
        int invalid = 0;
        Set<String> workflows = new HashSet<>();
        for (String topic : List.of("sign", "alert", "breach")) {
            try (BufferedReader reader = resource("/pack/kafka/sentinel.feed." + topic + ".jsonl")) {
                for (String line; (line = reader.readLine()) != null;) {
                    ParseOutcome outcome = parser.parse(line.getBytes(StandardCharsets.UTF_8));
                    if (!(outcome instanceof ParseOutcome.Parsed parsed)) {
                        continue;
                    }
                    String model = parsed.header().path("modelCode").textValue();
                    workflows.add(parsed.header().path("workflowCode").textValue());
                    List<JsonNode> good = new ArrayList<>();
                    for (JsonNode record : parsed.records()) {
                        if (validator.validate(model, record).isEmpty()) {
                            good.add(record);
                            valid++;
                        } else {
                            invalid++;
                            ParseOutcome.Parsed oneBad = filtered(parsed, List.of(record));
                            assertThatThrownBy(() -> binder.bind(oneBad, oneBad.records()))
                                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("schema validation");
                        }
                    }
                    if (!good.isEmpty()) {
                        ParseOutcome.Parsed filtered = filtered(parsed, good);
                        Envelope envelope = binder.bind(filtered, filtered.records());
                        assertExactDecimals(filtered, envelope);
                        envelope = builder.build(envelope.header(), envelope.records());
                        byte[] bytes = serializer.toBytes(envelope);
                        ParseOutcome reparsed = parser.parse(bytes);
                        assertThat(reparsed).isInstanceOf(ParseOutcome.Parsed.class);
                        for (JsonNode record : ((ParseOutcome.Parsed) reparsed).records()) {
                            assertThat(validator.validate(model, record)).isEmpty();
                        }
                        assertThat(mapper.readTree(bytes)).isEqualTo(filtered.original());
                    }
                }
            }
        }
        System.out.printf("Phase 4 pack records: valid=%d invalid=%d%n", valid, invalid);
        assertThat(valid).isEqualTo(1240);
        assertThat(invalid).isEqualTo(10);
        assertThat(workflows).containsExactlyInAnyOrder(
                "PNL_SIGNOFF", "TRADE_AMEND", "COMMS_ALERT", "MANDATE_BREACH");
    }

    @Test
    void preservesExactDecimalAndAdditionalSchemaPermittedFields() throws Exception {
        ParseOutcome.Parsed parsed = parse("""
                {"header":{"modelCode":"M-SIGN","workflowCode":"TRADE_AMEND","sourceSystem":"TRADEFIX",
                 "messageId":"m1","generatedAt":"2026-11-02T09:00:00Z","businessDate":"2026-11-02",
                 "contractVersion":"1.0","recordCount":1},
                 "records":[{"common":{"eventKey":"key","action":"CREATE","eventDate":"2026-11-02",
                 "status":"OPEN","lastModified":"2026-11-02T09:00:00Z","other":{"n":0.123456789012345678901}},
                 "mandatory":{"controlType":"AMEND","bookOrGroup":"book","businessLine":"RATES",
                 "ownerUid":"u12345","ownerName":"name","region":"EMEA",
                 "notionalEur":12345678901234567890.12345678901234567890,"optionalOther":null},
                 "extra":{"nested":[0.123456789012345678901,null]},"otherRecordField":true}]}
                """);
        Envelope envelope = binder.bind(parsed, parsed.records());
        SignMandatory sign = (SignMandatory) envelope.records().get(0).mandatory();
        assertThat(sign.notionalEur().toPlainString()).isEqualTo("12345678901234567890.12345678901234567890");
        assertThat(mapper.readTree(serializer.toBytes(envelope))).isEqualTo(parsed.original());
        assertThat(serializer.toBytes(envelope)).isEqualTo(serializer.toBytes(envelope));
        Common original = envelope.records().get(0).common();
        Common conflicting = new Common(original.eventKey(), original.action(), original.eventDate(),
                original.status(), null, original.lastModified(), null, Map.of("comments", mapper.nullNode()));
        Envelope conflictingEnvelope = new Envelope(envelope.header(), List.of(
                new EnvelopeRecord(conflicting, sign, null)));
        assertThatThrownBy(() -> serializer.toBytes(conflictingEnvelope))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("comments");
    }

    @Test
    void builderEnforcesCountModelVersionAndSchemaAndOmitsAbsentOptionals() throws Exception {
        Common common = new Common("key", Action.CREATE, LocalDate.parse("2026-11-02"), "OPEN",
                null, OffsetDateTime.parse("2026-11-02T09:00:00Z"), null);
        SignMandatory sign = new SignMandatory(ControlType.SIGN_OFF, "book", BusinessLine.RATES,
                "u12345", "name", Region.EMEA, null, null);
        EnvelopeRecord record = new EnvelopeRecord(common, sign, Map.of());
        Envelope envelope = builder.build(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF, SourceSystem.LEDGERONE,
                "m", OffsetDateTime.parse("2026-11-02T09:00:00Z"), LocalDate.parse("2026-11-02"), List.of(record));
        String json = new String(serializer.toBytes(envelope), StandardCharsets.UTF_8);
        assertThat(json).doesNotContain("null", "\"priority\"", "\"comments\"", "\"notionalEur\"", "\"currency\"");
        assertThat(json).startsWith("{\"header\":").contains("\"records\":[{\"common\":")
                .contains("},\"mandatory\":");
        assertThat(envelope.header().recordCount()).isEqualTo(1);
        assertThat(envelope.header().contractVersion()).isEqualTo("1.0");
        ParseOutcome.Parsed parsed = parse(json);
        assertThat(validator.validate("M-SIGN", parsed.records().get(0))).isEmpty();
        assertThatThrownBy(() -> builder.build(envelope.header(), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        Header mismatch = new Header(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF, SourceSystem.LEDGERONE, "m",
                envelope.header().generatedAt(), envelope.header().businessDate(), "1.0", 2);
        assertThatThrownBy(() -> builder.build(mismatch, List.of(record)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("count");
        Header wrongModel = new Header(ModelCode.ALERT, WorkflowCode.COMMS_ALERT, SourceSystem.WATCHTOWER, "m",
                envelope.header().generatedAt(), envelope.header().businessDate(), "1.0", 1);
        assertThatThrownBy(() -> builder.build(wrongModel, List.of(record)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("model");
        Header wrongVersion = new Header(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF, SourceSystem.LEDGERONE, "m",
                envelope.header().generatedAt(), envelope.header().businessDate(), "2.0", 1);
        assertThatThrownBy(() -> builder.build(wrongVersion, List.of(record)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("version");
        Common invalid = new Common("", Action.CREATE, common.eventDate(), "OPEN", null, common.lastModified(), null);
        assertThatThrownBy(() -> builder.build(envelope.header(), List.of(new EnvelopeRecord(invalid, sign, null))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SCHEMA_EMPTY:common.eventKey");
        ContractOptions versionTwo = ContractOptions.builder().supportedVersion("2.0").build();
        Envelope configured = new EnvelopeBuilder(versionTwo).build(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF,
                SourceSystem.LEDGERONE, "m", envelope.header().generatedAt(), envelope.header().businessDate(),
                List.of(record));
        assertThat(configured.header().contractVersion()).isEqualTo("2.0");
    }

    @Test
    void binderRejectsInconsistentCountsAndUnbindableExtra() throws Exception {
        ParseOutcome.Parsed parsed = parse("""
                {"header":{"modelCode":"M-SIGN","workflowCode":"PNL_SIGNOFF","sourceSystem":"LEDGERONE",
                 "messageId":"m","generatedAt":"2026-11-02T09:00:00Z","businessDate":"2026-11-02",
                 "contractVersion":"1.0","recordCount":1},"records":[{"common":{"eventKey":"key",
                 "action":"CREATE","eventDate":"2026-11-02","status":"OPEN","lastModified":"2026-11-02T09:00:00Z"},
                 "mandatory":{"controlType":"SIGN_OFF","bookOrGroup":"book","businessLine":"RATES",
                 "ownerUid":"u12345","ownerName":"name","region":"EMEA"},"extra":"anything"}]}
                """);
        assertThatThrownBy(() -> binder.bind(parsed, List.of()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("count");
        assertThatThrownBy(() -> binder.bind(parsed, parsed.records()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("extra");
        assertThat(validator.validate("M-SIGN", parsed.records().get(0))).isEmpty();
    }

    @Test
    void kafkaConventionsUseFirstKeyAndKnownMappings() {
        assertThat(KafkaConventions.topicFor("M-SIGN")).isEqualTo("sentinel.feed.sign");
        assertThat(KafkaConventions.topicFor(ModelCode.ALERT)).isEqualTo("sentinel.feed.alert");
        assertThat(KafkaConventions.topicFor("M-BREACH")).isEqualTo("sentinel.feed.breach");
        assertThat(KafkaConventions.RETRY_TOPIC).isEqualTo("sentinel.feed.retry");
        assertThat(KafkaConventions.DLQ_TOPIC).isEqualTo("sentinel.feed.dlq");
        assertThat(List.of(KafkaConventions.SOURCE_SYSTEM_HEADER, KafkaConventions.CONTRACT_VERSION_HEADER,
                KafkaConventions.REPLAYED_FROM_HEADER)).containsExactly("sourceSystem", "contractVersion", "replayed-from");
        Common common = new Common("first", Action.CREATE, LocalDate.parse("2026-11-02"), "OPEN",
                null, OffsetDateTime.parse("2026-11-02T09:00:00Z"), null);
        SignMandatory sign = new SignMandatory(ControlType.SIGN_OFF, "book", BusinessLine.RATES,
                "u12345", "name", Region.EMEA, null, null);
        Header header = new Header(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF, SourceSystem.LEDGERONE, "m",
                common.lastModified(), common.eventDate(), "1.0", 1);
        Common second = new Common("second", Action.CREATE, common.eventDate(), "OPEN",
                null, common.lastModified(), null);
        Envelope envelope = new Envelope(header, List.of(new EnvelopeRecord(common, sign, null),
                new EnvelopeRecord(second, sign, null)));
        assertThat(KafkaConventions.kafkaKey(envelope)).isEqualTo("first");
        assertThatThrownBy(() -> KafkaConventions.kafkaKey(new Envelope(header, List.of())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KafkaConventions.topicFor("invalid")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> KafkaConventions.topicFor((String) null)).isInstanceOf(IllegalArgumentException.class);
    }

    private ParseOutcome.Parsed filtered(ParseOutcome.Parsed parsed, List<JsonNode> records) throws Exception {
        ObjectNode root = parsed.original().deepCopy();
        ((ObjectNode) root.get("header")).put("recordCount", records.size());
        ArrayNode array = root.putArray("records");
        records.forEach(array::add);
        return parse(mapper.writeValueAsString(root));
    }

    private ParseOutcome.Parsed parse(String json) {
        ParseOutcome result = parser.parse(json.getBytes(StandardCharsets.UTF_8));
        assertThat(result).isInstanceOf(ParseOutcome.Parsed.class);
        return (ParseOutcome.Parsed) result;
    }

    private static void assertExactDecimals(ParseOutcome.Parsed parsed, Envelope envelope) {
        for (int i = 0; i < parsed.records().size(); i++) {
            JsonNode source = parsed.records().get(i).get("mandatory");
            Mandatory actual = envelope.records().get(i).mandatory();
            if (actual instanceof SignMandatory sign && source.has("notionalEur")) {
                assertDecimal(source.get("notionalEur"), sign.notionalEur());
            } else if (actual instanceof BreachMandatory breach) {
                assertDecimal(source.get("breachValue"), breach.breachValue());
                assertDecimal(source.get("limitValue"), breach.limitValue());
            }
        }
    }

    private static void assertDecimal(JsonNode source, BigDecimal actual) {
        assertThat(actual).isEqualByComparingTo(source.decimalValue());
        assertThat(actual.toPlainString()).isEqualTo(source.decimalValue().toPlainString());
    }

    private static BufferedReader resource(String path) {
        InputStream input = EnvelopeModelTest.class.getResourceAsStream(path);
        assertThat(input).as(path).isNotNull();
        return new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8));
    }
}
