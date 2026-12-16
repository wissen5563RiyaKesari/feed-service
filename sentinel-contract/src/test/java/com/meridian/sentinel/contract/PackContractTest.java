package com.meridian.sentinel.contract;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class PackContractTest {
    private static final TypeReference<Map<String, String>> CSV_ROW = new TypeReference<>() {};
    private final EnvelopeParser parser = new EnvelopeParser(ContractOptions.builder().build());
    private final RecordSchemaValidator validator = new RecordSchemaValidator(ContractOptions.builder().build());
    private final ObjectMapper json = ContractJson.mapper();

    @Test
    void matchesPackEnvelopeAndRecordOutcomes() throws Exception {
        List<Map<String, String>> rows;
        try (InputStream input = PackFixtures.open("expected/expected_outcomes.csv")) {
            rows = readCsv(input);
        }
        assertThat(rows).hasSize(1205);
        Map<String, String> envelopeExpected = new HashMap<>();
        Map<String, String> recordExpected = new HashMap<>();
        for (Map<String, String> row : rows) {
            assertThat(row.keySet()).contains("messageId", "recordIndex", "outcome", "reasonCode");
            String reason = row.get("reasonCode");
            if ("REJECT_ENVELOPE".equals(row.get("outcome"))) {
                assertThat(envelopeExpected.put(row.get("messageId"), reason)).isNull();
            } else if (reason.startsWith("SCHEMA_")) {
                String key = row.get("messageId") + "#" + row.get("recordIndex");
                assertThat(recordExpected.put(key, reason)).as(key).isNull();
            }
        }
        assertThat(envelopeExpected).containsExactlyInAnyOrderEntriesOf(Map.of(
                "UNPARSEABLE", ReasonCode.ENV_NOT_JSON,
                "LIMITGUARD-20261104-900001", ReasonCode.ENV_INVALID,
                "WATCHTOWER-20261104-900002", ReasonCode.CONTRACT_UNSUPPORTED,
                "LEDGERONE-20261104-900003", ReasonCode.MODEL_WORKFLOW_MISMATCH));
        assertThat(recordExpected).hasSize(10);
        Set<String> seenEnvelopes = new HashSet<>();
        Set<String> seenRecords = new HashSet<>();
        int lines = 0;
        int parseable = 0;
        int rejected = 0;
        int accepted = 0;
        int records = 0;
        int flagged = 0;
        for (String topic : PackFixtures.TOPICS) {
            try (BufferedReader reader = PackFixtures.lines("kafka/sentinel.feed." + topic + ".jsonl")) {
                int lineNumber = 0;
                for (String line; (line = reader.readLine()) != null;) {
                    lines++;
                    lineNumber++;
                    JsonNode raw = null;
                    try {
                        raw = json.readTree(line);
                        parseable++;
                    } catch (JsonProcessingException e) {
                        assertThat(topic + "#" + lineNumber).isEqualTo("alert#18");
                    }
                    ParseOutcome outcome = parser.parse(line.getBytes(StandardCharsets.UTF_8));
                    if (outcome instanceof ParseOutcome.Rejected failure) {
                        rejected++;
                        String id = raw == null ? "UNPARSEABLE" : raw.path("header").path("messageId").asText();
                        assertThat(envelopeExpected).as(id).containsKey(id);
                        assertThat(failure.reasonCode()).as(id).isEqualTo(envelopeExpected.get(id));
                        assertThat(seenEnvelopes.add(id)).as(id).isTrue();
                    } else {
                        accepted++;
                        ParseOutcome.Parsed parsed = (ParseOutcome.Parsed) outcome;
                        String model = parsed.header().path("modelCode").textValue();
                        String id = parsed.header().path("messageId").textValue();
                        for (int i = 0; i < parsed.records().size(); i++) {
                            records++;
                            String key = id + "#" + i;
                            List<SchemaViolation> violations = validator.validate(model, parsed.records().get(i));
                            if (recordExpected.containsKey(key)) {
                                flagged++;
                                assertThat(violations).as(key).isNotEmpty();
                                assertThat(violations.get(0).reason()).as(key).isEqualTo(recordExpected.get(key));
                                seenRecords.add(key);
                            } else {
                                assertThat(violations).as(key).isEmpty();
                            }
                        }
                    }
                }
            }
        }
        System.out.printf("Pack contract: lines=%d parseable=%d rejected=%d parsed=%d records=%d flagged=%d%n",
                lines, parseable, rejected, accepted, records, flagged);
        assertThat(lines).isEqualTo(60);
        assertThat(parseable).isEqualTo(59);
        assertThat(rejected).isEqualTo(4);
        assertThat(accepted).isEqualTo(56);
        assertThat(records).isEqualTo(1250);
        assertThat(flagged).isEqualTo(10);
        assertThat(seenEnvelopes).containsExactlyInAnyOrderElementsOf(envelopeExpected.keySet());
        assertThat(seenRecords).containsExactlyInAnyOrderElementsOf(recordExpected.keySet());
    }

    @Test
    void readsQuotedCsvFieldsAndCrLf() throws Exception {
        String csv = "messageId,recordIndex,outcome,reasonCode\r\n"
                + "\"quoted,id\",1,\"line one\r\nline \"\"two\"\"\",SCHEMA_ENUM:mandatory.region\r\n";
        List<Map<String, String>> rows = readCsv(new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsEntry("messageId", "quoted,id")
                .containsEntry("outcome", "line one\r\nline \"two\"");
    }

    private static List<Map<String, String>> readCsv(InputStream input) throws IOException {
        CsvMapper csv = new CsvMapper();
        try (MappingIterator<Map<String, String>> rows = csv.readerFor(CSV_ROW)
                .with(CsvSchema.emptySchema().withHeader()).readValues(input)) {
            return rows.readAll();
        }
    }
}
