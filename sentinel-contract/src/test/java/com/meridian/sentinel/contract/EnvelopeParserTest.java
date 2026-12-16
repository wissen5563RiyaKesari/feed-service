package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EnvelopeParserTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final EnvelopeParser parser = new EnvelopeParser(ContractOptions.builder().build());

    @Test
    void acceptsFourModelWorkflowPairsAndReturnsOriginalRecords() throws Exception {
        Map<String, List<String>> pairs = Map.of(
                "M-SIGN", List.of("PNL_SIGNOFF", "TRADE_AMEND"),
                "M-ALERT", List.of("COMMS_ALERT"),
                "M-BREACH", List.of("MANDATE_BREACH"));
        for (var entry : pairs.entrySet()) {
            for (String workflow : entry.getValue()) {
                ObjectNode root = validEnvelope();
                header(root).put("modelCode", entry.getKey()).put("workflowCode", workflow);
                var parsed = (ParseOutcome.Parsed) parser.parse(bytes(root));
                assertThat(parsed.header()).isEqualTo(root.get("header"));
                assertThat(parsed.records()).containsExactly(root.get("records").get(0));
                assertThat(parsed.original()).isEqualTo(root);
                assertThatThrownBy(() -> parsed.records().clear()).isInstanceOf(UnsupportedOperationException.class);
            }
        }
    }

    @Test
    void rejectsEnvelopeShapeBeforeVersionAndPair() throws Exception {
        assertRejected(bytes("[]"), ReasonCode.ENV_INVALID, "root");
        ObjectNode missingHeader = validEnvelope();
        missingHeader.remove("header");
        assertRejected(bytes(missingHeader), ReasonCode.ENV_INVALID, "header");
        ObjectNode missingRecords = validEnvelope();
        missingRecords.remove("records");
        assertRejected(bytes(missingRecords), ReasonCode.ENV_INVALID, "records");
        ObjectNode wrongRecords = validEnvelope();
        wrongRecords.put("records", "not an array");
        assertRejected(bytes(wrongRecords), ReasonCode.ENV_INVALID, "records");
        ObjectNode extraRoot = validEnvelope();
        extraRoot.put("unknown", true);
        assertRejected(bytes(extraRoot), ReasonCode.ENV_INVALID, "unknown");
        ObjectNode extraHeader = validEnvelope();
        header(extraHeader).put("unexpected", true);
        assertRejected(bytes(extraHeader), ReasonCode.ENV_INVALID, "unexpected");
        for (String name : List.of("modelCode", "workflowCode", "sourceSystem", "messageId", "generatedAt",
                "businessDate", "contractVersion", "recordCount")) {
            ObjectNode absent = validEnvelope();
            header(absent).remove(name);
            assertRejected(bytes(absent), ReasonCode.ENV_INVALID, name);
            ObjectNode nullField = validEnvelope();
            header(nullField).putNull(name);
            assertRejected(bytes(nullField), ReasonCode.ENV_INVALID, name);
            ObjectNode wrongType = validEnvelope();
            if (name.equals("recordCount")) {
                header(wrongType).put(name, "1");
            } else {
                header(wrongType).put(name, 1);
            }
            assertRejected(bytes(wrongType), ReasonCode.ENV_INVALID, name);
        }
    }

    @Test
    void checksCountLengthSourcesAndHeaderDates() throws Exception {
        for (int count : List.of(0, -1, 2)) {
            ObjectNode root = validEnvelope();
            header(root).put("recordCount", count);
            assertRejected(bytes(root), ReasonCode.ENV_INVALID, "recordCount");
        }
        ObjectNode huge = validEnvelope();
        header(huge).put("recordCount", new java.math.BigInteger("999999999999999999999999999999999"));
        assertRejected(bytes(huge), ReasonCode.ENV_INVALID, "recordCount");
        ObjectNode decimal = validEnvelope();
        header(decimal).put("recordCount", 1.0);
        assertRejected(bytes(decimal), ReasonCode.ENV_INVALID, "recordCount");
        ObjectNode emptyRecords = validEnvelope();
        emptyRecords.putArray("records");
        header(emptyRecords).put("recordCount", 0);
        assertRejected(bytes(emptyRecords), ReasonCode.ENV_INVALID, "recordCount");
        ObjectNode longId = validEnvelope();
        header(longId).put("messageId", "a".repeat(101));
        assertRejected(bytes(longId), ReasonCode.ENV_INVALID, "messageId");
        ObjectNode unicodeId = validEnvelope();
        header(unicodeId).put("messageId", "\uD83D\uDE00".repeat(100));
        assertThat(parser.parse(bytes(unicodeId))).isInstanceOf(ParseOutcome.Parsed.class);
        header(unicodeId).put("messageId", "\uD83D\uDE00".repeat(101));
        assertRejected(bytes(unicodeId), ReasonCode.ENV_INVALID, "messageId");
        ObjectNode wrongSource = validEnvelope();
        header(wrongSource).put("sourceSystem", "UNKNOWN");
        assertRejected(bytes(wrongSource), ReasonCode.ENV_INVALID, "sourceSystem");
        for (String name : List.of("generatedAt", "businessDate")) {
            ObjectNode invalid = validEnvelope();
            header(invalid).put(name, "bad-date");
            assertRejected(bytes(invalid), ReasonCode.ENV_INVALID, name);
        }
        ObjectNode invalidDates = validEnvelope();
        header(invalidDates).put("generatedAt", "invalid").put("businessDate", "invalid");
        EnvelopeParser relaxed = new EnvelopeParser(ContractOptions.builder().validateFormats(false).build());
        assertThat(relaxed.parse(bytes(invalidDates))).isInstanceOf(ParseOutcome.Parsed.class);
    }

    @Test
    void preservesFirstFailureOrderingAndHonoursConfiguredVersion() throws Exception {
        ObjectNode countAndVersion = validEnvelope();
        header(countAndVersion).put("recordCount", 2).put("contractVersion", "2.0");
        assertRejected(bytes(countAndVersion), ReasonCode.ENV_INVALID, "recordCount");
        ObjectNode versionAndPair = validEnvelope();
        header(versionAndPair).put("contractVersion", "2.0").put("workflowCode", "COMMS_ALERT");
        assertRejected(bytes(versionAndPair), ReasonCode.CONTRACT_UNSUPPORTED, "contractVersion");
        ObjectNode mismatch = validEnvelope();
        header(mismatch).put("workflowCode", "COMMS_ALERT");
        assertRejected(bytes(mismatch), ReasonCode.MODEL_WORKFLOW_MISMATCH, "modelCode");
        header(mismatch).put("modelCode", "UNKNOWN");
        assertRejected(bytes(mismatch), ReasonCode.MODEL_WORKFLOW_MISMATCH, "modelCode");
        EnvelopeParser otherVersion = new EnvelopeParser(ContractOptions.builder().supportedVersion("2.0").build());
        ObjectNode custom = validEnvelope();
        header(custom).put("contractVersion", "2.0");
        assertThat(otherVersion.parse(bytes(custom))).isInstanceOf(ParseOutcome.Parsed.class);
    }

    @Test
    void rejectsDuplicateKeysOnlyWhenConfigured() throws Exception {
        String input = MAPPER.writeValueAsString(validEnvelope()).replace(
                "\"sourceSystem\":\"LEDGERONE\"",
                "\"sourceSystem\":\"LEDGERONE\",\"sourceSystem\":\"LEDGERONE\"");
        assertThat(parser.parse(bytes(input))).isInstanceOf(ParseOutcome.Parsed.class);
        EnvelopeParser strict = new EnvelopeParser(ContractOptions.builder().strictDuplicateJsonKeys(true).build());
        assertThat(strict.parse(bytes(input))).isInstanceOf(ParseOutcome.Rejected.class);
        assertThat(((ParseOutcome.Rejected) strict.parse(bytes(input))).reasonCode()).isEqualTo(ReasonCode.ENV_NOT_JSON);
    }

    @Test
    void acceptsUtf8BomAndRejectsInvalidUtf8InsideJson() throws Exception {
        String input = MAPPER.writeValueAsString(validEnvelope());
        assertThat(parser.parse(bytes("\uFEFF" + input))).isInstanceOf(ParseOutcome.Parsed.class);
        byte[] invalid = bytes(input);
        invalid[input.indexOf("LEDGERONE")] = (byte) 0xc3;
        assertRejected(invalid, ReasonCode.ENV_NOT_JSON, "UTF-8");
    }

    @Test
    void reportsAllFourPackEnvelopeDefectsAndAcceptsOtherMessages() throws Exception {
        Map<String, String> expected = Map.of(
                "LIMITGUARD-20261104-900001", ReasonCode.ENV_INVALID,
                "WATCHTOWER-20261104-900002", ReasonCode.CONTRACT_UNSUPPORTED,
                "LEDGERONE-20261104-900003", ReasonCode.MODEL_WORKFLOW_MISMATCH);
        int lines = 0;
        int parsed = 0;
        int rejected = 0;
        var seen = new java.util.HashSet<String>();
        for (String topic : List.of("sign", "alert", "breach")) {
            String path = "/pack/kafka/sentinel.feed." + topic + ".jsonl";
            try (InputStream input = getClass().getResourceAsStream(path)) {
                assertThat(input).as(path).isNotNull();
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
                    int lineNumber = 0;
                    for (String line; (line = reader.readLine()) != null;) {
                        lineNumber++;
                        lines++;
                        ParseOutcome outcome = parser.parse(bytes(line));
                        if (outcome instanceof ParseOutcome.Rejected failure) {
                            rejected++;
                            if (topic.equals("alert") && lineNumber == 18) {
                                assertThat(failure.reasonCode()).isEqualTo(ReasonCode.ENV_NOT_JSON);
                            } else {
                                String id = MAPPER.readTree(line).get("header").get("messageId").asText();
                                assertThat(expected).containsKey(id);
                                assertThat(seen.add(id)).isTrue();
                                assertThat(failure.reasonCode()).isEqualTo(expected.get(id));
                            }
                        } else {
                            parsed++;
                        }
                    }
                }
            }
        }
        assertThat(lines).isEqualTo(60);
        assertThat(parsed).isEqualTo(56);
        assertThat(rejected).isEqualTo(4);
        assertThat(seen).containsExactlyInAnyOrderElementsOf(expected.keySet());
    }

    @ParameterizedTest
    @MethodSource("hostileInputs")
    void hostileInputsAreRejectedWithoutThrowing(byte[] input) {
        assertThatCode(() -> parser.parse(input)).doesNotThrowAnyException();
        assertThat(parser.parse(input)).isInstanceOf(ParseOutcome.Rejected.class);
        var first = (ParseOutcome.Rejected) parser.parse(input);
        var second = (ParseOutcome.Rejected) parser.parse(input);
        assertThat(first.reasonCode()).isEqualTo(ReasonCode.ENV_NOT_JSON);
        assertThat(first.rawSha256()).isEqualTo(second.rawSha256());
    }

    @Test
    void fingerprintsExactBytesAndDistinguishesNullFromEmpty() {
        var empty = (ParseOutcome.Rejected) parser.parse(new byte[0]);
        var absent = (ParseOutcome.Rejected) parser.parse(null);
        assertThat(empty.rawSha256()).contains(
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assertThat(absent.rawSha256()).isEmpty();
        assertThat(absent.detail()).contains("null");
        assertThat(((ParseOutcome.Rejected) parser.parse(bytes("{"))).rawSha256()).isNotEqualTo(empty.rawSha256());
    }

    private static Stream<byte[]> hostileInputs() {
        byte[] deeplyNested = new byte[1024 * 1024];
        Arrays.fill(deeplyNested, (byte) '[');
        return Stream.of(null, new byte[0], bytes(" "), bytes("{"), deeplyNested,
                new byte[]{(byte) 0xc3, (byte) 0x28}, new byte[]{(byte) 0xef, (byte) 0xbb, (byte) 0xbf},
                new byte[]{0}, bytes("{} {}"), bytes("[1,]"), bytes("\"\\q\""), bytes("{\"a\":"));
    }

    private void assertRejected(byte[] input, String reason, String detail) {
        assertThat(parser.parse(input)).isInstanceOfSatisfying(ParseOutcome.Rejected.class, failure -> {
            assertThat(failure.reasonCode()).isEqualTo(reason);
            assertThat(failure.detail()).contains(detail);
            assertThat(failure.rawSha256()).isPresent();
        });
    }

    private static ObjectNode validEnvelope() throws Exception {
        return (ObjectNode) MAPPER.readTree("""
                {"header":{"modelCode":"M-SIGN","workflowCode":"PNL_SIGNOFF",
                 "sourceSystem":"LEDGERONE","messageId":"m1","generatedAt":"2026-11-02T19:00:00Z",
                 "businessDate":"2026-11-02","contractVersion":"1.0","recordCount":1},
                 "records":[{}]}
                """);
    }

    private static ObjectNode header(ObjectNode root) {
        return (ObjectNode) root.get("header");
    }

    private static byte[] bytes(JsonNode value) throws Exception {
        return MAPPER.writeValueAsBytes(value);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
