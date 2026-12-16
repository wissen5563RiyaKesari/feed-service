package com.meridian.sentinel.contract;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.ExecutionContext;
import com.networknt.schema.format.DateFormat;
import com.networknt.schema.format.DateTimeFormat;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

public final class EnvelopeParser {
    private static final Set<String> ROOT_FIELDS = Set.of("header", "records");
    private static final List<String> HEADER_FIELDS = List.of(
            "modelCode", "workflowCode", "sourceSystem", "messageId", "generatedAt",
            "businessDate", "contractVersion", "recordCount");
    private static final Set<String> SOURCES = Set.of("LEDGERONE", "TRADEFIX", "WATCHTOWER", "LIMITGUARD");
    private static final Map<String, Set<String>> MODEL_WORKFLOWS = Map.of(
            "M-SIGN", Set.of("PNL_SIGNOFF", "TRADE_AMEND"),
            "M-ALERT", Set.of("COMMS_ALERT"),
            "M-BREACH", Set.of("MANDATE_BREACH"));

    private final ContractOptions options;
    private final ObjectMapper mapper;
    private final DateFormat dateFormat = new DateFormat();
    private final DateTimeFormat dateTimeFormat = new DateTimeFormat();

    public EnvelopeParser(ContractOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        var factory = JsonFactory.builder();
        if (options.strictDuplicateJsonKeys()) {
            factory.enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION);
        }
        mapper = ContractJson.mapper(factory.build());
    }

    public ParseOutcome parse(byte[] raw) {
        if (raw == null) {
            return reject(null, ReasonCode.ENV_NOT_JSON, "Payload is null");
        }
        JsonNode root;
        try {
            String json = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(raw)).toString();
            if (json.startsWith("\uFEFF")) {
                json = json.substring(1);
            }
            root = mapper.readTree(json);
        } catch (CharacterCodingException | JsonProcessingException e) {
            return reject(raw, ReasonCode.ENV_NOT_JSON, "Invalid or incomplete UTF-8 JSON");
        }
        if (root == null || root.isMissingNode()) {
            return reject(raw, ReasonCode.ENV_NOT_JSON, "Empty JSON payload");
        }

        String headerError = checkEnvelope(root);
        if (headerError != null) {
            return reject(raw, ReasonCode.ENV_INVALID, headerError);
        }
        JsonNode header = root.get("header");
        if (!options.supportedVersion().equals(header.get("contractVersion").textValue())) {
            return reject(raw, ReasonCode.CONTRACT_UNSUPPORTED, "header.contractVersion");
        }
        String model = header.get("modelCode").textValue();
        String workflow = header.get("workflowCode").textValue();
        Set<String> workflows = MODEL_WORKFLOWS.get(model);
        if (workflows == null || !workflows.contains(workflow)) {
            return reject(raw, ReasonCode.MODEL_WORKFLOW_MISMATCH, "header.modelCode and header.workflowCode");
        }

        List<JsonNode> records = new ArrayList<>();
        root.get("records").forEach(records::add);
        return new ParseOutcome.Parsed(header, records, root);
    }

    private String checkEnvelope(JsonNode root) {
        if (!root.isObject()) {
            return "root must be an object";
        }
        var rootNames = root.fieldNames();
        while (rootNames.hasNext()) {
            String name = rootNames.next();
            if (!ROOT_FIELDS.contains(name)) {
                return "unexpected root field: " + name;
            }
        }
        JsonNode header = root.get("header");
        if (header == null || !header.isObject()) {
            return "header must be an object";
        }
        JsonNode records = root.get("records");
        if (records == null || !records.isArray()) {
            return "records must be an array";
        }
        var names = header.fieldNames();
        while (names.hasNext()) {
            String name = names.next();
            if (!HEADER_FIELDS.contains(name)) {
                return "unexpected header field: " + name;
            }
        }
        for (String name : HEADER_FIELDS) {
            JsonNode value = header.get(name);
            if (value == null || value.isNull()) {
                return "missing header." + name;
            }
            if ("recordCount".equals(name) ? !value.isIntegralNumber() : !value.isTextual()) {
                return "invalid type: header." + name;
            }
        }
        JsonNode count = header.get("recordCount");
        if (count.bigIntegerValue().signum() < 1
                || !count.bigIntegerValue().equals(java.math.BigInteger.valueOf(records.size()))) {
            return "header.recordCount must equal the non-empty records array length";
        }
        String messageId = header.get("messageId").textValue();
        if (messageId.codePointCount(0, messageId.length()) > 100) {
            return "header.messageId exceeds 100 characters";
        }
        if (!SOURCES.contains(header.get("sourceSystem").textValue())) {
            return "invalid header.sourceSystem";
        }
        if (options.validateFormats()) {
            ExecutionContext context = new ExecutionContext();
            if (!dateTimeFormat.matches(context, header.get("generatedAt").textValue())) {
                return "invalid header.generatedAt";
            }
            if (!dateFormat.matches(context, header.get("businessDate").textValue())) {
                return "invalid header.businessDate";
            }
        }
        return null;
    }

    private static ParseOutcome.Rejected reject(byte[] raw, String code, String detail) {
        if (raw == null) {
            return new ParseOutcome.Rejected(code, detail, Optional.empty());
        }
        try {
            String hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw));
            return new ParseOutcome.Rejected(code, detail, Optional.of(hash));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }
}
