package com.meridian.sentinel.feed.contract;

import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.contract.SchemaViolation;

public final class ContractLibraryAdapter implements ContractAdapter {
    private final EnvelopeParser parser;
    private final RecordSchemaValidator schemaValidator;

    public ContractLibraryAdapter(EnvelopeParser parser, RecordSchemaValidator schemaValidator) {
        this.parser = Objects.requireNonNull(parser, "parser");
        this.schemaValidator = Objects.requireNonNull(schemaValidator, "schemaValidator");
    }

    @Override
    public ParseOutcome parse(byte[] rawEnvelope) {
        return parser.parse(rawEnvelope);
    }

    @Override
    public List<SchemaViolation> validateRecord(String modelCode, JsonNode record) {
        return schemaValidator.validate(modelCode, record);
    }
}
