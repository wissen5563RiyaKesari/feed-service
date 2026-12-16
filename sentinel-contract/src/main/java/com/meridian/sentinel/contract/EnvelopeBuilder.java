package com.meridian.sentinel.contract;

import com.meridian.sentinel.contract.model.*;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;

public final class EnvelopeBuilder {
    private final ContractOptions options;
    private final EnvelopeSerializer serializer = new EnvelopeSerializer();
    private final EnvelopeParser parser;
    private final RecordSchemaValidator validator;

    public EnvelopeBuilder(ContractOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        parser = new EnvelopeParser(options);
        validator = new RecordSchemaValidator(options);
    }

    public Envelope build(ModelCode model, WorkflowCode workflow, SourceSystem source, String messageId,
                          OffsetDateTime generatedAt, LocalDate businessDate, List<EnvelopeRecord> records) {
        Objects.requireNonNull(records, "records");
        return build(new Header(model, workflow, source, messageId, generatedAt, businessDate,
                options.supportedVersion(), records.size()), records);
    }

    public Envelope build(Header header, List<EnvelopeRecord> records) {
        Objects.requireNonNull(header, "header");
        Objects.requireNonNull(records, "records");
        if (records.isEmpty() || header.recordCount() != records.size()) {
            throw new IllegalArgumentException("Header count must match the non-empty record list");
        }
        if (!options.supportedVersion().equals(header.contractVersion())) {
            throw new IllegalArgumentException("Header contract version must match configured version");
        }
        for (EnvelopeRecord record : records) {
            Objects.requireNonNull(record, "record");
            boolean correctModel = switch (Objects.requireNonNull(header.modelCode(), "modelCode")) {
                case SIGN -> record.mandatory() instanceof SignMandatory;
                case ALERT -> record.mandatory() instanceof AlertMandatory;
                case BREACH -> record.mandatory() instanceof BreachMandatory;
            };
            if (!correctModel) {
                throw new IllegalArgumentException("Record mandatory block does not match model");
            }
        }
        Envelope envelope = new Envelope(header, records);
        ParseOutcome outcome = parser.parse(serializer.toBytes(envelope));
        if (outcome instanceof ParseOutcome.Rejected rejected) {
            throw new IllegalArgumentException("Invalid envelope: " + rejected.reasonCode() + ": " + rejected.detail());
        }
        ParseOutcome.Parsed parsed = (ParseOutcome.Parsed) outcome;
        String model = KafkaConventions.wireModel(header.modelCode());
        for (var record : parsed.records()) {
            List<SchemaViolation> violations = validator.validate(model, record);
            if (!violations.isEmpty()) {
                throw new IllegalArgumentException("Invalid record: " + violations.get(0).reason());
            }
        }
        return envelope;
    }
}
