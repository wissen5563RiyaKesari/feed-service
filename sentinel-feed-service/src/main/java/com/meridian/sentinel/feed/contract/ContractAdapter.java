package com.meridian.sentinel.feed.contract;

import java.util.List;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.SchemaViolation;

public interface ContractAdapter {
    ParseOutcome parse(byte[] rawEnvelope);

    List<SchemaViolation> validateRecord(String modelCode, JsonNode record);
}
