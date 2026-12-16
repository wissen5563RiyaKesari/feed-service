package com.meridian.sentinel.feed.validation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.SchemaViolation;
import com.meridian.sentinel.feed.contract.ContractAdapter;
import com.meridian.sentinel.feed.store.Rejection;
import org.junit.jupiter.api.Test;

class FeedRecordValidatorTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void appliesSchemaThenDuplicateThenSourceRuleChecks() throws IOException {
        ContractAdapter contract = mock(ContractAdapter.class);
        JsonNode header = mapper.readTree("""
                {"modelCode":"M-ALERT","workflowCode":"COMMS_ALERT"}
                """);
        JsonNode duplicateCandidate = mapper.readTree("""
                {"common":{"eventKey":"E-1"},"mandatory":{"escalatedTo":"HR"}}
                """);
        JsonNode sourceRuleCandidate = mapper.readTree("""
                {"common":{"eventKey":"E-2"},"mandatory":{"escalatedTo":"HR"}}
                """);
        when(contract.validateRecord(eq("M-ALERT"), any(JsonNode.class)))
                .thenReturn(List.of(new SchemaViolation("required", "mandatory.subjectIds", "SCHEMA_MISSING")),
                        List.of(), List.of());
        FeedRecordValidator validator = new FeedRecordValidator(contract);
        Set<String> eventKeys = new HashSet<>();

        FeedRecordValidator.Result schemaFailure =
                validator.validate(header, duplicateCandidate, eventKeys);
        FeedRecordValidator.Result duplicateFailure =
                validator.validate(header, duplicateCandidate, eventKeys);
        FeedRecordValidator.Result sourceRuleFailure =
                validator.validate(header, sourceRuleCandidate, eventKeys);

        assertThat(schemaFailure.reasonCode()).isEqualTo("SCHEMA_MISSING:mandatory.subjectIds");
        assertThat(schemaFailure.rejection().outcome()).isEqualTo("REJECT_VALIDATION");
        assertThat(schemaFailure.rejection().failureClass()).isEqualTo(Rejection.FailureClass.VALIDATION);
        assertThat(duplicateFailure.reasonCode()).isEqualTo("DUP_KEY_IN_MESSAGE");
        assertThat(sourceRuleFailure.reasonCode()).isEqualTo("RULE_ALERT_01");
    }
}
