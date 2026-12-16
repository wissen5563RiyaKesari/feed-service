package com.meridian.sentinel.feed.validation;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.SchemaViolation;
import com.meridian.sentinel.feed.contract.ContractAdapter;
import com.meridian.sentinel.feed.store.Rejection;
import org.springframework.stereotype.Component;

@Component
public final class FeedRecordValidator {
    private static final String REJECT_VALIDATION = "REJECT_VALIDATION";

    private final ContractAdapter contractAdapter;

    public FeedRecordValidator(ContractAdapter contractAdapter) {
        this.contractAdapter = Objects.requireNonNull(contractAdapter, "contractAdapter");
    }

    public Result validate(JsonNode header, JsonNode record, Set<String> eventKeys) {
        Objects.requireNonNull(header, "header");
        Objects.requireNonNull(record, "record");
        Objects.requireNonNull(eventKeys, "eventKeys");

        List<SchemaViolation> schemaViolations =
                contractAdapter.validateRecord(header.path("modelCode").asText(), record);
        if (!schemaViolations.isEmpty()) {
            addEventKey(eventKeys, record);
            SchemaViolation violation = schemaViolations.get(0);
            return rejected(violation.reasonCode() + ":" + violation.path());
        }

        String eventKey = record.path("common").path("eventKey").textValue();
        if (!eventKeys.add(eventKey)) {
            return rejected("DUP_KEY_IN_MESSAGE");
        }

        String workflow = header.path("workflowCode").asText();
        JsonNode common = record.path("common");
        JsonNode mandatory = record.path("mandatory");

        if ("PNL_SIGNOFF".equals(workflow)
                && !"SIGN_OFF".equals(mandatory.path("controlType").asText())) {
            return rejected("RULE_SIGN_01");
        }
        if ("TRADE_AMEND".equals(workflow)) {
            String controlType = mandatory.path("controlType").asText();
            if (("CANCEL".equals(controlType) || "AMEND".equals(controlType))
                    && !mandatory.hasNonNull("notionalEur")) {
                return rejected("RULE_SIGN_02");
            }
            BigDecimal notional = decimal(mandatory.path("notionalEur"));
            if (notional != null && notional.signum() < 0) {
                return rejected("RULE_SIGN_03");
            }
        }
        if ("COMMS_ALERT".equals(workflow) && "HR".equals(mandatory.path("escalatedTo").asText())) {
            return rejected("RULE_ALERT_01");
        }
        if ("MANDATE_BREACH".equals(workflow)) {
            BigDecimal breachValue = decimal(mandatory.path("breachValue"));
            BigDecimal limitValue = decimal(mandatory.path("limitValue"));
            if (breachValue != null && limitValue != null && breachValue.compareTo(limitValue) <= 0) {
                return rejected("RULE_BREACH_01");
            }
            if ("RATES".equals(mandatory.path("deskFamily").asText())
                    && !mandatory.hasNonNull("currency")) {
                return rejected("RULE_BREACH_02");
            }
        }

        return new Result(true, null);
    }

    private BigDecimal decimal(JsonNode value) {
        return value != null && value.isNumber() ? value.decimalValue() : null;
    }

    private void addEventKey(Set<String> eventKeys, JsonNode record) {
        JsonNode value = record.path("common").path("eventKey");
        if (value.isTextual() && !value.textValue().isBlank()) {
            eventKeys.add(value.textValue());
        }
    }

    private Result rejected(String reasonCode) {
        return new Result(false,
                new Rejection(Rejection.FailureClass.VALIDATION, reasonCode, REJECT_VALIDATION));
    }

    public record Result(boolean accepted, Rejection rejection) {
        public Result {
            if (accepted == (rejection != null)) {
                throw new IllegalArgumentException("Accepted validation results cannot include a rejection.");
            }
        }

        public String reasonCode() {
            return rejection == null ? null : rejection.reasonCode();
        }
    }
}
