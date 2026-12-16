package com.meridian.sentinel.contract.model;

import java.time.LocalDate;
import java.time.OffsetDateTime;

public record Header(ModelCode modelCode, WorkflowCode workflowCode, SourceSystem sourceSystem,
                     String messageId, OffsetDateTime generatedAt, LocalDate businessDate,
                     String contractVersion, int recordCount) {
}
