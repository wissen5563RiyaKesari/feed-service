package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.model.*;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

class ThroughputTest {
    private final ContractOptions options = ContractOptions.builder().build();
    private final RecordSchemaValidator validator = new RecordSchemaValidator(options);

    @Test
    void eightThreadsProduceTheSameViolationsForEveryPackRecord() throws Exception {
        List<PackFixtures.RecordInput> records = PackFixtures.parsedRecords();
        assertThat(records).hasSize(1250);
        List<List<SchemaViolation>> baseline = records.stream()
                .map(input -> validator.validate(input.model(), input.record())).toList();
        int workers = 8;
        CyclicBarrier barrier = new CyclicBarrier(workers);
        List<Callable<List<IndexedResult>>> tasks = new ArrayList<>();
        for (int worker = 0; worker < workers; worker++) {
            int offset = worker;
            tasks.add(() -> {
                barrier.await();
                List<IndexedResult> output = new ArrayList<>();
                for (int i = offset; i < records.size(); i += workers) {
                    PackFixtures.RecordInput input = records.get(i);
                    output.add(new IndexedResult(i, validator.validate(input.model(), input.record())));
                }
                return output;
            });
        }
        var executor = Executors.newFixedThreadPool(workers);
        int checked = 0;
        try {
            for (var future : executor.invokeAll(tasks)) {
                for (IndexedResult result : future.get()) {
                    assertThat(result.violations()).as(records.get(result.index()).key())
                            .isEqualTo(baseline.get(result.index()));
                    checked++;
                }
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(checked).isEqualTo(1250);
        System.out.printf("Concurrency: workers=%d records=%d identical=true%n", workers, checked);
    }

    @Test
    @Tag("perf")
    void validatesGeneratedRecordsWithinConfiguredTime() {
        int count = positiveInteger("perf.records");
        double limit = positiveDouble("perf.max-seconds");
        Common common = new Common("generated-0", Action.CREATE, LocalDate.parse("2026-11-02"), "OPEN",
                Priority.HIGH, OffsetDateTime.parse("2026-11-02T09:00:00Z"), null);
        SignMandatory sign = new SignMandatory(ControlType.SIGN_OFF, "book", BusinessLine.RATES,
                "u12345", "name", Region.EMEA, null, null);
        Envelope envelope = new EnvelopeBuilder(options).build(ModelCode.SIGN, WorkflowCode.PNL_SIGNOFF,
                SourceSystem.LEDGERONE, "generated", common.lastModified(), common.eventDate(),
                List.of(new EnvelopeRecord(common, sign, Map.of())));
        ParseOutcome outcome = new EnvelopeParser(options).parse(new EnvelopeSerializer().toBytes(envelope));
        assertThat(outcome).isInstanceOf(ParseOutcome.Parsed.class);
        JsonNode template = ((ParseOutcome.Parsed) outcome).records().get(0);
        List<JsonNode> records = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            ObjectNode record = template.deepCopy();
            ((ObjectNode) record.get("common")).put("eventKey", "generated-" + i);
            records.add(record);
        }
        for (int i = 0; i < Math.min(1000, count); i++) {
            assertThat(validator.validate("M-SIGN", records.get(i))).isEmpty();
        }
        long start = System.nanoTime();
        for (int i = 0; i < records.size(); i++) {
            List<SchemaViolation> violations = validator.validate("M-SIGN", records.get(i));
            if (!violations.isEmpty()) {
                throw new AssertionError("Generated record " + i + " failed: " + violations);
            }
        }
        double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
        System.out.printf("Throughput: records=%d seconds=%.3f limit=%.3f cpus=%d%n",
                count, seconds, limit, Runtime.getRuntime().availableProcessors());
        assertThat(seconds).as("validation elapsed seconds").isLessThan(limit);
    }

    private static int positiveInteger(String property) {
        String value = System.getProperty(property);
        if (value == null) {
            throw new IllegalStateException("Missing test property: " + property);
        }
        int parsed = Integer.parseInt(value);
        if (parsed <= 0) {
            throw new IllegalArgumentException(property + " must be positive");
        }
        return parsed;
    }

    private static double positiveDouble(String property) {
        String value = System.getProperty(property);
        if (value == null) {
            throw new IllegalStateException("Missing test property: " + property);
        }
        double parsed = Double.parseDouble(value);
        if (!Double.isFinite(parsed) || parsed <= 0) {
            throw new IllegalArgumentException(property + " must be finite and positive");
        }
        return parsed;
    }

    private record IndexedResult(int index, List<SchemaViolation> violations) {
    }
}
