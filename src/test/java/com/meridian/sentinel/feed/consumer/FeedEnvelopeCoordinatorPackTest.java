package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.feed.store.ProcessingResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class FeedEnvelopeCoordinatorPackTest {
    private static final Path PACK_ROOT = Path.of("data", "pack", "kafka");

    @Test
    void routesPackMessagesAndPreservesOrderedParsedRecords() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        FeedEnvelopeCoordinator coordinator = coordinator(handler, new FeedStoreStandIn(false));
        ObjectMapper mapper = new ObjectMapper();
        Map<String, Integer> messagesByTopic = new LinkedHashMap<>();
        int jsonRecordArrays = 0;
        int malformedJsonLines = 0;

        for (TopicFixture fixture : List.of(
                new TopicFixture("sentinel.feed.sign", "sentinel.feed.sign.jsonl", 29),
                new TopicFixture("sentinel.feed.alert", "sentinel.feed.alert.jsonl", 18),
                new TopicFixture("sentinel.feed.breach", "sentinel.feed.breach.jsonl", 13))) {
            List<String> lines = Files.readAllLines(PACK_ROOT.resolve(fixture.fileName()), StandardCharsets.UTF_8);
            assertThat(lines).hasSize(fixture.expectedMessages());
            messagesByTopic.put(fixture.topic(), lines.size());

            for (int offset = 0; offset < lines.size(); offset++) {
                String line = lines.get(offset);
                try {
                    JsonNode root = mapper.readTree(line);
                    if (root != null && root.path("records").isArray()) {
                        jsonRecordArrays += root.path("records").size();
                    }
                } catch (JsonProcessingException malformedLine) {
                    malformedJsonLines++;
                }

                ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(fixture.topic(), 0, offset,
                        "fixture-key", line.getBytes(StandardCharsets.UTF_8));
                FeedDelivery delivery = FeedDelivery.from(record);
                coordinator.process(new FeedDelivery(delivery.key(), delivery.rawBytes(), delivery.headers(),
                        delivery.topic(), delivery.partition(), delivery.offset(),
                        java.time.Instant.parse("2026-11-02T12:00:00Z").toEpochMilli()));
            }
        }

        assertThat(messagesByTopic).containsEntry("sentinel.feed.sign", 29)
                .containsEntry("sentinel.feed.alert", 18)
                .containsEntry("sentinel.feed.breach", 13);
        assertThat(jsonRecordArrays).isEqualTo(1257);
        assertThat(malformedJsonLines).isEqualTo(1);
        assertThat(handler.records).hasSize(1250);
        assertThat(handler.rejections).hasSize(4);
        assertThat(handler.rejections).extracting(ParseOutcome.Rejected::reasonCode)
                .containsExactlyInAnyOrder(
                        "MODEL_WORKFLOW_MISMATCH",
                        "CONTRACT_UNSUPPORTED",
                        "ENV_INVALID",
                        "ENV_NOT_JSON");
        assertThat(handler.handledRecords.stream().filter(record -> !record.validation().accepted()))
                .extracting(record -> record.validation().reasonCode())
                .contains("DUP_KEY_IN_MESSAGE", "RULE_SIGN_02", "RULE_SIGN_03", "RULE_ALERT_01",
                        "RULE_BREACH_01", "RULE_BREACH_02");
        assertThat(handler.handledRecords.stream().filter(record -> !record.validation().accepted()))
                .allSatisfy(record -> {
                    assertThat(record.processingResult().outcome()).isEqualTo("REJECT_VALIDATION");
                    assertThat(record.sidecarRequest()).isNotNull();
                    assertThat(record.sidecarRequest().reasonCode()).isEqualTo(record.validation().reasonCode());
                });
        assertThat(actualValidationRejections(handler)).containsExactlyInAnyOrderEntriesOf(expectedValidationRejections());

        handler.recordIndexes.forEach((delivery, indexes) -> {
            assertThat(indexes).containsExactlyElementsOf(
                    java.util.stream.IntStream.range(0, handler.recordCounts.get(delivery)).boxed().toList());
        });
    }

    @Test
    void completedDeliverySkipsValidationAndRecordHandling() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        FeedStoreStandIn store = new FeedStoreStandIn(true);
        FeedEnvelopeCoordinator coordinator = coordinator(handler, store);
        byte[] bytes = Files.readAllLines(
                        PACK_ROOT.resolve("sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8)
                .get(0).getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> first = new ConsumerRecord<>(
                "sentinel.feed.alert", 0, 10L, "fixture-key", bytes);
        ConsumerRecord<String, byte[]> replay = new ConsumerRecord<>(
                "sentinel.feed.alert", 0, 11L, "fixture-key", bytes);

        coordinator.process(FeedDelivery.from(first));
        int recordsAfterFirstDelivery = handler.records.size();
        coordinator.process(FeedDelivery.from(replay));

        assertThat(recordsAfterFirstDelivery).isGreaterThan(0);
        assertThat(handler.records).hasSize(recordsAfterFirstDelivery);
        assertThat(store.callbackCount()).isEqualTo(1);
        assertThat(store.recordOperationCount()).isEqualTo(recordsAfterFirstDelivery);
        assertThat(store.dispatchCount()).isEqualTo(2);
    }

    @Test
    void resumeDoesNotHandleAnAlreadyCompletedRecordAgain() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        FeedStoreStandIn store = new FeedStoreStandIn(false, true);
        FeedEnvelopeCoordinator coordinator = coordinator(handler, store);
        byte[] bytes = Files.readAllLines(
                        PACK_ROOT.resolve("sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8)
                .get(0).getBytes(StandardCharsets.UTF_8);
        coordinator.process(FeedDelivery.from(new ConsumerRecord<>(
                "sentinel.feed.alert", 0, 10L, "fixture-key", bytes)));

        assertThat(store.recordOperationCount()).isGreaterThan(1);
        assertThat(handler.records).hasSize(store.recordOperationCount() - 1);
        assertThat(handler.handledRecords).noneMatch(record -> record.recordIndex() == 0);
    }

    @Test
    void retryExhaustionMapsParsedRecordsToTransientCasesAndStableSidecars() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        FeedStoreStandIn store = new FeedStoreStandIn(false);
        FeedEnvelopeCoordinator coordinator = coordinator(handler, store);
        byte[] bytes = Files.readAllLines(
                        PACK_ROOT.resolve("sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8)
                .get(0).getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> delivery = new ConsumerRecord<>(
                "sentinel.feed.alert", 2, 17L, "fixture-key", bytes);

        coordinator.processTransientFailure(delivery, new IllegalStateException("store unavailable"));

        assertThat(store.recordOperationCount()).isEqualTo(handler.handledRecords.size());
        assertThat(store.stagedDlq()).hasSize(handler.handledRecords.size()).allSatisfy(message -> {
            assertThat(message.failureClass()).isEqualTo("TRANSIENT");
            assertThat(message.outcome()).isEqualTo("REJECT_TRANSIENT");
            assertThat(message.caseId()).isEqualTo("case-1");
            assertThat(message.rawBytes()).containsExactly(bytes);
        });
        assertThat(handler.handledRecords).isNotEmpty().allSatisfy(record -> {
            assertThat(record.processingResult().outcome()).isEqualTo("REJECT_TRANSIENT");
            assertThat(record.processingResult().reasonCode()).isEqualTo("TRANSIENT_RETRIES_EXHAUSTED");
            assertThat(record.sidecarRequest().failureClass())
                    .isEqualTo(com.meridian.sentinel.feed.store.Rejection.FailureClass.TRANSIENT);
            assertThat(record.sidecarRequest().idempotencyKey())
                    .isEqualTo("sentinel.feed.alert:2:17:" + record.recordIndex());
        });
    }

    @Test
    void retryExhaustionPersistsRejectedEnvelopeAsTransient() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        FeedEnvelopeCoordinator coordinator = coordinator(handler, new FeedStoreStandIn(false));
        List<String> lines = Files.readAllLines(
                PACK_ROOT.resolve("sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8);
        byte[] raw = lines.get(lines.size() - 1).getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> malformed = new ConsumerRecord<>("sentinel.feed.alert", 0,
                lines.size() - 1L, java.time.Instant.parse("2026-11-02T12:00:00Z").toEpochMilli(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, 0, raw.length, "fixture-key", raw,
                new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());

        coordinator.processTransientFailure(malformed, new IllegalStateException("store unavailable"));

        assertThat(handler.handledRecords).isEmpty();
        assertThat(handler.rejections).hasSize(1);
        assertThat(handler.envelopeResults).singleElement().satisfies(result -> {
            assertThat(result.outcome()).isEqualTo("REJECT_TRANSIENT");
            assertThat(result.reasonCode()).isEqualTo("TRANSIENT_RETRIES_EXHAUSTED");
        });
    }

    @Test
    void terminalSidecarFailurePropagates() throws IOException {
        RecordingHandler handler = new RecordingHandler();
        handler.processingFailure = new IllegalStateException("DLQ send failed");
        FeedEnvelopeCoordinator coordinator = coordinator(handler, new FeedStoreStandIn(false));
        byte[] bytes = Files.readAllLines(
                        PACK_ROOT.resolve("sentinel.feed.alert.jsonl"), StandardCharsets.UTF_8)
                .get(0).getBytes(StandardCharsets.UTF_8);
        ConsumerRecord<String, byte[]> delivery = new ConsumerRecord<>(
                "sentinel.feed.alert", 2, 17L, "fixture-key", bytes);

        assertThatThrownBy(() -> coordinator.processTransientFailure(
                delivery, new IllegalStateException("store unavailable")))
                .isSameAs(handler.processingFailure);
    }

    private static ContractLibraryAdapter contractAdapter() {
        ContractOptions options = ContractOptions.builder().build();
        return new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
    }

    private static FeedEnvelopeCoordinator coordinator(FeedEnvelopeHandler handler, FeedStoreStandIn store) {
        ContractLibraryAdapter adapter = contractAdapter();
        return new FeedEnvelopeCoordinator(adapter, handler, store, new FeedRecordValidator(adapter),
                new FeedProperties(), mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
    }

    private static Map<String, String> expectedValidationRejections() throws IOException {
        Map<String, String> expected = new LinkedHashMap<>();
        List<String> rows = Files.readAllLines(
                Path.of("data", "pack", "expected", "expected_outcomes.csv"), StandardCharsets.UTF_8);
        for (int row = 1; row < rows.size(); row++) {
            String[] fields = rows.get(row).split(",", -1);
            if ("REJECT_VALIDATION".equals(fields[3])) {
                expected.put(fields[0] + ":" + fields[1], fields[4]);
            }
        }
        return expected;
    }

    private static Map<String, String> actualValidationRejections(RecordingHandler handler) {
        Map<String, String> actual = new LinkedHashMap<>();
        for (RecordingHandler.HandledRecord record : handler.handledRecords) {
            if (!record.validation().accepted()) {
                actual.put(record.messageId() + ":" + record.recordIndex(), record.validation().reasonCode());
            }
        }
        return actual;
    }

    private record TopicFixture(String topic, String fileName, int expectedMessages) {
    }

    private static final class RecordingHandler implements FeedEnvelopeHandler {
        private final List<FeedDelivery> records = new ArrayList<>();
        private final List<ParseOutcome.Rejected> rejections = new ArrayList<>();
        private final List<ProcessingResult> envelopeResults = new ArrayList<>();
        private final Map<String, List<Integer>> recordIndexes = new LinkedHashMap<>();
        private final Map<String, Integer> recordCounts = new LinkedHashMap<>();
        private final List<HandledRecord> handledRecords = new ArrayList<>();
        private RuntimeException processingFailure;

        @Override
        public void processRecord(
                FeedDelivery delivery,
                JsonNode header,
                JsonNode record,
                int recordIndex,
                int recordCount,
                FeedRecordValidator.Result validation,
                ProcessingResult processingResult,
                DlqSidecarRequest sidecarRequest) {
            if (processingFailure != null) {
                throw processingFailure;
            }
            String key = delivery.topic() + ":" + delivery.offset();
            records.add(delivery);
            recordIndexes.computeIfAbsent(key, ignored -> new ArrayList<>()).add(recordIndex);
            recordCounts.put(key, recordCount);
            handledRecords.add(new HandledRecord(
                    header.path("messageId").asText(), recordIndex, validation, processingResult, sidecarRequest));
        }

        @Override
        public void processEnvelopeFailure(FeedDelivery delivery, ParseOutcome.Rejected rejection,
                ProcessingResult processingResult) {
            rejections.add(rejection);
            envelopeResults.add(processingResult);
        }

        private record HandledRecord(
                String messageId,
                int recordIndex,
                FeedRecordValidator.Result validation,
                ProcessingResult processingResult,
                DlqSidecarRequest sidecarRequest) {
        }
    }
}
