package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.validation.DlqSidecarRequest;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_VOLUME_PATH", matches = ".+")
class FeedVolumeTest {
    @Test
    void processesFiftyThousandGeneratedRecordsThroughStandInWithinTenMinutes() throws Exception {
        var accepted = new AtomicInteger();
        FeedEnvelopeHandler handler = new FeedEnvelopeHandler() {
            @Override
            public void processRecord(FeedDelivery delivery, JsonNode header, JsonNode record, int recordIndex,
                    int recordCount, FeedRecordValidator.Result validation, ProcessingResult result,
                    DlqSidecarRequest sidecar) {
                assertThat(validation.accepted()).isTrue();
                assertThat(result.outcome()).isEqualTo("ACCEPTED");
                accepted.incrementAndGet();
            }

            @Override
            public void processEnvelopeFailure(FeedDelivery delivery, ParseOutcome.Rejected rejection,
                    ProcessingResult result) {
                throw new AssertionError("Generated envelope rejected: " + rejection.reasonCode());
            }
        };
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        var registry = new SimpleMeterRegistry();
        var coordinator = new FeedEnvelopeCoordinator(contract, handler, new FeedStoreStandIn(false),
                new FeedRecordValidator(contract), new FeedProperties(), new FeedMetrics(registry));
        long start = System.nanoTime();
        int messages = 0;
        try (var lines = Files.lines(Path.of(System.getenv("SENTINEL_FEED_VOLUME_PATH")), StandardCharsets.UTF_8)) {
            for (var iterator = lines.iterator(); iterator.hasNext();) {
                byte[] raw = iterator.next().getBytes(StandardCharsets.UTF_8);
                coordinator.process(new FeedDelivery("key", raw, new RecordHeaders(), "sentinel.feed.sign",
                        0, messages++, Instant.parse("2026-11-05T19:00:00Z").toEpochMilli()));
            }
        }
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
        assertThat(messages).isEqualTo(100);
        assertThat(accepted).hasValue(50_000);
        assertThat(registry.get("sentinel.feed.accepted").tag("topic", "sentinel.feed.sign").counter().count())
                .isEqualTo(50_000);
        assertThat(elapsed).isLessThan(Duration.ofMinutes(10));
        System.out.printf("Stand-in volume: %d records in %.3f seconds%n", accepted.get(), elapsed.toNanos() / 1e9);
    }
}
