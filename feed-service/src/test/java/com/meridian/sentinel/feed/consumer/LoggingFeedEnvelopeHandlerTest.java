package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.feed.config.FeedHandlerConfiguration;
import com.meridian.sentinel.feed.store.ProcessingResult;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class LoggingFeedEnvelopeHandlerTest {
    @Test
    void logsCommittedResultsWithoutPayload() {
        Logger logger = (Logger) LoggerFactory.getLogger(LoggingFeedEnvelopeHandler.class);
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        try {
            var handler = new LoggingFeedEnvelopeHandler();
            byte[] raw = "{sensitive-payload".getBytes(StandardCharsets.UTF_8);
            var delivery = new FeedDelivery("key", raw, new RecordHeaders(), "sentinel.feed.alert", 1, 7, 0);
            var header = JsonNodeFactory.instance.objectNode().put("messageId", "message-1");
            var record = JsonNodeFactory.instance.objectNode().put("privateField", "sensitive-payload");
            record.putObject("common").put("eventKey", "event-1");
            handler.processRecord(delivery, header, record, 0, 1, new FeedRecordValidator.Result(true, null),
                    new ProcessingResult(ProcessingResult.ProcessingStatus.APPLIED, "ACCEPTED", null, 1L, null), null);
            var rejected = (ParseOutcome.Rejected) new EnvelopeParser(ContractOptions.builder().build()).parse(raw);
            handler.processEnvelopeFailure(delivery, rejected,
                    new ProcessingResult(ProcessingResult.ProcessingStatus.APPLIED,
                            "REJECT_ENVELOPE", "ENV_NOT_JSON", null, null));

            assertThat(appender.list).hasSize(2).allSatisfy(event ->
                    assertThat(event.getFormattedMessage()).contains("sentinel.feed.alert", "partition=1", "offset=7")
                            .doesNotContain("sensitive-payload"));
            assertThat(appender.list.get(0).getFormattedMessage())
                    .contains("messageId=message-1", "eventKey=event-1", "outcome=ACCEPTED");
            assertThat(appender.list.get(1).getFormattedMessage()).contains("outcome=REJECT_ENVELOPE", "reason=ENV_NOT_JSON");
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void allowsAnExplicitHandlerToReplaceTheDefault() {
        FeedEnvelopeHandler custom = mock(FeedEnvelopeHandler.class);
        new ApplicationContextRunner().withUserConfiguration(FeedHandlerConfiguration.class)
                .withBean(FeedEnvelopeHandler.class, () -> custom)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(FeedEnvelopeHandler.class);
                    assertThat(context.getBean(FeedEnvelopeHandler.class)).isSameAs(custom);
                });
    }
}
