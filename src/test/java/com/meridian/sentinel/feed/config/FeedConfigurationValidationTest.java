package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;

class FeedConfigurationValidationTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ValidationAutoConfiguration.class))
            .withUserConfiguration(PropertyConfiguration.class);

    @Test
    void rejectsMissingKafkaBootstrapServers() {
        contextRunner.withPropertyValues("spring.kafka.bootstrap-servers=")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("bootstrapServers")
                            .hasStackTraceContaining("must not be blank");
                });
    }

    @Test
    void rejectsNonPositiveRetryAttempts() {
        contextRunner.withPropertyValues(
                "spring.kafka.bootstrap-servers=127.0.0.1:9092",
                "sentinel.feed.retry.max-attempts=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("maxAttempts")
                            .hasStackTraceContaining("must be greater than or equal to 1");
                });
    }

    @Test
    void rejectsNonPositiveRetryBackoffIntervals() {
        contextRunner.withPropertyValues(
                "spring.kafka.bootstrap-servers=127.0.0.1:9092",
                "sentinel.feed.retry.backoff-seconds[0]=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("backoffSeconds")
                            .hasStackTraceContaining("must be greater than 0");
                });
    }

    @Test
    void requiresDualGroupAndSchemaSettings() {
        var dual = contextRunner.withPropertyValues("spring.kafka.bootstrap-servers=127.0.0.1:9092",
                "sentinel.feed.dual-run.enabled=true");
        dual.withPropertyValues("sentinel.feed.dual-run.store-schema=sentinel_dual")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("dual-run.group-suffix is required");
                });
        dual.withPropertyValues("sentinel.feed.dual-run.group-suffix=.dual")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("dual-run.store-schema is required");
                });
        dual.withPropertyValues("sentinel.feed.dual-run.group-suffix=.dual",
                "sentinel.feed.dual-run.store-schema=sentinel_dual")
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void requiresManualAcknowledgmentAndDisabledAutoCommit() {
        var kafka = new ApplicationContextRunner().withUserConfiguration(
                FeedKafkaSafetyConfiguration.class, KafkaPropertyConfiguration.class);
        kafka.withPropertyValues("spring.kafka.consumer.enable-auto-commit=false",
                "spring.kafka.listener.ack-mode=manual").run(context -> assertThat(context).hasNotFailed());
        kafka.withPropertyValues("spring.kafka.consumer.enable-auto-commit=true",
                "spring.kafka.listener.ack-mode=manual").run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("enable.auto.commit must be false");
                });
        kafka.withPropertyValues("spring.kafka.consumer.enable-auto-commit=false",
                "spring.kafka.consumer.properties[enable.auto.commit]=true",
                "spring.kafka.listener.ack-mode=manual").run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("enable.auto.commit must be false");
                });
        kafka.withPropertyValues("spring.kafka.consumer.enable-auto-commit=false",
                "spring.kafka.listener.ack-mode=record").run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("ack-mode must be MANUAL");
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaProperties.class)
    static class KafkaPropertyConfiguration {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({FeedProperties.class, KafkaBootstrapProperties.class})
    static class PropertyConfiguration {
    }
}
