package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import javax.sql.DataSource;

import com.meridian.sentinel.feed.store.StoreTransactionAdapter;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

class StoreIntegrationConfigurationTest {
    @Test
    void enablesSameProcessStoreBeansWithTransactionProxy() {
        new ApplicationContextRunner()
                .withUserConfiguration(StoreIntegrationConfiguration.class, StoreTransactionAdapter.class, TestBeans.class)
                .withBean(FeedMetrics.class, () -> new FeedMetrics(new SimpleMeterRegistry()))
                .withPropertyValues("sentinel.feed.store.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(StoreTransactionPort.class);
                    assertThat(AopUtils.isAopProxy(context.getBean(RecordTransactionService.class))).isTrue();
                    assertThat(AopUtils.isAopProxy(context.getBean(StoreTransactionPort.class))).isTrue();
                    assertThat(AopUtils.isAopProxy(context.getBean(
                            com.meridian.sentinel.store.transaction.DlqOutboxDispatcher.class))).isTrue();
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class TestBeans {
        @Bean
        FeedProperties feedProperties() {
            return new FeedProperties();
        }

        @Bean
        KafkaProperties kafkaProperties() {
            return new KafkaProperties();
        }

        @Bean
        JdbcTemplate jdbcTemplate() {
            return mock(JdbcTemplate.class);
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return new DataSourceTransactionManager(mock(DataSource.class));
        }
    }
}
