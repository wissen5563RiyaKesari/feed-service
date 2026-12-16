package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;

import com.meridian.sentinel.feed.FeedServiceApplication;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.store.StoreTransactionPort;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(
        classes = FeedServiceApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.kafka.listener.auto-startup=false",
                "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.liquibase.LiquibaseAutoConfiguration"
        })
@ActiveProfiles("dual-run")
class DualRunConfigurationTest {
    @Autowired
    private FeedProperties properties;

    @MockBean
    private FeedEnvelopeHandler feedEnvelopeHandler;

    @MockBean
    private StoreTransactionPort storeTransactionPort;

    @Test
    void enablesIsolatedDualRunSettings() {
        assertThat(properties.getDualRun().isEnabled()).isTrue();
        assertThat(properties.getDualRun().getTopicSuffix()).isEqualTo(".dual");
        assertThat(properties.getDualRun().getGroupSuffix()).isEqualTo(".dual");
        assertThat(properties.getDualRun().getStoreSchema()).isEqualTo("sentinel_dual");
    }
}
