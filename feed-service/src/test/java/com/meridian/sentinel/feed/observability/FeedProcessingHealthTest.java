package com.meridian.sentinel.feed.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import javax.sql.DataSource;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.actuate.health.Status;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

class FeedProcessingHealthTest {
    @Test
    void reportsAssignmentStoreConnectivityAndBlockedRecovery() throws Exception {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainers()).thenReturn(List.of(container));
        when(container.isRunning()).thenReturn(true);
        when(container.getAssignedPartitions()).thenReturn(List.of(new TopicPartition("sentinel.feed.alert", 0)));
        var dataSource = mock(DataSource.class);
        var connection = mock(Connection.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.isValid(2)).thenReturn(true);
        var beans = new DefaultListableBeanFactory();
        beans.registerSingleton("dataSource", dataSource);
        var broker = mock(KafkaBrokerProbe.class);
        when(broker.isAvailable()).thenReturn(true);
        var health = new FeedProcessingHealth(registry, beans.getBeanProvider(DataSource.class), broker, true, 2);

        assertThat(health.health().getStatus()).isEqualTo(Status.UP);
        health.blocked("sentinel.feed.alert", 0);
        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(health.health().getDetails()).containsEntry("processingBlocked", true);
        health.recovered("sentinel.feed.alert", 0);
        assertThat(health.health().getStatus()).isEqualTo(Status.UP);
        when(broker.isAvailable()).thenReturn(false);
        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        when(broker.isAvailable()).thenReturn(true);
        when(container.getAssignedPartitions()).thenReturn(List.of());
        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        when(container.getAssignedPartitions()).thenReturn(List.of(new TopicPartition("sentinel.feed.alert", 0)));
        when(dataSource.getConnection()).thenThrow(new SQLException("private database detail"));
        assertThat(health.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.health().getDetails().toString()).doesNotContain("private database detail");
    }

    @Test
    void reportsHealthyWhenStoreIsDisabledAndListenersAreAssigned() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainers()).thenReturn(List.of(container));
        when(container.isRunning()).thenReturn(true);
        when(container.getAssignedPartitions()).thenReturn(List.of(new TopicPartition("sentinel.feed.alert", 0)));
        var broker = mock(KafkaBrokerProbe.class);
        when(broker.isAvailable()).thenReturn(true);
        var beans = new DefaultListableBeanFactory();
        var health = new FeedProcessingHealth(registry, beans.getBeanProvider(DataSource.class),
                broker, false, 2);

        assertThat(health.health().getStatus()).isEqualTo(Status.UP);
        assertThat(health.health().getDetails()).containsEntry("store", "disabled")
                .containsEntry("broker", "available");
        when(broker.isAvailable()).thenReturn(false);
        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
    }

    @Test
    void doesNotReportHealthyWhenEnabledStoreHasNoDataSource() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainers()).thenReturn(List.of(container));
        when(container.isRunning()).thenReturn(true);
        when(container.getAssignedPartitions()).thenReturn(List.of(new TopicPartition("sentinel.feed.alert", 0)));
        var broker = mock(KafkaBrokerProbe.class);
        when(broker.isAvailable()).thenReturn(true);
        var beans = new DefaultListableBeanFactory();
        var health = new FeedProcessingHealth(registry, beans.getBeanProvider(DataSource.class),
                broker, true, 2);

        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(health.health().getDetails()).containsEntry("store", "unavailable");
    }

    @Test
    void doesNotReportHealthyWithoutListenersWhenStoreIsDisabled() {
        var registry = mock(KafkaListenerEndpointRegistry.class);
        var beans = new DefaultListableBeanFactory();
        var health = new FeedProcessingHealth(registry, beans.getBeanProvider(DataSource.class),
                mock(KafkaBrokerProbe.class), false, 2);
        assertThat(health.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
    }
}
