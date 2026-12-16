package com.meridian.sentinel.feed.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collection;
import java.util.List;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.junit.jupiter.api.Test;

class KafkaBrokerProbeTest {
    @Test
    void reusesInjectedAdminClientForEveryProbe() {
        var admin = mock(Admin.class);
        var cluster = mock(DescribeClusterResult.class);
        KafkaFuture<Collection<Node>> nodes =
                KafkaFuture.completedFuture(List.of(new Node(1, "localhost", 9092)));
        when(admin.describeCluster()).thenReturn(cluster);
        when(cluster.nodes()).thenReturn(nodes);
        var probe = new KafkaBrokerProbe(admin, 1);

        assertThat(probe.isAvailable()).isTrue();
        assertThat(probe.isAvailable()).isTrue();
        verify(admin, times(2)).describeCluster();
    }
}
