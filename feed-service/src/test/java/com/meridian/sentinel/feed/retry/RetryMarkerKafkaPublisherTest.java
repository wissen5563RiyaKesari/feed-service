package com.meridian.sentinel.feed.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.KafkaConventions;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class RetryMarkerKafkaPublisherTest {
    @Test
    void sendsSerializedMarkerUsingItsStableKeyAndRetryTopic() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        RetryMarkerKafkaPublisher publisher = new RetryMarkerKafkaPublisher(kafkaTemplate, new ObjectMapper());
        RetryMarker marker = new RetryMarker("sentinel.feed.alert", 2, 17L, 3, 5000L);

        publisher.publish(marker);

        var payloadCaptor = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(org.mockito.ArgumentMatchers.eq(KafkaConventions.RETRY_TOPIC),
                org.mockito.ArgumentMatchers.eq("sentinel.feed.alert:2:17:3"), payloadCaptor.capture());
        JsonNode payload = new ObjectMapper().readTree(payloadCaptor.getValue());
        assertThat(payload.path("sourceTopic").asText()).isEqualTo("sentinel.feed.alert");
        assertThat(payload.path("sourcePartition").asInt()).isEqualTo(2);
        assertThat(payload.path("sourceOffset").asLong()).isEqualTo(17L);
        assertThat(payload.path("nextAttempt").asInt()).isEqualTo(3);
        assertThat(payload.path("delayMillis").asLong()).isEqualTo(5000L);
    }

    @Test
    void markerSendFailurePropagatesToKeepSourceDeliveryUnacknowledged() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        CompletableFuture<SendResult<String, String>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(failed);
        RetryMarkerKafkaPublisher publisher = new RetryMarkerKafkaPublisher(kafkaTemplate, new ObjectMapper());

        assertThatThrownBy(() -> publisher.publish(
                new RetryMarker("sentinel.feed.alert", 2, 17L, 3, 5000L)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Retry marker publication failed.")
                .hasCauseInstanceOf(IllegalStateException.class);
    }
}
