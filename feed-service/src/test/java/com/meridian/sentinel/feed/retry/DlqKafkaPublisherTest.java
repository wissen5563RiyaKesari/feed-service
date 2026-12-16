package com.meridian.sentinel.feed.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.KafkaConventions;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.support.SendResult;

class DlqKafkaPublisherTest {
    @Test
    void publishesOriginalBytesAndHeadersWithDeterministicKeyAndSidecar() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaOperations<String, byte[]> kafka = mock(KafkaOperations.class);
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ObjectMapper mapper = new ObjectMapper();
        DlqMessage message = message();

        new DlqKafkaPublisher(kafka, mapper).publish(message);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, byte[]>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        ProducerRecord<String, byte[]> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo(KafkaConventions.DLQ_TOPIC);
        assertThat(sent.key()).isEqualTo("sentinel.feed.alert:2:17:-1");
        assertThat(sent.value()).containsExactly((byte) 0, (byte) 1, (byte) 255);
        assertThat(sent.headers().lastHeader("sourceSystem").value())
                .isEqualTo("WATCHTOWER".getBytes(StandardCharsets.UTF_8));
        var sidecar = mapper.readTree(sent.headers().lastHeader(DlqKafkaPublisher.SIDECAR_HEADER).value());
        assertThat(sidecar.path("caseId").asText()).isEqualTo("case-1");
        assertThat(sidecar.path("reasonCode").asText()).isEqualTo("TRANSIENT_RETRIES_EXHAUSTED");
        assertThat(sidecar.path("sourceOffset").asLong()).isEqualTo(17);
        assertThat(sidecar.path("recordIndex").asInt()).isEqualTo(-1);
        assertThat(sidecar.path("originalKey").asText()).isEqualTo("event-1");
    }

    @Test
    void sendFailurePropagates() {
        @SuppressWarnings("unchecked")
        KafkaOperations<String, byte[]> kafka = mock(KafkaOperations.class);
        CompletableFuture<SendResult<String, byte[]>> failure = new CompletableFuture<>();
        failure.completeExceptionally(new IllegalStateException("broker unavailable"));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failure);

        assertThatThrownBy(() -> new DlqKafkaPublisher(kafka, new ObjectMapper()).publish(message()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("DLQ publication failed.")
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void outboxPayloadRoundTripsOriginalBytesAndHeaders() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        DlqMessage restored = mapper.readValue(mapper.writeValueAsString(message()), DlqMessage.class);

        assertThat(restored.key()).isEqualTo("sentinel.feed.alert:2:17:-1");
        assertThat(restored.rawBytes()).containsExactly((byte) 0, (byte) 1, (byte) 255);
        assertThat(restored.originalHeaders()).hasSize(1);
        assertThat(restored.originalHeaders().get(0).name()).isEqualTo("sourceSystem");
        assertThat(restored.originalHeaders().get(0).value())
                .isEqualTo("WATCHTOWER".getBytes(StandardCharsets.UTF_8));
    }

    private static DlqMessage message() {
        return new DlqMessage("sentinel.feed.alert", 2, 17, -1, "UNPARSEABLE",
                "TRANSIENT_RETRIES_EXHAUSTED", "TRANSIENT", "REJECT_TRANSIENT", "case-1",
                "event-1", new byte[] {0, 1, (byte) 255},
                List.of(new DlqMessage.OriginalHeader("sourceSystem",
                        "WATCHTOWER".getBytes(StandardCharsets.UTF_8))));
    }
}
