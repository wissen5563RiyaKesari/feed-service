package com.meridian.sentinel.feed.retry;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import com.meridian.sentinel.feed.consumer.FeedDelivery;
import org.apache.kafka.common.header.Header;

public record DlqMessage(
        String sourceTopic,
        int sourcePartition,
        long sourceOffset,
        int recordIndex,
        String messageId,
        String reasonCode,
        String failureClass,
        String outcome,
        String caseId,
        String originalKey,
        byte[] rawBytes,
        List<OriginalHeader> originalHeaders) {
    public DlqMessage {
        if (sourceTopic == null || sourceTopic.isBlank() || sourcePartition < 0 || sourceOffset < 0
                || recordIndex < -1 || messageId == null || messageId.isBlank()
                || reasonCode == null || reasonCode.isBlank() || failureClass == null || failureClass.isBlank()
                || outcome == null || outcome.isBlank() || caseId == null || caseId.isBlank()
                || rawBytes == null || originalHeaders == null) {
            throw new IllegalArgumentException("DLQ message requires source coordinates, case, reason and raw bytes.");
        }
        rawBytes = rawBytes.clone();
        originalHeaders = List.copyOf(originalHeaders);
    }

    public static DlqMessage from(FeedDelivery delivery, int recordIndex, String messageId,
            String reasonCode, String failureClass, String outcome, String caseId) {
        Objects.requireNonNull(delivery, "delivery");
        List<OriginalHeader> headers = new ArrayList<>();
        for (Header header : delivery.headers()) {
            headers.add(new OriginalHeader(header.key(), header.value()));
        }
        return new DlqMessage(delivery.topic(), delivery.partition(), delivery.offset(), recordIndex,
                messageId, reasonCode, failureClass, outcome, caseId, delivery.key(), delivery.rawBytes(), headers);
    }

    public String key() {
        return sourceTopic + ":" + sourcePartition + ":" + sourceOffset + ":" + recordIndex;
    }

    @Override
    public byte[] rawBytes() {
        return rawBytes.clone();
    }

    public record OriginalHeader(String name, byte[] value) {
        public OriginalHeader {
            Objects.requireNonNull(name, "name");
            value = value == null ? null : value.clone();
        }

        @Override
        public byte[] value() {
            return value == null ? null : value.clone();
        }
    }
}
