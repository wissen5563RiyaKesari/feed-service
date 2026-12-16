package com.meridian.sentinel.contract.model;

import java.util.List;
import java.util.Objects;

public record Envelope(Header header, List<EnvelopeRecord> records) {
    public Envelope {
        Objects.requireNonNull(header, "header");
        records = List.copyOf(records);
    }
}
