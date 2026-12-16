package com.meridian.sentinel.contract;

import java.util.Objects;

public record SchemaViolation(String keyword, String path, String reasonCode) {
    public SchemaViolation {
        Objects.requireNonNull(keyword, "keyword");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(reasonCode, "reasonCode");
    }

    public String reason() {
        return reasonCode + ":" + path;
    }
}
