package io.projectsentinel.support;

import java.util.Locale;

public enum DbProfile {
    ORACLE, POSTGRES;

    public static DbProfile fromSystemProperty() {
        String value = System.getProperty("db", "oracle").trim().toLowerCase(Locale.ROOT);
        if ("postgres".equals(value)) return POSTGRES;
        if ("oracle".equals(value)) return ORACLE;
        throw new IllegalArgumentException("-Ddb must be oracle or postgres, got " + value);
    }
}
