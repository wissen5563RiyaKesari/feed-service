package com.meridian.sentinel.contract;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.Set;

public record ContractOptions(
        String schemaResource,
        String supportedVersion,
        boolean validateFormats,
        String otherKeywordCode,
        boolean strictDuplicateJsonKeys) {

    private static final String DEFAULTS = "/contract/sentinel-contract.properties";
    private static final String SCHEMA = "sentinel.contract.schema-resource";
    private static final String VERSION = "sentinel.contract.supported-version";
    private static final String FORMATS = "sentinel.contract.validate-formats";
    private static final String OTHER_CODE = "sentinel.contract.other-keyword-code";
    private static final String DUPLICATE_KEYS = "sentinel.contract.strict-duplicate-json-keys";
    private static final Set<String> SCHEMA_CODES = Set.of(
            ReasonCode.SCHEMA_MISSING, ReasonCode.SCHEMA_ENUM, ReasonCode.SCHEMA_EMPTY, ReasonCode.SCHEMA_LENGTH);

    public ContractOptions {
        requireText(schemaResource, SCHEMA);
        requireText(supportedVersion, VERSION);
        if (otherKeywordCode == null || !SCHEMA_CODES.contains(otherKeywordCode)) {
            throw new IllegalArgumentException("Unknown schema reason code: " + otherKeywordCode);
        }
    }

    public static Builder builder() {
        Properties defaults = new Properties();
        try (InputStream input = ContractOptions.class.getResourceAsStream(DEFAULTS)) {
            if (input == null) {
                throw new IllegalStateException("Missing contract defaults: " + DEFAULTS);
            }
            defaults.load(new InputStreamReader(input, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read contract defaults: " + DEFAULTS, e);
        }
        return new Builder()
                .schemaResource(value(defaults, SCHEMA))
                .supportedVersion(value(defaults, VERSION))
                .validateFormats(booleanValue(defaults, FORMATS))
                .otherKeywordCode(value(defaults, OTHER_CODE))
                .strictDuplicateJsonKeys(booleanValue(defaults, DUPLICATE_KEYS));
    }

    private static String value(Properties defaults, String key) {
        String value = System.getProperty(key, defaults.getProperty(key));
        if (value == null) {
            throw new IllegalStateException("Missing contract option: " + key);
        }
        return value;
    }

    private static boolean booleanValue(Properties defaults, String key) {
        String value = value(defaults, key);
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new IllegalArgumentException("Invalid boolean for " + key + ": " + value);
    }

    private static void requireText(String value, String key) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(key + " must not be blank");
        }
    }

    public static final class Builder {
        private String schemaResource;
        private String supportedVersion;
        private boolean validateFormats;
        private String otherKeywordCode;
        private boolean strictDuplicateJsonKeys;

        private Builder() {
        }

        public Builder schemaResource(String value) {
            schemaResource = value;
            return this;
        }

        public Builder supportedVersion(String value) {
            supportedVersion = value;
            return this;
        }

        public Builder validateFormats(boolean value) {
            validateFormats = value;
            return this;
        }

        public Builder otherKeywordCode(String value) {
            otherKeywordCode = value;
            return this;
        }

        public Builder strictDuplicateJsonKeys(boolean value) {
            strictDuplicateJsonKeys = value;
            return this;
        }

        public ContractOptions build() {
            return new ContractOptions(schemaResource, supportedVersion, validateFormats,
                    otherKeywordCode, strictDuplicateJsonKeys);
        }
    }
}
