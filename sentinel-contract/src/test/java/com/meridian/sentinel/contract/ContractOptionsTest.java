package com.meridian.sentinel.contract;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ContractOptionsTest {
    @Test
    void loadsDefaultsAndAllowsBuilderOverrides() {
        ContractOptions defaults = ContractOptions.builder().build();
        assertThat(defaults.schemaResource()).isEqualTo("/contract/sentinel-envelope-v1.0.schema.json");
        assertThat(defaults.supportedVersion()).isEqualTo("1.0");
        assertThat(defaults.validateFormats()).isTrue();
        assertThat(defaults.otherKeywordCode()).isEqualTo(ReasonCode.SCHEMA_ENUM);
        assertThat(defaults.strictDuplicateJsonKeys()).isFalse();

        ContractOptions overridden = ContractOptions.builder()
                .schemaResource("/other.json").supportedVersion("2.0").validateFormats(false)
                .otherKeywordCode(ReasonCode.SCHEMA_LENGTH).strictDuplicateJsonKeys(true).build();
        assertThat(overridden.schemaResource()).isEqualTo("/other.json");
        assertThat(overridden.supportedVersion()).isEqualTo("2.0");
        assertThat(overridden.validateFormats()).isFalse();
        assertThat(overridden.otherKeywordCode()).isEqualTo(ReasonCode.SCHEMA_LENGTH);
        assertThat(overridden.strictDuplicateJsonKeys()).isTrue();
    }

    @Test
    void systemPropertiesOverrideDefaultsAndInvalidBooleansFail() {
        String versionKey = "sentinel.contract.supported-version";
        String formatKey = "sentinel.contract.validate-formats";
        String oldVersion = System.getProperty(versionKey);
        String oldFormats = System.getProperty(formatKey);
        try {
            System.setProperty(versionKey, "2.0");
            System.setProperty(formatKey, "false");
            assertThat(ContractOptions.builder().build().supportedVersion()).isEqualTo("2.0");
            assertThat(ContractOptions.builder().build().validateFormats()).isFalse();
            System.setProperty(formatKey, "maybe");
            assertThatThrownBy(ContractOptions::builder).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(formatKey);
        } finally {
            restore(versionKey, oldVersion);
            restore(formatKey, oldFormats);
        }
    }

    @Test
    void rejectsBlankOptionsAndUnknownReasonCodes() {
        assertThatThrownBy(() -> ContractOptions.builder().supportedVersion("  ").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("supported-version");
        assertThatThrownBy(() -> ContractOptions.builder().schemaResource(null).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("schema-resource");
        assertThatThrownBy(() -> ContractOptions.builder().otherKeywordCode("UNKNOWN").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("UNKNOWN");
        assertThatThrownBy(() -> ContractOptions.builder().otherKeywordCode(null).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void restore(String key, String value) {
        if (value == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, value);
        }
    }
}
