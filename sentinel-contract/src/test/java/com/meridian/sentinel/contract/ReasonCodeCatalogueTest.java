package com.meridian.sentinel.contract;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReasonCodeCatalogueTest {
    @Test
    void allPackReasonCodesAndFailureClassesMatch() throws Exception {
        try (InputStream input = getClass().getResourceAsStream("/pack/contract/validation_rules.csv")) {
            assertThat(input).isNotNull();
            List<String> lines = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))
                    .lines().toList();
            assertThat(lines).hasSize(20);
            for (String line : lines.subList(1, lines.size())) {
                verifyRow(line);
            }
        }
    }

    @Test
    void unknownReasonCodeIsReported() {
        String row = "V1,Envelope,all,header,rule,BOGUS,outcome,VALIDATION";
        assertThatThrownBy(() -> verifyRow(row)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BOGUS");
        assertThatThrownBy(() -> FailureClass.of("BOGUS")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BOGUS");
    }

    private static void verifyRow(String line) {
        String[] columns = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
        if (columns.length != 8) {
            throw new IllegalArgumentException("Invalid catalogue row: " + line);
        }
        Optional<FailureClass> expected = columns[7].isBlank()
                ? Optional.empty() : Optional.of(FailureClass.valueOf(columns[7]));
        Arrays.stream(columns[5].split(" / ")).forEach(code -> {
            String base = code.split(":", 2)[0];
            try {
                assertThat(ReasonCode.class.getField(base).get(null)).isEqualTo(base);
            } catch (ReflectiveOperationException e) {
                throw new IllegalArgumentException("Unknown reason code: " + code, e);
            }
            assertThat(FailureClass.of(code)).as(code).isEqualTo(expected);
        });
    }
}
