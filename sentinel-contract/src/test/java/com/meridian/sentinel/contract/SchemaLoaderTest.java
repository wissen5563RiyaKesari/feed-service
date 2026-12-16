package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaLoaderTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void compilesCommonAndAllModelSchemasFromDispatch() throws Exception {
        SchemaLoader loader = new SchemaLoader(ContractOptions.builder().build());
        assertThat(loader.mandatorySchemas().keySet()).containsExactlyInAnyOrder("M-SIGN", "M-ALERT", "M-BREACH");
        assertThatThrownBy(() -> loader.mandatorySchemas().clear()).isInstanceOf(UnsupportedOperationException.class);

        JsonNode common = mapper.readTree("""
                {"eventKey":"key","action":"CREATE","eventDate":"2026-11-02",
                 "status":"OPEN","lastModified":"2026-11-02T09:00:00Z"}
                """);
        assertThat(loader.commonSchema().validate(common)).isEmpty();
        assertThat(loader.commonSchema().validate(mapper.readTree("{}"))).isNotEmpty();
        JsonNode sign = mapper.readTree("""
                {"controlType":"SIGN_OFF","bookOrGroup":"book","businessLine":"RATES",
                 "ownerUid":"u12345","ownerName":"name","region":"EMEA"}
                """);
        assertThat(loader.mandatorySchemas().get("M-SIGN").validate(sign)).isEmpty();
        assertThat(loader.mandatorySchemas().get("M-ALERT").validate(sign)).isNotEmpty();
        assertThat(loader.mandatorySchemas().get("M-BREACH").validate(sign)).isNotEmpty();
    }

    @Test
    void readsDispatchFromResourceAndPreservesLocalReferences() throws Exception {
        ObjectNode document = readPackSchema();
        ((ObjectNode) document.get("$defs")).putObject("alertAlias").put("$ref", "#/$defs/alert");
        ((ObjectNode) document.get("x-model-mandatory")).put("M-SIGN", "#/$defs/alertAlias");
        SchemaLoader loader = load(document);
        JsonNode alert = mapper.readTree("""
                {"alertType":"COMMS","subjectIds":["u12345"],"escalatedTo":"COMPLIANCE",
                 "reviewerUid":"u12345","policyCode":"POL-123"}
                """);
        assertThat(loader.mandatorySchemas().get("M-SIGN").validate(alert)).isEmpty();
        assertThat(loader.mandatorySchemas().get("M-SIGN").validate(mapper.readTree("{}"))).isNotEmpty();
    }

    @Test
    void formatAssertionsFollowOptions() throws Exception {
        JsonNode invalidDate = mapper.readTree("""
                {"eventKey":"key","action":"CREATE","eventDate":"bad","status":"OPEN",
                 "lastModified":"2026-11-02T09:00:00Z"}
                """);
        SchemaLoader strict = new SchemaLoader(ContractOptions.builder().build());
        SchemaLoader relaxed = new SchemaLoader(ContractOptions.builder().validateFormats(false).build());
        assertThat(strict.commonSchema().validate(invalidDate)).isNotEmpty();
        assertThat(relaxed.commonSchema().validate(invalidDate)).isEmpty();
    }

    @Test
    void reportsMissingResourceAndDispatch() throws Exception {
        ContractOptions missing = ContractOptions.builder().schemaResource("/missing.json").build();
        assertThatThrownBy(() -> new SchemaLoader(missing))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("/missing.json");
        ObjectNode noDispatch = readPackSchema();
        noDispatch.remove("x-model-mandatory");
        assertThatThrownBy(() -> load(noDispatch)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("x-model-mandatory").hasMessageContaining("memory.json");
        ObjectNode missingModel = readPackSchema();
        ((ObjectNode) missingModel.get("x-model-mandatory")).remove("M-SIGN");
        assertThatThrownBy(() -> load(missingModel)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("M-SIGN");
    }

    @Test
    void rejectsInvalidAndMissingReferences() throws Exception {
        ObjectNode missing = readPackSchema();
        ((ObjectNode) missing.get("x-model-mandatory")).put("M-SIGN", "#/$defs/absent");
        assertThatThrownBy(() -> load(missing)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("#/$defs/absent");
        ObjectNode external = readPackSchema();
        ((ObjectNode) external.get("x-model-mandatory")).put("M-SIGN", "https://example.test/schema");
        assertThatThrownBy(() -> load(external)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("local schema reference");
        ObjectNode nonText = readPackSchema();
        ((ObjectNode) nonText.get("x-model-mandatory")).put("M-SIGN", 5);
        assertThatThrownBy(() -> load(nonText)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("M-SIGN");
    }

    @Test
    void compilationFailureNamesTheResource() throws Exception {
        ObjectNode invalid = readPackSchema();
        invalid.put("$id", "https://bad host/schema");
        assertThatThrownBy(() -> load(invalid)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("/memory.json").hasCauseInstanceOf(com.networknt.schema.JsonSchemaException.class);
    }

    @Test
    void sharedSchemasReturnConsistentResultsAcrossThreads() throws Exception {
        SchemaLoader loader = new SchemaLoader(ContractOptions.builder().build());
        JsonNode invalid = mapper.readTree("{}");
        var expected = loader.commonSchema().validate(invalid).stream().map(Object::toString).sorted().toList();
        var executor = Executors.newFixedThreadPool(4);
        try {
            Callable<java.util.List<String>> validation = () -> loader.commonSchema().validate(invalid).stream()
                    .map(Object::toString).sorted().toList();
            var tasks = IntStream.range(0, 40).mapToObj(i -> validation).toList();
            for (var result : executor.invokeAll(tasks)) {
                assertThat(result.get()).isEqualTo(expected);
            }
        } finally {
            executor.shutdown();
        }
    }

    private ObjectNode readPackSchema() throws Exception {
        try (InputStream input = getClass().getResourceAsStream("/contract/sentinel-envelope-v1.0.schema.json")) {
            return (ObjectNode) mapper.readTree(input);
        }
    }

    private SchemaLoader load(ObjectNode document) throws Exception {
        byte[] bytes = mapper.writeValueAsString(document).getBytes(StandardCharsets.UTF_8);
        ClassLoader memory = new ClassLoader(getClass().getClassLoader()) {
            @Override
            public InputStream getResourceAsStream(String name) {
                return "memory.json".equals(name) ? new ByteArrayInputStream(bytes) : super.getResourceAsStream(name);
            }
        };
        return new SchemaLoader(ContractOptions.builder().schemaResource("/memory.json").build(), memory);
    }
}
