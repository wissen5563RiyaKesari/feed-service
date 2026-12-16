package com.meridian.sentinel.contract;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonNodePath;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaException;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.PathType;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;

import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

public final class SchemaLoader {
    private static final Set<String> REQUIRED_MODELS = Set.of("M-SIGN", "M-ALERT", "M-BREACH");
    private final JsonSchema commonSchema;
    private final Map<String, JsonSchema> mandatorySchemas;

    public SchemaLoader(ContractOptions options) {
        this(options, SchemaLoader.class.getClassLoader());
    }

    SchemaLoader(ContractOptions options, ClassLoader classLoader) {
        String resource = options.schemaResource();
        String resourceName = resource.startsWith("/") ? resource.substring(1) : resource;
        JsonNode document;
        try (InputStream input = classLoader.getResourceAsStream(resourceName)) {
            if (input == null) {
                throw new IllegalArgumentException("Schema resource not found: " + resource);
            }
            document = new ObjectMapper().readTree(input);
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read schema resource: " + resource, e);
        }
        if (document == null || !document.isObject()) {
            throw new IllegalArgumentException("Schema resource must contain an object: " + resource);
        }
        JsonNode dispatch = document.get("x-model-mandatory");
        if (dispatch == null || !dispatch.isObject()) {
            throw new IllegalArgumentException("Missing x-model-mandatory in " + resource);
        }
        for (String model : REQUIRED_MODELS) {
            if (!dispatch.has(model)) {
                throw new IllegalArgumentException("Missing model " + model + " in " + resource);
            }
        }

        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        SchemaValidatorsConfig config = SchemaValidatorsConfig.builder()
                .formatAssertionsEnabled(options.validateFormats())
                .preloadJsonSchema(true)
                .build();
        try {
            JsonSchema root = factory.getSchema(SchemaLocation.of("classpath:/"), document, config);
            commonSchema = fragment(root, document, "#/$defs/common", resource);
            Map<String, JsonSchema> schemas = new LinkedHashMap<>();
            dispatch.fields().forEachRemaining(entry -> {
                if (!entry.getValue().isTextual()) {
                    throw new IllegalArgumentException("Invalid schema reference for model " + entry.getKey()
                            + " in " + resource);
                }
                schemas.put(entry.getKey(), fragment(root, document, entry.getValue().textValue(), resource));
            });
            mandatorySchemas = Map.copyOf(schemas);
        } catch (JsonSchemaException e) {
            throw new IllegalArgumentException("Cannot compile schema resource: " + resource, e);
        }
    }

    private static JsonSchema fragment(JsonSchema root, JsonNode document, String reference, String resource) {
        if (!reference.startsWith("#/")) {
            throw new IllegalArgumentException("Expected local schema reference " + reference + " in " + resource);
        }
        JsonPointer pointer;
        try {
            pointer = JsonPointer.compile(reference.substring(1));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid schema reference " + reference + " in " + resource, e);
        }
        if (document.at(pointer).isMissingNode()) {
            throw new IllegalArgumentException("Missing schema reference " + reference + " in " + resource);
        }
        JsonNodePath path = new JsonNodePath(PathType.JSON_POINTER);
        for (JsonPointer part = pointer; !part.matches(); part = part.tail()) {
            path = path.append(part.getMatchingProperty());
        }
        JsonSchema schema = root.getSubSchema(path);
        if (schema == null) {
            throw new IllegalArgumentException("Cannot compile schema reference " + reference + " in " + resource);
        }
        schema.initializeValidators();
        return schema;
    }

    public JsonSchema commonSchema() {
        return commonSchema;
    }

    public Map<String, JsonSchema> mandatorySchemas() {
        return mandatorySchemas;
    }
}
