package com.meridian.sentinel.contract;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

final class PackFixtures {
    static final List<String> TOPICS = List.of("sign", "alert", "breach");
    static final List<String> FILES = List.of(
            "contract/sentinel-envelope-v1.0.schema.json", "contract/field_dictionary.csv",
            "contract/validation_rules.csv", "kafka/sentinel.feed.sign.jsonl",
            "kafka/sentinel.feed.alert.jsonl", "kafka/sentinel.feed.breach.jsonl",
            "expected/expected_outcomes.csv");

    private PackFixtures() {
    }

    static InputStream open(String relativePath) throws IOException {
        String root = System.getProperty("sentinel.test.fixture.dir");
        if (root != null) {
            if (root.isBlank()) {
                throw new IllegalArgumentException("sentinel.test.fixture.dir must not be blank");
            }
            return Files.newInputStream(Path.of(root).resolve(relativePath.replace('/', File.separatorChar)));
        }
        return openBundled(relativePath);
    }

    static InputStream openBundled(String relativePath) throws IOException {
        InputStream input = PackFixtures.class.getResourceAsStream("/pack/" + relativePath);
        if (input == null) {
            throw new IOException("Missing pack fixture: " + relativePath);
        }
        return input;
    }

    static BufferedReader lines(String relativePath) throws IOException {
        return new BufferedReader(new InputStreamReader(open(relativePath), StandardCharsets.UTF_8));
    }

    static List<RecordInput> parsedRecords() throws IOException {
        EnvelopeParser parser = new EnvelopeParser(ContractOptions.builder().build());
        List<RecordInput> result = new ArrayList<>();
        for (String topic : TOPICS) {
            try (BufferedReader reader = lines("kafka/sentinel.feed." + topic + ".jsonl")) {
                for (String line; (line = reader.readLine()) != null;) {
                    ParseOutcome outcome = parser.parse(line.getBytes(StandardCharsets.UTF_8));
                    if (outcome instanceof ParseOutcome.Parsed parsed) {
                        String model = parsed.header().path("modelCode").textValue();
                        String message = parsed.header().path("messageId").textValue();
                        for (int i = 0; i < parsed.records().size(); i++) {
                            result.add(new RecordInput(message + "#" + i, model, parsed.records().get(i)));
                        }
                    }
                }
            }
        }
        return result;
    }

    record RecordInput(String key, String model, JsonNode record) {
    }
}
