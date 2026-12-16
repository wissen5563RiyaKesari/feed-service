package io.projectsentinel.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class FixtureLoader {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private FixtureLoader() {}

    public static List<String> lines(Path fixture) throws IOException {
        List<String> lines = new ArrayList<>();
        for (String line : Files.readAllLines(fixture)) {
            if (!line.isBlank()) lines.add(line);
        }
        return lines;
    }

    public static JsonNode parse(String line) {
        try {
            return MAPPER.readTree(line);
        } catch (IOException e) {
            return null;
        }
    }
}
