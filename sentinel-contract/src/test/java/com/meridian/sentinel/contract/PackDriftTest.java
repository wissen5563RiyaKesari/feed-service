package com.meridian.sentinel.contract;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class PackDriftTest {
    @Test
    void fixturesAndMainSchemaMatchExternalPackWhenProvided() throws Exception {
        String value = System.getProperty("sentinel.pack.dir");
        assumeTrue(value != null, "sentinel.pack.dir is unset; pack drift check skipped");
        assertThat(value).as("sentinel.pack.dir").isNotBlank();
        Path pack = Path.of(value);
        for (String path : PackFixtures.FILES) {
            try (InputStream expected = Files.newInputStream(pack.resolve(path.replace('/', File.separatorChar)));
                 InputStream actual = PackFixtures.openBundled(path)) {
                assertThat(hash(actual)).as(path).isEqualTo(hash(expected));
            }
        }
        try (InputStream expected = Files.newInputStream(
                pack.resolve("contract").resolve("sentinel-envelope-v1.0.schema.json"));
             InputStream actual = PackDriftTest.class.getResourceAsStream("/contract/sentinel-envelope-v1.0.schema.json")) {
            assertThat(actual).as("main schema resource").isNotNull();
            assertThat(hash(actual)).as("main schema resource").isEqualTo(hash(expected));
        }
        System.out.println("Pack drift: 7 fixtures and main schema match SHA-256");
    }

    private static String hash(InputStream input) throws IOException, NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[8192];
        for (int read; (read = input.read(buffer)) != -1;) {
            digest.update(buffer, 0, read);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
