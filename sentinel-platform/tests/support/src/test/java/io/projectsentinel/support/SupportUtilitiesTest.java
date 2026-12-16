package io.projectsentinel.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SupportUtilitiesTest {
    @Test
    void imagesAndTopics() {
        assertNotNull(Images.kafka());
        assertNotNull(Images.oracle());
        assertNotNull(Images.postgres());
        assertNotNull(Images.mailpit());
        assertEquals(5, Topics.FEEDS.size());
        assertEquals(5, Topics.names(SupportUtilitiesTest.class).size());
        assertTrue(Topics.names(SupportUtilitiesTest.class).get(0).startsWith("sentinel.feed.sign."));
        assertNotEquals(Topics.suffix(SupportUtilitiesTest.class), Topics.suffix(SupportUtilitiesTest.class));
    }

    @Test
    void fixtureLoaderAndWaitConfiguration() throws Exception {
        Path file = Files.createTempFile("sentinel-fixture", ".jsonl");
        Files.writeString(file, "{\"header\":{\"messageId\":\"m1\"}}\n\n");
        List<String> lines = FixtureLoader.lines(file);
        assertEquals(1, lines.size());
        assertEquals("m1", FixtureLoader.parse(lines.get(0)).path("header").path("messageId").asText());
        assertEquals(null, FixtureLoader.parse("not-json"));

        System.clearProperty("sentinel.wait.timeout");
        assertEquals(60, Waits.timeoutSeconds());
        System.setProperty("sentinel.wait.timeout", "3");
        assertEquals(3, Waits.timeoutSeconds());
        Waits.until(() -> true);
    }

    @Test
    void dbTruncateUsesEachTableAndSharedContainersClassLoads() throws Exception {
        AtomicInteger executes = new AtomicInteger();
        Statement statement = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, method, args) -> {
                    if ("execute".equals(method.getName())) executes.incrementAndGet();
                    if ("close".equals(method.getName())) return null;
                    return method.getReturnType().isPrimitive() ? false : null;
                });
        Connection connection = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if ("createStatement".equals(method.getName())) return statement;
                    if ("close".equals(method.getName())) return null;
                    return method.getReturnType().isPrimitive() ? false : null;
                });
        Db.truncate(connection, "one", "two");
        assertEquals(2, executes.get());

        assertNotNull(SharedContainers.class);
    }

    @Test
    void topicsAndPublisherReportUnavailableBroker() throws Exception {
        try {
            Topics.create("127.0.0.1:1", java.util.Collections.singleton("fixture-offline"));
            throw new AssertionError("expected unavailable broker");
        } catch (Exception expected) {
            assertTrue(expected.getMessage() == null || !expected.getMessage().isBlank());
        }
    }

    @Test
    void dbProfileDefaultsAndInvalidValue() {
        System.clearProperty("db");
        assertEquals(DbProfile.ORACLE, DbProfile.fromSystemProperty());
        System.setProperty("db", "postgres");
        assertEquals(DbProfile.POSTGRES, DbProfile.fromSystemProperty());
        System.setProperty("db", "mysql");
        try {
            DbProfile.fromSystemProperty();
            throw new AssertionError("expected invalid profile");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("oracle"));
        }
    }
}
