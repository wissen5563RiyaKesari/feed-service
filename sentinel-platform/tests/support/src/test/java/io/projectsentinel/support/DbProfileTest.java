package io.projectsentinel.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.junit.jupiter.api.Test;

class DbProfileTest {
    @Test
    void defaultsAndSelectsProfile() {
        System.clearProperty("db");
        assertEquals(DbProfile.ORACLE, DbProfile.fromSystemProperty());
        System.setProperty("db", "postgres");
        assertEquals(DbProfile.POSTGRES, DbProfile.fromSystemProperty());
    }

    @Test
    void rejectsUnknownProfile() {
        System.setProperty("db", "mysql");
        assertThrows(IllegalArgumentException.class, DbProfile::fromSystemProperty);
    }
}
