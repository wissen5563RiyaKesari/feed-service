package io.projectsentinel.support;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

public final class Db {
    private Db() {}

    public static void truncate(Connection connection, String... tables) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String table : tables) {
                statement.execute("TRUNCATE TABLE " + table);
            }
        }
    }

    public static Connection postgres() throws SQLException {
        var container = SharedContainers.postgres();
        return DriverManager.getConnection(container.getJdbcUrl(), "sentinel", "sentinel");
    }

    public static Connection oracle() throws SQLException {
        var container = SharedContainers.oracle();
        String url = "jdbc:oracle:thin:@//" + container.getHost() + ":"
                + container.getMappedPort(1521) + "/FREEPDB1";
        return DriverManager.getConnection(url, "sentinel", "sentinel");
    }

    public static Connection profile(DbProfile profile) throws SQLException {
        return profile == DbProfile.POSTGRES ? postgres() : oracle();
    }
}
