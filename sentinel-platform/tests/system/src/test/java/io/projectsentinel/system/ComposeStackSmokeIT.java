package io.projectsentinel.system;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("compose")
class ComposeStackSmokeIT {
    private static boolean portOpen(String host, int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 500);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    void composeServicesReachable() throws Exception {
        assumeTrue(portOpen("127.0.0.1", 9092), "Sentinel compose stack is not up");
        assumeTrue(portOpen("127.0.0.1", 8025), "Mailpit compose stack is not up");
        assumeTrue(portOpen("127.0.0.1", 1521) || portOpen("127.0.0.1", 5433),
                "Sentinel database compose stack is not up");

        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:8025/api/v1/info")).GET().build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());

        try (Socket smtp = new Socket("127.0.0.1", 1025)) {
            assertTrue(smtp.isConnected());
            smtp.getOutputStream().write(("MAIL FROM:<smoke@sentinel.test>\r\n").getBytes(StandardCharsets.UTF_8));
        }

        if (portOpen("127.0.0.1", 1521)) {
            try (Connection connection = DriverManager.getConnection(
                    "jdbc:oracle:thin:@//127.0.0.1:1521/FREEPDB1", "sentinel", "sentinel");
                 Statement statement = connection.createStatement();
                 ResultSet result = statement.executeQuery("SELECT 1 FROM dual")) {
                assertTrue(result.next());
                assertEquals(1, result.getInt(1));
            }
        } else {
            try (Connection connection = DriverManager.getConnection(
                    "jdbc:postgresql://127.0.0.1:5433/sentinel", "sentinel", "sentinel");
                 Statement statement = connection.createStatement();
                 ResultSet result = statement.executeQuery("SELECT 1")) {
                assertTrue(result.next());
                assertEquals(1, result.getInt(1));
            }
        }
    }
}
