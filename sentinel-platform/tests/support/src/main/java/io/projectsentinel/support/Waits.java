package io.projectsentinel.support;

import java.time.Duration;
import java.util.concurrent.Callable;
import org.awaitility.Awaitility;

public final class Waits {
    private Waits() {}

    public static long timeoutSeconds() {
        return Long.parseLong(System.getProperty("sentinel.wait.timeout", "60"));
    }

    public static void until(Callable<Boolean> condition) {
        Awaitility.await().atMost(Duration.ofSeconds(timeoutSeconds()))
                .pollInterval(Duration.ofMillis(100)).until(condition);
    }
}
