package io.projectsentinel.support;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.containers.wait.strategy.Wait;

public final class SharedContainers {
    private static final SharedContainers INSTANCE = new SharedContainers();

    private final KafkaContainer kafka;
    private final GenericContainer<?> oracle;
    private final PostgreSQLContainer<?> postgres;
    private final GenericContainer<?> mailpit;

    private SharedContainers() {
        kafka = new KafkaContainer(DockerImageName.parse(Images.kafka()));
        oracle = new GenericContainer<>(DockerImageName.parse(Images.oracle()))
                .withExposedPorts(1521)
                .withEnv("ORACLE_PASSWORD", "sentinel")
                .withEnv("APP_USER", "sentinel")
                .withEnv("APP_USER_PASSWORD", "sentinel")
                .waitingFor(Wait.forLogMessage(".*DATABASE IS READY TO USE!.*", 1)
                        .withStartupTimeout(java.time.Duration.ofMinutes(5)));
        postgres = new PostgreSQLContainer<>(DockerImageName.parse(Images.postgres()))
                .withDatabaseName("sentinel").withUsername("sentinel").withPassword("sentinel");
        mailpit = new GenericContainer<>(DockerImageName.parse(Images.mailpit()))
                .withExposedPorts(8025, 1025);
    }

    public static KafkaContainer kafka() {
        KafkaContainer container = INSTANCE.kafka;
        if (!container.isRunning()) container.start();
        return container;
    }

    public static GenericContainer<?> oracle() {
        GenericContainer<?> container = INSTANCE.oracle;
        if (!container.isRunning()) container.start();
        return container;
    }

    public static PostgreSQLContainer<?> postgres() {
        PostgreSQLContainer<?> container = INSTANCE.postgres;
        if (!container.isRunning()) container.start();
        return container;
    }

    public static GenericContainer<?> mailpit() {
        GenericContainer<?> container = INSTANCE.mailpit;
        if (!container.isRunning()) container.start();
        return container;
    }
}
