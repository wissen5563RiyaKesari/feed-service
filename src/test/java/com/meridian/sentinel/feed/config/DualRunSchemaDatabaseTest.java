package com.meridian.sentinel.feed.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;

import javax.sql.DataSource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.consumer.FeedDelivery;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.store.FeedDlqOutbox;
import com.meridian.sentinel.feed.store.StoreTransactionAdapter;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository;
import com.meridian.sentinel.store.transaction.OutcomeRepository;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.liquibase.LiquibaseAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_TEST_URL", matches = ".+")
class DualRunSchemaDatabaseTest {
    @Test
    void dualRunWritesOnlyItsSchemaAndAcceptsFreshMessageIdReplay() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
            throw new IllegalStateException("Use an approved isolated database and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
        }
        String url = System.getenv("SENTINEL_FEED_TEST_URL");
        String username = System.getenv("SENTINEL_FEED_TEST_USERNAME");
        String password = System.getenv("SENTINEL_FEED_TEST_PASSWORD");
        var setup = new DriverManagerDataSource(url, username, password);
        new JdbcTemplate(setup).execute("CREATE SCHEMA IF NOT EXISTS sentinel_dual");
        migrate(setup, "public");
        migrate(setup, "sentinel_dual");
        var normal = new JdbcTemplate(setup);
        int normalFacts = count(normal, "public", "FACT_FEED_RECORD");
        int normalCases = count(normal, "public", "HOSPITAL_CASE");
        int normalProgress = count(normal, "public", "PROCESSED_MESSAGE");

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class, LiquibaseAutoConfiguration.class))
                .withUserConfiguration(DualRunDataSourceSafetyConfiguration.class)
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withPropertyValues("spring.datasource.url=" + url, "spring.datasource.username=" + username,
                        "spring.datasource.password=" + password, "spring.profiles.active=dual-run",
                        "sentinel.feed.store.enabled=true",
                        "sentinel.feed.dual-run.normal-store-schema=public")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    var dataSource = context.getBean(DataSource.class);
                    var jdbc = new JdbcTemplate(dataSource);
                    var resources = new DefaultResourceLoader();
                    var tx = new DataSourceTransactionManager(dataSource);
                    var properties = new FeedProperties();
                    properties.getDualRun().setEnabled(true);
                    properties.getDualRun().setGroupSuffix(".dual");
                    properties.getArchive().setRoot(Path.of("target", "phase7-dual-archive", UUID.randomUUID().toString()));
                    var archive = new StoreIntegrationConfiguration().archiveWriter(properties);
                    var writer = new FeedRecordWriter(jdbc, resources, archive);
                    var service = proxy(new RecordTransactionService(new MessageProgressStore(jdbc),
                            new WorkflowEngine(jdbc, writer), writer, new OutcomeRepository(jdbc, resources),
                            new HospitalCaseRepository(jdbc, resources)), RecordTransactionService.class, tx);
                    var adapter = proxy(new StoreTransactionAdapter(service, archive, mock(FeedDlqOutbox.class)),
                            StoreTransactionAdapter.class, tx);
                    var options = ContractOptions.builder().build();
                    var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
                    var coordinator = new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class), adapter,
                            new FeedRecordValidator(contract), properties, mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
                    int dualFacts = count(jdbc, "sentinel_dual", "FACT_FEED_RECORD");
                    int dualProgress = count(jdbc, "sentinel_dual", "PROCESSED_MESSAGE");
                    int duplicates = jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG "
                            + "WHERE OUTCOME = 'DUPLICATE_DELIVERY_IGNORED'", Integer.class);
                    var mapper = new ObjectMapper();
                    String fixture = Files.readAllLines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                            StandardCharsets.UTF_8).get(0);
                    ObjectNode envelope = (ObjectNode) mapper.readTree(fixture);
                    String originalId = "PHASE7-" + UUID.randomUUID();
                    String replayId = "PHASE7-" + UUID.randomUUID();
                    ((ObjectNode) envelope.path("header")).put("messageId", originalId);
                    ((ObjectNode) envelope.path("header")).put("recordCount", 1);
                    var records = envelope.putArray("records");
                    records.add(mapper.readTree(fixture).path("records").get(0));
                    coordinator.process(delivery(mapper.writeValueAsBytes(envelope), 0));
                    ((ObjectNode) envelope.path("header")).put("messageId", replayId);
                    coordinator.process(delivery(mapper.writeValueAsBytes(envelope), 1));
                    coordinator.process(delivery(("{invalid-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8), 2));

                    assertThat(count(jdbc, "sentinel_dual", "FACT_FEED_RECORD")).isEqualTo(dualFacts + 2);
                    assertThat(count(jdbc, "sentinel_dual", "PROCESSED_MESSAGE")).isEqualTo(dualProgress + 3);
                    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_TYPE = "
                            + "'DELIVERY_ID' AND IDENTITY_VALUE IN (?, ?)", Integer.class, originalId, replayId))
                            .isEqualTo(2);
                    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG "
                            + "WHERE OUTCOME = 'DUPLICATE_DELIVERY_IGNORED'", Integer.class)).isEqualTo(duplicates);
                    assertThat(properties.getArchive().getRoot().resolve("sentinel.feed.alert.dual")).isDirectory();
                    assertThat(count(normal, "public", "FACT_FEED_RECORD")).isEqualTo(normalFacts);
                    assertThat(count(normal, "public", "HOSPITAL_CASE")).isEqualTo(normalCases);
                    assertThat(count(normal, "public", "PROCESSED_MESSAGE")).isEqualTo(normalProgress);
                });
    }

    private static void migrate(DataSource dataSource, String schema) throws Exception {
        try (var connection = dataSource.getConnection()) {
            connection.setSchema(schema);
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            database.setDefaultSchemaName(schema);
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
    }

    private static FeedDelivery delivery(byte[] raw, long offset) {
        return new FeedDelivery("fixture-key", raw, new RecordHeaders(), "sentinel.feed.alert.dual", 0, offset,
                Instant.parse("2026-11-02T12:00:00Z").toEpochMilli());
    }

    private static int count(JdbcTemplate jdbc, String schema, String table) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + schema + "." + table, Integer.class);
    }

    private static <T> T proxy(T target, Class<T> type, DataSourceTransactionManager manager) {
        var factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(manager, new AnnotationTransactionAttributeSource()));
        return type.cast(factory.getProxy());
    }
}
