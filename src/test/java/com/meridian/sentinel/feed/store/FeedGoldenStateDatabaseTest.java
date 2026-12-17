package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.consumer.FeedDelivery;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.directory.DirectoryCsvLoader;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository;
import com.meridian.sentinel.store.transaction.OutcomeRepository;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.FileSystemResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_TEST_URL", matches = ".+")
class FeedGoldenStateDatabaseTest {
    @Test
    void comparesInitialStateAndApprovedFeedGoldenSnapshots() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
            throw new IllegalStateException("Use an approved isolated database and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
        }
        String url = System.getenv("SENTINEL_FEED_TEST_URL");
        if (!url.startsWith("jdbc:postgresql:") || url.contains("currentSchema=")) {
            throw new IllegalArgumentException("The golden test requires an isolated PostgreSQL URL without currentSchema.");
        }
        String user = System.getenv("SENTINEL_FEED_TEST_USERNAME");
        String password = System.getenv("SENTINEL_FEED_TEST_PASSWORD");
        String schema = "sentinel_feed_phase8_" + UUID.randomUUID().toString().replace("-", "");
        var root = new DriverManagerDataSource(url, user, password);
        new JdbcTemplate(root).execute("CREATE SCHEMA " + schema);
        var dataSource = new DriverManagerDataSource(url + (url.contains("?") ? "&" : "?")
                + "currentSchema=" + schema, user, password);
        try (var connection = dataSource.getConnection()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
        var jdbc = new JdbcTemplate(dataSource);
        var resources = new DefaultResourceLoader();
        int people = new DirectoryCsvLoader(jdbc, resources, 250, 2)
                .load(new FileSystemResource("data/pack/reference/directory_users.csv"));
        assertThat(people).isEqualTo(400);
        var tx = new DataSourceTransactionManager(dataSource);
        var properties = new FeedProperties();
        properties.getArchive().setRoot(Path.of("target", "phase8-golden-archive", UUID.randomUUID().toString()));
        var archive = new ArchiveWriter(properties.getArchive().getRoot().toString());
        var writer = new FeedRecordWriter(jdbc, resources, archive);
        var service = proxy(new RecordTransactionService(new MessageProgressStore(jdbc), new WorkflowEngine(jdbc, writer),
                writer, new OutcomeRepository(jdbc, resources), new HospitalCaseRepository(jdbc, resources)),
                RecordTransactionService.class, tx);
        var adapter = proxy(new StoreTransactionAdapter(service, archive, mock(FeedDlqOutbox.class)),
                StoreTransactionAdapter.class, tx);
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        var coordinator = new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class), adapter,
                new FeedRecordValidator(contract), properties, new FeedMetrics(new SimpleMeterRegistry()));

        for (String topic : List.of("sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach")) {
            var lines = Files.readAllLines(Path.of("data", "pack", "kafka", topic + ".jsonl"), StandardCharsets.UTF_8);
            for (int offset = 0; offset < lines.size(); offset++) {
                coordinator.process(new FeedDelivery("fixture-key", lines.get(offset).getBytes(StandardCharsets.UTF_8),
                        new RecordHeaders(), topic, 0, offset, Instant.parse("2026-11-02T12:00:00Z").toEpochMilli()));
            }
        }

        Map<String, State> expected = expected();
        Map<String, State> actual = new LinkedHashMap<>();
        jdbc.query("SELECT EVENT_KEY, WORKFLOW_CODE, STATUS, IS_CLOSED, VERSION_NO, LAST_MODIFIED FROM CONTROL_EVENT",
                row -> {
                    State state = new State(row.getString("WORKFLOW_CODE"), row.getString("STATUS"),
                            row.getBoolean("IS_CLOSED"), row.getInt("VERSION_NO"),
                            row.getObject("LAST_MODIFIED", OffsetDateTime.class).toInstant());
                    actual.put(row.getString("EVENT_KEY"), state);
                });
        List<String> differences = new ArrayList<>();
        expected.forEach((key, value) -> {
            if (!value.equals(actual.get(key))) {
                differences.add(key + " expected=" + value + " actual=" + actual.get(key));
            }
        });
        actual.keySet().stream().filter(key -> !expected.containsKey(key))
                .forEach(key -> differences.add(key + " unexpected"));
        assertThat(expected).hasSize(619);
        assertThat(differences.size()).as("Expected 619 exact state rows, got %s; first differences: %s",
                actual.size(), differences.stream().limit(10).toList()).isZero();
        assertThat(actual).hasSize(619);

        List<Outcome> outcomes = jdbc.query(
                "SELECT MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE FROM OUTCOME_LOG",
                (row, index) -> new Outcome(row.getString("MESSAGE_ID"), recordIndex(row.getString("RECORD_INDEX")),
                        emptyIfNull(row.getString("EVENT_KEY")), row.getString("OUTCOME"),
                        emptyIfNull(row.getString("REASON_CODE"))));
        List<Outcome> expectedOutcomes = expectedOutcomes();
        assertThat(expectedOutcomes).hasSize(1205);
        assertThat(outcomes).containsExactlyInAnyOrderElementsOf(expectedOutcomes);
        assertThat(outcomes.stream().filter(outcome -> outcome.messageId().equals("UNPARSEABLE")
                && outcome.recordIndex().equals("*") && outcome.outcome().equals("REJECT_ENVELOPE"))).hasSize(4);

        List<HospitalCase> cases = jdbc.query(
                "SELECT MESSAGE_ID, RECORD_INDEX, EVENT_KEY, FAILURE_CLASS, REASON_CODE FROM HOSPITAL_CASE",
                (row, index) -> new HospitalCase(row.getString("MESSAGE_ID"),
                        recordIndex(row.getString("RECORD_INDEX")), emptyIfNull(row.getString("EVENT_KEY")),
                        row.getString("FAILURE_CLASS"), row.getString("REASON_CODE")));
        List<HospitalCase> expectedCases = expectedCases();
        assertThat(expectedCases).hasSize(33);
        assertThat(cases).containsExactlyInAnyOrderElementsOf(expectedCases);
    }

    private static List<Outcome> expectedOutcomes() throws Exception {
        List<Outcome> result = new ArrayList<>();
        try (var reader = Files.newBufferedReader(
                Path.of("data", "golden", "expected_feed_outcomes.csv"), StandardCharsets.UTF_8);
             CSVParser csv = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            for (var row : csv) {
                result.add(new Outcome(row.get("messageId"), row.get("recordIndex"), row.get("eventKey"),
                        row.get("outcome"), row.get("reasonCode")));
            }
        }
        return result;
    }

    private static List<HospitalCase> expectedCases() throws Exception {
        List<HospitalCase> result = new ArrayList<>();
        try (var reader = Files.newBufferedReader(
                Path.of("data", "golden", "expected_feed_hospital_cases.csv"), StandardCharsets.UTF_8);
             CSVParser csv = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            for (var row : csv) {
                result.add(new HospitalCase(row.get("messageId"), row.get("recordIndex"), row.get("eventKey"),
                        row.get("failureClass"), row.get("reasonCode")));
            }
        }
        return result;
    }

    private static String recordIndex(String value) {
        return Objects.toString(value, "*");
    }

    private static String emptyIfNull(String value) {
        return Objects.toString(value, "");
    }

    private static Map<String, State> expected() throws Exception {
        Map<String, State> result = new LinkedHashMap<>();
        try (var reader = Files.newBufferedReader(
                Path.of("data", "pack", "expected", "expected_final_state_initial.csv"), StandardCharsets.UTF_8);
             CSVParser csv = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get().parse(reader)) {
            for (var row : csv) {
                State state = new State(row.get("workflowCode"), row.get("status"),
                        Boolean.parseBoolean(row.get("closed")), Integer.parseInt(row.get("versions")),
                        Instant.parse(row.get("lastModified")));
                assertThat(result.put(row.get("eventKey"), state)).isNull();
            }
        }
        return result;
    }

    private static <T> T proxy(T target, Class<T> type, DataSourceTransactionManager tx) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(tx, new AnnotationTransactionAttributeSource()));
        return type.cast(factory.getProxy());
    }

    private record State(String workflow, String status, boolean closed, int versions, Instant lastModified) {
    }

    private record Outcome(String messageId, String recordIndex, String eventKey, String outcome, String reasonCode) {
    }

    private record HospitalCase(
            String messageId, String recordIndex, String eventKey, String failureClass, String reasonCode) {
    }
}
