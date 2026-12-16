package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.ParseOutcome;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.consumer.FeedDelivery;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.store.archive.ArchiveWriter;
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
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_TEST_URL", matches = ".+")
class FeedPackRedeliveryDatabaseTest {
    @Test
    void redeliversEveryCopiedFeedWithoutNewFactsOrCases() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
            throw new IllegalStateException("Use an approved isolated database and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
        }
        var dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_FEED_TEST_URL"),
                System.getenv("SENTINEL_FEED_TEST_USERNAME"), System.getenv("SENTINEL_FEED_TEST_PASSWORD"));
        try (var connection = dataSource.getConnection()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
        var jdbc = new JdbcTemplate(dataSource);
        var resources = new DefaultResourceLoader();
        var transactionManager = new DataSourceTransactionManager(dataSource);
        var properties = new FeedProperties();
        properties.getArchive().setRoot(Path.of("target", "phase7-pack-archive", UUID.randomUUID().toString()));
        var archive = new ArchiveWriter(properties.getArchive().getRoot().toString());
        var writer = new FeedRecordWriter(jdbc, resources, archive);
        var service = proxy(new RecordTransactionService(new MessageProgressStore(jdbc), new WorkflowEngine(jdbc, writer),
                writer, new OutcomeRepository(jdbc, resources), new HospitalCaseRepository(jdbc, resources)),
                RecordTransactionService.class, transactionManager);
        var store = proxy(new StoreTransactionAdapter(service, archive, mock(FeedDlqOutbox.class)),
                StoreTransactionAdapter.class, transactionManager);
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        var coordinator = new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class), store,
                new FeedRecordValidator(contract), properties, mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
        var deliveries = new ArrayList<FeedDelivery>();

        for (String topic : List.of("sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach")) {
            List<String> lines = Files.readAllLines(Path.of("data", "pack", "kafka", topic + ".jsonl"),
                    StandardCharsets.UTF_8);
            for (int offset = 0; offset < lines.size(); offset++) {
                byte[] raw = lines.get(offset).getBytes(StandardCharsets.UTF_8);
                var delivery = new FeedDelivery("fixture-key", raw, new RecordHeaders(), topic, 0, offset,
                        Instant.parse("2026-11-02T12:00:00Z").toEpochMilli());
                coordinator.process(delivery);
                ParseOutcome parsed = contract.parse(raw);
                MessageIdentity identity = parsed instanceof ParseOutcome.Parsed envelope
                        ? MessageIdentity.deliveryId(envelope.header().path("messageId").asText())
                        : MessageIdentity.unparseable(raw);
                assertThat(jdbc.queryForObject("SELECT IS_COMPLETE FROM PROCESSED_MESSAGE "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?", Boolean.class,
                        identity.type().name(), identity.value())).isTrue();
                deliveries.add(delivery);
            }
        }
        assertThat(deliveries).hasSize(60);
        int facts = count(jdbc, "SELECT COUNT(*) FROM FACT_FEED_RECORD");
        int cases = count(jdbc, "SELECT COUNT(*) FROM HOSPITAL_CASE");
        int progress = count(jdbc, "SELECT COUNT(*) FROM PROCESSED_MESSAGE");
        int outcomes = count(jdbc, "SELECT COUNT(*) FROM OUTCOME_LOG");
        int duplicates = count(jdbc, "SELECT COUNT(*) FROM OUTCOME_LOG WHERE OUTCOME = 'DUPLICATE_DELIVERY_IGNORED'");
        assertThat(facts).isPositive();
        assertThat(cases).isPositive();

        for (FeedDelivery delivery : deliveries) {
            coordinator.process(new FeedDelivery(delivery.key(), delivery.rawBytes(), delivery.headers(), delivery.topic(),
                    delivery.partition(), delivery.offset() + 10000, delivery.timestamp()));
        }

        assertThat(count(jdbc, "SELECT COUNT(*) FROM FACT_FEED_RECORD")).isEqualTo(facts);
        assertThat(count(jdbc, "SELECT COUNT(*) FROM HOSPITAL_CASE")).isEqualTo(cases);
        assertThat(count(jdbc, "SELECT COUNT(*) FROM PROCESSED_MESSAGE")).isEqualTo(progress);
        assertThat(count(jdbc, "SELECT COUNT(*) FROM OUTCOME_LOG")).isEqualTo(outcomes + deliveries.size());
        assertThat(count(jdbc, "SELECT COUNT(*) FROM OUTCOME_LOG WHERE OUTCOME = 'DUPLICATE_DELIVERY_IGNORED'"))
                .isEqualTo(duplicates + deliveries.size());
    }

    private static int count(JdbcTemplate jdbc, String query) {
        return jdbc.queryForObject(query, Integer.class);
    }

    private static <T> T proxy(T target, Class<T> type, DataSourceTransactionManager transactionManager) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(transactionManager, new AnnotationTransactionAttributeSource()));
        return type.cast(factory.getProxy());
    }
}
