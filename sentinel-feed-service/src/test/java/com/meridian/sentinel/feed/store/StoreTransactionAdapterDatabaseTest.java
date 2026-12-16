package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.ByteArrayInputStream;
import java.sql.SQLTransientConnectionException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.consumer.FeedTopicListener;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository;
import com.meridian.sentinel.store.transaction.OutcomeRepository;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.kafka.support.Acknowledgment;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_TEST_URL", matches = ".+")
class StoreTransactionAdapterDatabaseTest {
    private JdbcTemplate jdbc;
    private DriverManagerDataSource dataSource;
    private StoreTransactionAdapter adapter;
    private RecordTransactionService service;
    private JsonNode sample;

    @BeforeEach
    void setUp() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_TEST_ALLOW_WRITES"))) {
            throw new IllegalStateException("Use an approved isolated database and set SENTINEL_FEED_TEST_ALLOW_WRITES=true.");
        }
        dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_FEED_TEST_URL"),
                System.getenv("SENTINEL_FEED_TEST_USERNAME"), System.getenv("SENTINEL_FEED_TEST_PASSWORD"));
        jdbc = new JdbcTemplate(dataSource);
        var resources = new DefaultResourceLoader();
        var writer = new FeedRecordWriter(jdbc, resources);
        var target = new RecordTransactionService(new MessageProgressStore(jdbc), new WorkflowEngine(jdbc, writer),
                writer, new OutcomeRepository(jdbc, resources), new HospitalCaseRepository(jdbc, resources));
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()));
        service = (RecordTransactionService) factory.getProxy();
        adapter = transactionalAdapter(service,
                new ArchiveWriter(Path.of("target", "phase5-archive").toString()), mock(FeedDlqOutbox.class));
        try (var lines = Files.lines(Path.of("data", "pack", "kafka", "sentinel.feed.breach.jsonl"),
                StandardCharsets.UTF_8)) {
            sample = new ObjectMapper().readTree(lines.findFirst().orElseThrow());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void extraWriteFailuresControlCommitAndAcknowledgment(boolean fatal) throws Exception {
        String messageId = "FEED-P5-" + UUID.randomUUID();
        AtomicInteger failures = new AtomicInteger();
        JdbcTemplate failingJdbc = new JdbcTemplate(dataSource) {
            @Override
            public int update(String sql, Object[] arguments, int[] types) throws DataAccessException {
                if (sql.toUpperCase(Locale.ROOT).contains("FACT_EXTRA_FIELD")) {
                    failures.incrementAndGet();
                    if (fatal) {
                        throw new DataAccessResourceFailureException("injected connection failure",
                                new SQLTransientConnectionException("connection lost", "08006"));
                    }
                    throw new DataIntegrityViolationException("injected extra-field failure");
                }
                return super.update(sql, arguments, types);
            }
        };
        Path archiveRoot = Path.of("target", "phase5-archive");
        var resources = new DefaultResourceLoader();
        var archiveWriter = new ArchiveWriter(archiveRoot.toString());
        var writer = new FeedRecordWriter(failingJdbc, resources, archiveWriter);
        var service = new RecordTransactionService(new MessageProgressStore(failingJdbc),
                new WorkflowEngine(failingJdbc, writer), writer,
                new OutcomeRepository(failingJdbc, resources), new HospitalCaseRepository(failingJdbc, resources));
        ProxyFactory factory = new ProxyFactory(service);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()));
        var store = transactionalAdapter((RecordTransactionService) factory.getProxy(), archiveWriter,
                mock(FeedDlqOutbox.class));
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        var properties = new FeedProperties();
        properties.getArchive().setRoot(archiveRoot);
        var listener = new FeedTopicListener(new FeedEnvelopeCoordinator(contract,
                mock(FeedEnvelopeHandler.class), store, new FeedRecordValidator(contract), properties,
                mock(com.meridian.sentinel.feed.observability.FeedMetrics.class)),
                mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        doAnswer(invocation -> {
            assertThat(count("FACT_FEED_RECORD", MessageIdentity.deliveryId(messageId))).isEqualTo(1);
            assertThat(count("OUTCOME_LOG", MessageIdentity.deliveryId(messageId))).isEqualTo(1);
            assertThat(count("HOSPITAL_CASE", MessageIdentity.deliveryId(messageId))).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD WHERE IDENTITY_VALUE = ?",
                    Integer.class, messageId)).isEqualTo(1);
            String archivedPath = jdbc.queryForObject("SELECT RAW_FILE_PATH FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?",
                    String.class, messageId);
            assertThat(archivedPath).isNotBlank();
            assertThat(Path.of(archivedPath)).isRegularFile();
            return null;
        }).when(acknowledgment).acknowledge();

        JsonNode envelope;
        try (var lines = Files.lines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                StandardCharsets.UTF_8)) {
            envelope = new ObjectMapper().readTree(lines.findFirst().orElseThrow());
        }
        ObjectNode header = envelope.path("header").deepCopy();
        header.put("messageId", messageId);
        header.put("recordCount", 1);
        ObjectNode record = envelope.path("records").get(0).deepCopy();
        ((ObjectNode) record.path("mandatory")).put("escalatedTo", "HR");
        ((ObjectNode) record.path("extra")).put("phase5Failure", "injected");
        ObjectNode payload = new ObjectMapper().createObjectNode();
        payload.set("header", header);
        payload.putArray("records").add(record);
        byte[] raw = new ObjectMapper().writeValueAsBytes(payload);
        var delivery = new ConsumerRecord<String, byte[]>("sentinel.feed.alert", 0, 0L,
                record.path("common").path("eventKey").asText(), raw);

        if (fatal) {
            assertThatThrownBy(() -> listener.onAlert(delivery, acknowledgment))
                    .isInstanceOf(RecordTransactionService.RecordPersistenceUnavailableException.class);
            verify(acknowledgment, never()).acknowledge();
            assertThat(count("FACT_FEED_RECORD", MessageIdentity.deliveryId(messageId))).isZero();
            assertThat(count("OUTCOME_LOG", MessageIdentity.deliveryId(messageId))).isZero();
            assertThat(count("HOSPITAL_CASE", MessageIdentity.deliveryId(messageId))).isZero();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                    Integer.class, messageId)).isZero();
        } else {
            listener.onAlert(delivery, acknowledgment);
            verify(acknowledgment).acknowledge();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM FACT_EXTRA_FIELD e JOIN FACT_FEED_RECORD f "
                    + "ON e.FACT_KEY = f.FACT_KEY WHERE f.MESSAGE_ID = ?", Integer.class, messageId)).isZero();
        }
        assertThat(failures).hasValue(1);
    }

    @Test
    void commitsRecordsAndSkipsTheCallbackForDuplicateDelivery() {
        MessageIdentity identity = MessageIdentity.deliveryId("FEED-IT-" + UUID.randomUUID());
        RecordInput first = input(identity, 0);
        RecordInput second = input(identity, 1);
        Rejection rejection = rejection();
        AtomicInteger callbacks = new AtomicInteger();

        var result = adapter.processDelivery(identity, 2, operations -> {
            callbacks.incrementAndGet();
            return List.of(operations.processRecord(identity, 2, first, rejection),
                    operations.processRecord(identity, 2, second, rejection));
        });
        var duplicate = adapter.processDelivery(identity, 2, operations -> {
            callbacks.incrementAndGet();
            throw new AssertionError("A completed delivery must skip the callback.");
        });

        assertThat(result.results()).hasSize(2);
        assertThat(duplicate.duplicate()).isTrue();
        assertThat(callbacks).hasValue(1);
        assertThat(count("FACT_FEED_RECORD", identity)).isEqualTo(2);
        assertThat(count("HOSPITAL_CASE", identity)).isEqualTo(2);
        assertThat(count("OUTCOME_LOG", identity)).isEqualTo(3);
    }

    @Test
    void callbackFailureRollsBackEarlierRecordEffects() {
        MessageIdentity identity = MessageIdentity.deliveryId("FEED-IT-" + UUID.randomUUID());
        RecordInput first = input(identity, 0);

        assertThatThrownBy(() -> adapter.processDelivery(identity, 2, operations -> {
            operations.processRecord(identity, 2, first, rejection());
            throw new IllegalStateException("simulated failure");
        })).isInstanceOf(IllegalStateException.class).hasMessage("simulated failure");
        assertThat(count("FACT_FEED_RECORD", identity)).isZero();
        assertThat(count("HOSPITAL_CASE", identity)).isZero();
        assertThat(count("OUTCOME_LOG", identity)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                Integer.class, identity.value())).isZero();
    }

    @Test
    void resumesPreviouslyCommittedRecordWithoutRepeatingItsEffects() {
        MessageIdentity identity = MessageIdentity.deliveryId("FEED-P5-" + UUID.randomUUID());
        RecordInput first = input(identity, 0);
        RecordInput second = input(identity, 1);
        FeedRecordInput storeInput = new FeedRecordInput(first.header(), first.record(), first.recordIndex(),
                first.versionNumber(), first.latest(), first.accepted(), first.reasonCode(), first.receivedAt(),
                first.topic(), first.partition(), first.offset(), first.rawFilePath(), first.rawBytes());
        var storeIdentity = com.meridian.sentinel.store.workflow.MessageIdentity.deliveryId(identity.value());
        var storeRejection = new RecordTransactionService.Rejection(HospitalCaseRepository.FailureClass.VALIDATION,
                "SCHEMA_MISSING:common.status", "REJECT_VALIDATION");
        service.processRecord(storeIdentity, 2, storeInput, storeRejection);

        var result = adapter.processDelivery(identity, 2, operations -> List.of(
                operations.processRecord(identity, 2, first, rejection()),
                operations.processRecord(identity, 2, second, rejection())));

        assertThat(result.results()).extracting(ProcessingResult::status).containsExactly(
                ProcessingResult.ProcessingStatus.RECORD_COMPLETE, ProcessingResult.ProcessingStatus.APPLIED);
        assertThat(count("FACT_FEED_RECORD", identity)).isEqualTo(2);
        assertThat(count("OUTCOME_LOG", identity)).isEqualTo(2);
        assertThat(count("HOSPITAL_CASE", identity)).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD WHERE IDENTITY_VALUE = ?",
                Integer.class, identity.value())).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT IS_COMPLETE FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                Boolean.class, identity.value())).isTrue();
    }

    @Test
    void persistsAndDeduplicatesArchivedEnvelopeFailure() throws Exception {
        byte[] raw = ("{invalid-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        var archive = new ArchiveWriter(Path.of("target", "phase5-archive").toString())
                .archive("sentinel.feed.alert", LocalDate.of(2026, 11, 2), identity.value(), 0,
                        new ByteArrayInputStream(raw));
        EnvelopeFailure failure = new EnvelopeFailure(identity, "UNPARSEABLE", "ENV_NOT_JSON",
                archive.path().toString(), null, null, "sentinel.feed.alert", 0, 1L);

        int cases = jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class);
        int facts = jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class);
        int outcomes = jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG", Integer.class);
        ProcessingResult first = adapter.processEnvelopeFailure(failure);
        ProcessingResult duplicate = adapter.processEnvelopeFailure(failure);

        assertThat(first.outcome()).isEqualTo("REJECT_ENVELOPE");
        assertThat(first.caseId()).isNull();
        assertThat(duplicate.status()).isEqualTo(ProcessingResult.ProcessingStatus.DUPLICATE_DELIVERY);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class)).isEqualTo(cases);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class)).isEqualTo(facts);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG", Integer.class)).isEqualTo(outcomes + 2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_TYPE = ? "
                + "AND IDENTITY_VALUE = ? AND IS_COMPLETE = ?", Integer.class, "RAW_SHA256", identity.value(), true))
                .isEqualTo(1);
        assertThat(Files.readAllBytes(archive.path())).containsExactly(raw);
    }

    @Test
    void listenerArchivesAndCommitsEnvelopeBeforeAcknowledgment() throws Exception {
        byte[] raw = ("{invalid-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
        MessageIdentity identity = MessageIdentity.unparseable(raw);
        Path archive = Path.of("target", "phase5-archive").toAbsolutePath().normalize()
                .resolve("sentinel.feed.alert").resolve("2026").resolve("11")
                .resolve(identity.value() + "_rec0.json");
        var options = ContractOptions.builder().build();
        var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
        FeedEnvelopeHandler handler = mock(FeedEnvelopeHandler.class);
        var listener = new FeedTopicListener(new FeedEnvelopeCoordinator(contract, handler, adapter,
                new FeedRecordValidator(contract), new FeedProperties(),
                mock(com.meridian.sentinel.feed.observability.FeedMetrics.class)),
                mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        int cases = jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class);
        int facts = jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class);
        doAnswer(invocation -> {
            assertThat(archive).isRegularFile();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class)).isEqualTo(cases);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class)).isEqualTo(facts);
            assertThat(jdbc.queryForObject("SELECT IS_COMPLETE FROM PROCESSED_MESSAGE WHERE IDENTITY_TYPE = ? "
                    + "AND IDENTITY_VALUE = ?", Boolean.class, "RAW_SHA256", identity.value())).isTrue();
            return null;
        }).when(acknowledgment).acknowledge();
        var delivery = new ConsumerRecord<>("sentinel.feed.alert", 0, 17L,
                java.time.Instant.parse("2026-11-02T12:00:00Z").toEpochMilli(),
                org.apache.kafka.common.record.TimestampType.CREATE_TIME, 0, raw.length, "alert-key", raw,
                new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());

        listener.onAlert(delivery, acknowledgment);
        listener.onAlert(delivery, acknowledgment);

        assertThat(Files.readAllBytes(archive)).containsExactly(raw);
        verify(handler, times(1)).processEnvelopeFailure(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.argThat(result -> result.caseId() == null
                        && "REJECT_ENVELOPE".equals(result.outcome())));
        verify(acknowledgment, times(2)).acknowledge();
    }

    @Test
    void appliesDirectoryDecisionInsideStoreTransactionInFirstFailureOrder() {
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 14);
        String known = "k" + suffix;
        String unknown = "u" + suffix;
        String uidColumn = System.getenv("SENTINEL_FEED_TEST_URL").startsWith("jdbc:oracle:") ? "\"UID\"" : "UID";
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM DIM_PERSON WHERE " + uidColumn + " = ?",
                Integer.class, unknown)).isZero();
        jdbc.update("INSERT INTO DIM_PERSON (" + uidColumn + ", NAME, DESK, REGION, ACTIVE) VALUES (?, ?, ?, ?, ?)",
                known, "Phase 4 test", "TEST", "TEST", true);
        String eventKey = "FEED-P4-" + suffix;

        MessageIdentity rejectedId = MessageIdentity.deliveryId("FEED-P4-" + UUID.randomUUID());
        var rejected = processAccepted(rejectedId, eventKey, unknown);
        assertThat(rejected.outcome()).isEqualTo("REFERENTIAL_WAIT");
        assertThat(rejected.reasonCode()).isEqualTo("UNKNOWN_UID:strategyOwnerUid");
        assertThat(rejected.caseId()).isNotBlank();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?",
                Integer.class, eventKey)).isZero();
        assertThat(count("HOSPITAL_CASE", rejectedId)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT FAILURE_CLASS FROM HOSPITAL_CASE WHERE MESSAGE_ID = ?",
                String.class, rejectedId.value())).isEqualTo("REFERENTIAL");

        MessageIdentity acceptedId = MessageIdentity.deliveryId("FEED-P4-" + UUID.randomUUID());
        assertThat(processAccepted(acceptedId, eventKey, known).outcome()).isEqualTo("ACCEPTED_CREATE");

        MessageIdentity duplicateId = MessageIdentity.deliveryId("FEED-P4-" + UUID.randomUUID());
        var duplicate = processAccepted(duplicateId, eventKey, unknown);
        assertThat(duplicate.outcome()).isEqualTo("CREATE_EXISTING_IGNORED");
        assertThat(duplicate.reasonCode()).isNull();
        assertThat(count("HOSPITAL_CASE", duplicateId)).isZero();
        assertThat(jdbc.queryForObject("SELECT VERSION_NO FROM CONTROL_EVENT WHERE EVENT_KEY = ?",
                Integer.class, eventKey)).isEqualTo(1);
    }

    private StoreTransactionAdapter transactionalAdapter(RecordTransactionService transactionService,
            ArchiveWriter archiveWriter, FeedDlqOutbox outbox) {
        ProxyFactory factory = new ProxyFactory(new StoreTransactionAdapter(transactionService, archiveWriter, outbox));
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()));
        return (StoreTransactionAdapter) factory.getProxy();
    }

    private ProcessingResult processAccepted(MessageIdentity identity, String eventKey, String uid) {
        RecordInput template = input(identity, 0);
        ObjectNode header = template.header().deepCopy();
        header.put("recordCount", 1);
        ObjectNode record = template.record().deepCopy();
        ((ObjectNode) record.path("common")).put("eventKey", eventKey);
        ((ObjectNode) record.path("mandatory")).put("strategyOwnerUid", uid);
        RecordInput input = new RecordInput(header, record, 0, 0, false, true, null,
                template.receivedAt(), template.topic(), template.partition(), template.offset(),
                template.rawFilePath(), null);
        return adapter.processDelivery(identity, 1,
                operations -> List.of(operations.processRecord(identity, 1, input, null))).results().get(0);
    }

    private RecordInput input(MessageIdentity identity, int index) {
        ObjectNode header = sample.path("header").deepCopy();
        header.put("messageId", identity.value());
        header.put("recordCount", 2);
        ObjectNode record = sample.path("records").get(0).deepCopy();
        ((ObjectNode) record.path("common")).put("eventKey", "FEED-IT-" + UUID.randomUUID());
        return new RecordInput(header, record, index, 0, false, false, "SCHEMA_MISSING:common.status",
                OffsetDateTime.now(), "sentinel.feed.breach", 0, 0L, "integration-test", null);
    }

    private Rejection rejection() {
        return new Rejection(Rejection.FailureClass.VALIDATION, "SCHEMA_MISSING:common.status", "REJECT_VALIDATION");
    }

    private int count(String table, MessageIdentity identity) {
        Integer result = jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE MESSAGE_ID = ?",
                Integer.class, identity.value());
        if (result == null) {
            throw new IllegalStateException("Database count returned no value.");
        }
        return result;
    }
}
