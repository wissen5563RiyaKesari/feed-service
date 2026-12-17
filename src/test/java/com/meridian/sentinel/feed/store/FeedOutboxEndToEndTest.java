package com.meridian.sentinel.feed.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.contract.ContractOptions;
import com.meridian.sentinel.contract.EnvelopeParser;
import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.RecordSchemaValidator;
import com.meridian.sentinel.feed.config.FeedProperties;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.consumer.FeedTopicListener;
import com.meridian.sentinel.feed.contract.ContractLibraryAdapter;
import com.meridian.sentinel.feed.retry.DlqKafkaProducer;
import com.meridian.sentinel.feed.retry.DlqKafkaPublisher;
import com.meridian.sentinel.feed.retry.DlqMessage;
import com.meridian.sentinel.feed.retry.RetryErrorHandlerFactory;
import com.meridian.sentinel.feed.retry.RetryMarkerKafkaPublisher;
import com.meridian.sentinel.feed.retry.RetrySchedule;
import com.meridian.sentinel.feed.validation.FeedRecordValidator;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.DlqOutboxDispatcher;
import com.meridian.sentinel.store.transaction.DlqOutboxRepository;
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
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;

@EnabledIfEnvironmentVariable(named = "SENTINEL_FEED_E2E_URL", matches = ".+")
class FeedOutboxEndToEndTest {
    @Test
    void failedDlqSendLeavesOffsetUncommittedAndDuplicateRedeliveryPublishesOnce() throws Exception {
        if (!"true".equals(System.getenv("SENTINEL_FEED_E2E_ALLOW_WRITES"))) {
            throw new IllegalStateException("An approved isolated database and broker are required.");
        }
        String broker = requiredEnvironment("SENTINEL_FEED_E2E_BROKER");
        var dataSource = new DriverManagerDataSource(requiredEnvironment("SENTINEL_FEED_E2E_URL"),
                requiredEnvironment("SENTINEL_FEED_E2E_USERNAME"), requiredEnvironment("SENTINEL_FEED_E2E_PASSWORD"));
        try (var connection = dataSource.getConnection()) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
        String sourceTopic = "sentinel.feed.alert";
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            var topics = new java.util.ArrayList<NewTopic>();
            var existing = admin.listTopics().names().get(30, TimeUnit.SECONDS);
            if (!existing.contains(sourceTopic)) {
                topics.add(new NewTopic(sourceTopic, 1, (short) 1));
            }
            if (!existing.contains(KafkaConventions.DLQ_TOPIC)) {
                topics.add(new NewTopic(KafkaConventions.DLQ_TOPIC, 1, (short) 1));
            }
            if (!topics.isEmpty()) {
                admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);
            }
        }

        var jdbc = new JdbcTemplate(dataSource);
        var resources = new DefaultResourceLoader();
        var tx = new DataSourceTransactionManager(dataSource);
        Path archiveRoot = Path.of("target", "phase62-e2e", UUID.randomUUID().toString());
        var archive = new ArchiveWriter(archiveRoot.toString());
        var writer = new FeedRecordWriter(jdbc, resources, archive);
        var service = proxy(new RecordTransactionService(new MessageProgressStore(jdbc), new WorkflowEngine(jdbc, writer),
                writer, new OutcomeRepository(jdbc, resources), new HospitalCaseRepository(jdbc, resources)),
                RecordTransactionService.class, tx);
        var repository = new DlqOutboxRepository(jdbc);
        var dispatcher = proxy(new DlqOutboxDispatcher(repository), DlqOutboxDispatcher.class, tx);

        String sourceGroup = "phase62-source-" + UUID.randomUUID();
        try (var dlqProducer = new DlqKafkaProducer(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker),
                new ObjectMapper());
             var producer = new KafkaProducer<String, byte[]>(Map.of(
                     ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                     ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                     ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
             var source = consumer(broker, sourceGroup);
             var dlq = consumer(broker, "phase62-dlq-" + UUID.randomUUID())) {
            AtomicBoolean failFirstSend = new AtomicBoolean(true);
            DlqKafkaPublisher publisher = mock(DlqKafkaPublisher.class);
            doAnswer(invocation -> {
                if (failFirstSend.getAndSet(false)) {
                    throw new IllegalStateException("injected DLQ send failure");
                }
                dlqProducer.publisher().publish(invocation.getArgument(0, DlqMessage.class));
                return null;
            }).when(publisher).publish(org.mockito.ArgumentMatchers.any());
            var outbox = new FeedDlqOutbox(repository, dispatcher, publisher, new ObjectMapper(),
                    mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
            var adapter = proxy(new StoreTransactionAdapter(service, archive, outbox), StoreTransactionAdapter.class, tx);
            var options = ContractOptions.builder().build();
            var contract = new ContractLibraryAdapter(new EnvelopeParser(options), new RecordSchemaValidator(options));
            var properties = new FeedProperties();
            properties.getArchive().setRoot(archiveRoot);
            var coordinator = new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class),
                    adapter, new FeedRecordValidator(contract), properties,
                    mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
            var listener = new FeedTopicListener(coordinator,
                    mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));

            TopicPartition inputPartition = new TopicPartition(sourceTopic, 0);
            TopicPartition dlqPartition = new TopicPartition(KafkaConventions.DLQ_TOPIC, 0);
            source.assign(List.of(inputPartition));
            source.seekToEnd(List.of(inputPartition));
            source.position(inputPartition);
            dlq.assign(List.of(dlqPartition));
            dlq.seekToEnd(List.of(dlqPartition));
            dlq.position(dlqPartition);
            String messageId = "P6-E2E-" + UUID.randomUUID();
            byte[] raw = invalidRecordEnvelope(messageId);
            var sent = new ProducerRecord<String, byte[]>(sourceTopic, "source-key", raw);
            sent.headers().add("original-header", new byte[] {3, 4});
            producer.send(sent).get(30, TimeUnit.SECONDS);
            ConsumerRecord<String, byte[]> delivery = next(source);
            MessageIdentity identity = MessageIdentity.deliveryId(messageId);
            Acknowledgment ack = mock(Acknowledgment.class);
            doAnswer(invocation -> {
                source.commitSync(Map.of(inputPartition, new OffsetAndMetadata(delivery.offset() + 1)));
                return null;
            }).when(ack).acknowledge();

            assertThatThrownBy(() -> listener.onAlert(delivery, ack))
                    .isInstanceOf(IllegalStateException.class).hasMessage("injected DLQ send failure");
            verify(ack, never()).acknowledge();
            assertThat(source.committed(inputPartition)).isNull();
            assertThat(count(jdbc, "DLQ_OUTBOX", "IDENTITY_VALUE", identity.value())).isEqualTo(1);
            String caseId = jdbc.queryForObject("SELECT CASE_ID FROM DLQ_OUTBOX WHERE IDENTITY_VALUE = ?",
                    String.class, identity.value());
            assertThat(count(jdbc, "HOSPITAL_CASE", "CASE_ID", caseId)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT PUBLISHED FROM DLQ_OUTBOX WHERE IDENTITY_VALUE = ?",
                    Boolean.class, identity.value())).isFalse();

            try (var restarted = consumer(broker, sourceGroup)) {
                restarted.assign(List.of(inputPartition));
                restarted.seek(inputPartition, delivery.offset());
                var restartedOutbox = new FeedDlqOutbox(repository, dispatcher, publisher, new ObjectMapper(),
                        mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
                var restartedAdapter = proxy(new StoreTransactionAdapter(service, archive, restartedOutbox),
                        StoreTransactionAdapter.class, tx);
                var restartedListener = new FeedTopicListener(new FeedEnvelopeCoordinator(contract,
                        mock(FeedEnvelopeHandler.class), restartedAdapter, new FeedRecordValidator(contract), properties,
                        mock(com.meridian.sentinel.feed.observability.FeedMetrics.class)),
                        mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
                Acknowledgment replayAck = mock(Acknowledgment.class);
                doAnswer(invocation -> {
                    restarted.commitSync(Map.of(inputPartition, new OffsetAndMetadata(delivery.offset() + 1)));
                    return null;
                }).when(replayAck).acknowledge();
                restartedListener.onAlert(next(restarted), replayAck);
                verify(replayAck).acknowledge();
                restarted.seek(inputPartition, delivery.offset());
                restartedListener.onAlert(next(restarted), mock(Acknowledgment.class));
            }

            assertThat(source.committed(inputPartition).offset()).isEqualTo(delivery.offset() + 1);
            assertThat(count(jdbc, "HOSPITAL_CASE", "CASE_ID", caseId)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT PUBLISHED FROM DLQ_OUTBOX WHERE IDENTITY_VALUE = ?",
                    Boolean.class, identity.value())).isTrue();
            ConsumerRecord<String, byte[]> parked = next(dlq);
            assertThat(parked.key()).isEqualTo(sourceTopic + ":0:" + delivery.offset() + ":0");
            assertThat(parked.value()).containsExactly(raw);
            assertThat(parked.headers().lastHeader("original-header").value()).containsExactly(3, 4);
            assertThat(parked.headers().lastHeader(DlqKafkaPublisher.SIDECAR_HEADER)).isNotNull();
            assertThat(dlq.poll(Duration.ofSeconds(1)).isEmpty()).isTrue();

            byte[] transientRaw = ("{transient-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
            producer.send(new ProducerRecord<>(sourceTopic, "transient-key", transientRaw)).get(30, TimeUnit.SECONDS);
            ConsumerRecord<String, byte[]> transientDelivery = next(source);
            coordinator.processTransientFailure(transientDelivery, new IllegalStateException("store unavailable"));
            MessageIdentity transientIdentity = MessageIdentity.unparseable(transientRaw);
            String transientCase = jdbc.queryForObject("SELECT CASE_ID FROM DLQ_OUTBOX WHERE IDENTITY_VALUE = ?",
                    String.class, transientIdentity.value());
            assertThat(jdbc.queryForObject("SELECT FAILURE_CLASS FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                    String.class, transientCase)).isEqualTo("TRANSIENT");
            assertThat(jdbc.queryForObject("SELECT REASON_CODE FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                    String.class, transientCase)).isEqualTo("TRANSIENT_RETRIES_EXHAUSTED");
            assertThat(next(dlq).value()).containsExactly(transientRaw);
            assertThat(source.committed(inputPartition).offset()).isEqualTo(delivery.offset() + 1);

            String rollbackId = "P6-ROLLBACK-" + UUID.randomUUID();
            byte[] rollbackRaw = invalidRecordEnvelope(rollbackId);
            producer.send(new ProducerRecord<>(sourceTopic, "rollback-key", rollbackRaw)).get(30, TimeUnit.SECONDS);
            ConsumerRecord<String, byte[]> rollbackDelivery = next(source);
            MessageIdentity rollbackIdentity = MessageIdentity.deliveryId(rollbackId);
            FeedDlqOutbox failingOutbox = mock(FeedDlqOutbox.class);
            doThrow(new IllegalStateException("injected staging failure")).when(failingOutbox)
                    .stage(org.mockito.ArgumentMatchers.eq(rollbackIdentity), org.mockito.ArgumentMatchers.any());
            var failingAdapter = proxy(new StoreTransactionAdapter(service, archive, failingOutbox),
                    StoreTransactionAdapter.class, tx);
            var failingListener = new FeedTopicListener(new FeedEnvelopeCoordinator(contract,
                    mock(FeedEnvelopeHandler.class), failingAdapter, new FeedRecordValidator(contract), properties,
                    mock(com.meridian.sentinel.feed.observability.FeedMetrics.class)),
                    mock(com.meridian.sentinel.feed.observability.FeedProcessingHealth.class));
            Acknowledgment failingAck = mock(Acknowledgment.class);
            assertThatThrownBy(() -> failingListener.onAlert(rollbackDelivery, failingAck))
                    .isInstanceOf(IllegalStateException.class).hasMessage("injected staging failure");
            verify(failingAck, never()).acknowledge();
            assertThat(count(jdbc, "PROCESSED_MESSAGE", "IDENTITY_VALUE", rollbackIdentity.value())).isZero();
            assertThat(count(jdbc, "DLQ_OUTBOX", "IDENTITY_VALUE", rollbackIdentity.value())).isZero();
            assertThat(count(jdbc, "HOSPITAL_CASE", "MESSAGE_ID", rollbackId)).isZero();
            assertThat(count(jdbc, "OUTCOME_LOG", "MESSAGE_ID", rollbackId)).isZero();
            var failingCoordinator = new FeedEnvelopeCoordinator(contract, mock(FeedEnvelopeHandler.class),
                    failingAdapter, new FeedRecordValidator(contract), properties,
                    mock(com.meridian.sentinel.feed.observability.FeedMetrics.class));
            assertThatThrownBy(() -> failingCoordinator.processTransientFailure(
                    rollbackDelivery, new IllegalStateException("store unavailable")))
                    .isInstanceOf(IllegalStateException.class).hasMessage("injected staging failure");
            assertThat(count(jdbc, "PROCESSED_MESSAGE", "IDENTITY_VALUE", rollbackIdentity.value())).isZero();
            assertThat(count(jdbc, "DLQ_OUTBOX", "IDENTITY_VALUE", rollbackIdentity.value())).isZero();
            assertThat(count(jdbc, "HOSPITAL_CASE", "MESSAGE_ID", rollbackId)).isZero();

            byte[] invalidEnvelope = ("{invalid-envelope-" + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8);
            producer.send(new ProducerRecord<>(sourceTopic, "invalid-envelope", invalidEnvelope))
                    .get(30, TimeUnit.SECONDS);
            ConsumerRecord<String, byte[]> rejectedDelivery = next(source);
            MessageIdentity rejectedIdentity = MessageIdentity.unparseable(invalidEnvelope);
            int factsBefore = jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class);
            int casesBefore = jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class);
            int rejectionsBefore = jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG WHERE KAFKA_TOPIC = ? "
                    + "AND PARTITION_OFFSET = ? AND OUTCOME = 'REJECT_ENVELOPE'", Integer.class,
                    sourceTopic, rejectedDelivery.offset());
            listener.onAlert(rejectedDelivery, mock(Acknowledgment.class));
            listener.onAlert(rejectedDelivery, mock(Acknowledgment.class));
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class)).isEqualTo(factsBefore);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class)).isEqualTo(casesBefore);
            assertThat(count(jdbc, "DLQ_OUTBOX", "IDENTITY_VALUE", rejectedIdentity.value())).isZero();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG WHERE KAFKA_TOPIC = ? "
                    + "AND PARTITION_OFFSET = ? AND OUTCOME = 'REJECT_ENVELOPE'", Integer.class,
                    sourceTopic, rejectedDelivery.offset())).isEqualTo(rejectionsBefore + 1);
            assertThat(dlq.poll(Duration.ofSeconds(1)).isEmpty()).isTrue();

            verifyKafkaRetryRecovery(broker, sourceTopic, jdbc, coordinator, producer, dlq);
        }
    }

    private static byte[] invalidRecordEnvelope(String messageId) throws Exception {
        var mapper = new ObjectMapper();
        var envelope = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
                java.nio.file.Files.readAllLines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                        StandardCharsets.UTF_8).get(0));
        var header = (com.fasterxml.jackson.databind.node.ObjectNode) envelope.path("header");
        header.put("messageId", messageId);
        header.put("recordCount", 1);
        var records = (com.fasterxml.jackson.databind.node.ArrayNode) envelope.path("records");
        var first = records.get(0).deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode) first.path("common")).remove("status");
        records.removeAll();
        records.add(first);
        return mapper.writeValueAsBytes(envelope);
    }

    private static void verifyKafkaRetryRecovery(String broker, String sourceTopic, JdbcTemplate jdbc,
            FeedEnvelopeCoordinator coordinator, KafkaProducer<String, byte[]> producer,
            KafkaConsumer<String, byte[]> dlq) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            if (!admin.listTopics().names().get(30, TimeUnit.SECONDS).contains(KafkaConventions.RETRY_TOPIC)) {
                admin.createTopics(List.of(new NewTopic(KafkaConventions.RETRY_TOPIC, 1, (short) 1)))
                        .all().get(30, TimeUnit.SECONDS);
            }
        }
        var mapper = new ObjectMapper();
        var sample = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
                java.nio.file.Files.readAllLines(Path.of("data", "pack", "kafka", "sentinel.feed.alert.jsonl"),
                        StandardCharsets.UTF_8).get(0));
        String messageId = "P6-E2E-" + UUID.randomUUID();
        var header = (com.fasterxml.jackson.databind.node.ObjectNode) sample.path("header");
        header.put("messageId", messageId);
        header.put("recordCount", 1);
        var records = (com.fasterxml.jackson.databind.node.ArrayNode) sample.path("records");
        var firstRecord = records.get(0).deepCopy();
        records.removeAll();
        records.add(firstRecord);
        byte[] raw = mapper.writeValueAsBytes(sample);
        String group = "phase62-retry-" + UUID.randomUUID();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var earlyCases = new java.util.concurrent.atomic.AtomicInteger();
        var markerCount = new java.util.concurrent.atomic.AtomicInteger();
        FeedProperties.Retry retryProperties = new FeedProperties.Retry();
        retryProperties.setBackoffSeconds(List.of(1, 1, 1, 1));
        var markerFactory = new DefaultKafkaProducerFactory<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"));
        var markerPublisher = new RetryMarkerKafkaPublisher(new KafkaTemplate<>(markerFactory), mapper);
        var errorHandler = new RetryErrorHandlerFactory(new RetrySchedule(retryProperties), marker -> {
            markerPublisher.publish(marker);
            markerCount.incrementAndGet();
        }, coordinator::processTransientFailure).create();
        var consumerFactory = new DefaultKafkaConsumerFactory<String, byte[]>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
        var containerProperties = new ContainerProperties(sourceTopic);
        containerProperties.setAckMode(ContainerProperties.AckMode.MANUAL);
        containerProperties.setPollTimeout(250);
        containerProperties.setMessageListener((AcknowledgingMessageListener<String, byte[]>) (record, ack) -> {
            if (!java.util.Arrays.equals(raw, record.value())) {
                ack.acknowledge();
                return;
            }
            attempts.incrementAndGet();
            if (count(jdbc, "HOSPITAL_CASE", "MESSAGE_ID", messageId) != 0) {
                earlyCases.incrementAndGet();
            }
            throw new IllegalStateException("injected transient failure");
        });
        var container = new KafkaMessageListenerContainer<>(consumerFactory, containerProperties);
        container.setCommonErrorHandler(errorHandler);
        try (var retryConsumer = consumer(broker, "phase62-markers-" + UUID.randomUUID());
             var admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            var retryPartition = new TopicPartition(KafkaConventions.RETRY_TOPIC, 0);
            retryConsumer.assign(List.of(retryPartition));
            retryConsumer.seekToEnd(List.of(retryPartition));
            retryConsumer.position(retryPartition);
            container.start();
            var sent = producer.send(new ProducerRecord<>(sourceTopic, "retry-key", raw)).get(30, TimeUnit.SECONDS);
            ConsumerRecord<String, byte[]> parked = next(dlq);
            assertThat(parked.value()).containsExactly(raw);
            assertThat(attempts).hasValue(5);
            assertThat(earlyCases).hasValue(0);
            assertThat(markerCount).hasValue(4);
            assertThat(count(jdbc, "HOSPITAL_CASE", "MESSAGE_ID", messageId)).isEqualTo(1);
            String caseId = jdbc.queryForObject("SELECT CASE_ID FROM HOSPITAL_CASE WHERE MESSAGE_ID = ?",
                    String.class, messageId);
            assertThat(jdbc.queryForObject("SELECT FAILURE_CLASS FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                    String.class, caseId)).isEqualTo("TRANSIENT");
            assertThat(count(jdbc, "DLQ_OUTBOX", "IDENTITY_VALUE", messageId)).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT PUBLISHED FROM DLQ_OUTBOX WHERE IDENTITY_VALUE = ?",
                    Boolean.class, messageId)).isTrue();
            var sidecar = mapper.readTree(parked.headers().lastHeader(DlqKafkaPublisher.SIDECAR_HEADER).value());
            assertThat(sidecar.path("caseId").asText()).isEqualTo(caseId);
            assertThat(sidecar.path("reasonCode").asText()).isEqualTo("TRANSIENT_RETRIES_EXHAUSTED");
            assertThat(sidecar.path("recordIndex").asInt()).isZero();
            assertThat(dlq.poll(Duration.ofSeconds(1)).isEmpty()).isTrue();
            for (int attempt = 2; attempt <= 5; attempt++) {
                assertThat(next(retryConsumer).key()).isEqualTo(sourceTopic + ":0:" + sent.offset() + ":" + attempt);
            }
            var partition = new TopicPartition(sourceTopic, 0);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            OffsetAndMetadata committed = null;
            while (System.nanoTime() < deadline) {
                committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS).get(partition);
                if (committed != null && committed.offset() >= sent.offset() + 1) {
                    break;
                }
                Thread.sleep(100);
            }
            assertThat(committed).as("recovered source offset").isNotNull();
            assertThat(committed.offset()).isEqualTo(sent.offset() + 1);
        } finally {
            container.stop();
            markerFactory.destroy();
        }
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing environment variable " + name);
        }
        return value;
    }

    private static KafkaConsumer<String, byte[]> consumer(String broker, String group) {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker,
                ConsumerConfig.GROUP_ID_CONFIG, group,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
    }

    private static ConsumerRecord<String, byte[]> next(KafkaConsumer<String, byte[]> consumer) {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            var records = consumer.poll(Duration.ofMillis(250));
            if (!records.isEmpty()) {
                return records.iterator().next();
            }
        }
        throw new IllegalStateException("Kafka record was not received before the deadline.");
    }

    private static int count(JdbcTemplate jdbc, String table, String column, String value) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE " + column + " = ?",
                Integer.class, value);
    }

    private static <T> T proxy(T target, Class<T> type, DataSourceTransactionManager manager) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(manager, new AnnotationTransactionAttributeSource()));
        return type.cast(factory.getProxy());
    }
}
