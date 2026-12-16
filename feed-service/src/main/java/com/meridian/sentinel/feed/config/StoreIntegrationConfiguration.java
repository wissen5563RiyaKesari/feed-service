package com.meridian.sentinel.feed.config;

import java.util.Set;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.feed.consumer.FeedTopicResolver;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.retry.DlqKafkaProducer;
import com.meridian.sentinel.feed.store.FeedDlqOutbox;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository;
import com.meridian.sentinel.store.transaction.OutcomeRepository;
import com.meridian.sentinel.store.transaction.RecordTransactionService;
import com.meridian.sentinel.store.transaction.DlqOutboxDispatcher;
import com.meridian.sentinel.store.transaction.DlqOutboxRepository;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "sentinel.feed.store.enabled", havingValue = "true")
@Import({RecordTransactionService.class, MessageProgressStore.class, WorkflowEngine.class,
        OutcomeRepository.class, HospitalCaseRepository.class, DlqOutboxRepository.class, DlqOutboxDispatcher.class})
public class StoreIntegrationConfiguration {
    @Bean(destroyMethod = "close")
    DlqKafkaProducer dlqKafkaProducer(KafkaProperties properties, ObjectProvider<SslBundles> sslBundles) {
        return new DlqKafkaProducer(properties.buildProducerProperties(sslBundles.getIfAvailable()), new ObjectMapper());
    }

    @Bean
    FeedDlqOutbox feedDlqOutbox(DlqOutboxRepository repository, DlqOutboxDispatcher dispatcher,
            DlqKafkaProducer producer, FeedMetrics metrics) {
        return new FeedDlqOutbox(repository, dispatcher, producer.publisher(), new ObjectMapper(), metrics);
    }

    @Bean
    ArchiveWriter archiveWriter(FeedProperties properties) {
        var topics = new FeedTopicResolver(properties);
        return new ArchiveWriter(properties.getArchive().getRoot().toString(),
                Set.of(topics.getSignTopic(), topics.getAlertTopic(), topics.getBreachTopic()));
    }

    @Bean
    FeedRecordWriter feedRecordWriter(JdbcTemplate jdbc, ResourceLoader resources, ArchiveWriter archiveWriter) {
        return new FeedRecordWriter(jdbc, resources, archiveWriter);
    }
}
