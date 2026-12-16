package com.meridian.sentinel.feed.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.meridian.sentinel.feed.consumer.FeedEnvelopeCoordinator;
import com.meridian.sentinel.feed.observability.FeedMetrics;
import com.meridian.sentinel.feed.observability.FeedProcessingHealth;
import com.meridian.sentinel.feed.retry.RetryErrorHandlerFactory;
import com.meridian.sentinel.feed.retry.RetryMarkerKafkaPublisher;
import com.meridian.sentinel.feed.retry.RetrySchedule;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;

@Configuration(proxyBeanMethods = false)
public class RetryKafkaConfiguration {
    @Bean
    RetrySchedule feedRetrySchedule(FeedProperties properties) {
        return new RetrySchedule(properties.getRetry());
    }

    @Bean
    RetryErrorHandlerFactory.MarkerPublisher retryMarkerPublisher(
            KafkaTemplate<String, String> kafkaTemplate, FeedMetrics metrics) {
        var publisher = new RetryMarkerKafkaPublisher(kafkaTemplate, new ObjectMapper());
        return marker -> {
            publisher.publish(marker);
            metrics.retried(marker.sourceTopic());
        };
    }

    @Bean
    RetryErrorHandlerFactory retryErrorHandlerFactory(
            RetrySchedule schedule,
            RetryErrorHandlerFactory.MarkerPublisher markerPublisher,
            ObjectProvider<FeedEnvelopeCoordinator> coordinatorProvider,
            FeedProcessingHealth health) {
        return new RetryErrorHandlerFactory(schedule, markerPublisher,
                (record, failure) -> {
                    coordinatorProvider.getObject().processTransientFailure(record, failure);
                    health.recovered(record.topic(), record.partition());
                });
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            RetryErrorHandlerFactory errorHandlerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        DefaultErrorHandler errorHandler = errorHandlerFactory.create();
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
