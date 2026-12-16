package com.meridian.sentinel.feed.config;

import com.meridian.sentinel.feed.consumer.FeedEnvelopeHandler;
import com.meridian.sentinel.feed.consumer.LoggingFeedEnvelopeHandler;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class FeedHandlerConfiguration {
    @Bean
    @ConditionalOnMissingBean(FeedEnvelopeHandler.class)
    FeedEnvelopeHandler feedEnvelopeHandler() {
        return new LoggingFeedEnvelopeHandler();
    }
}
