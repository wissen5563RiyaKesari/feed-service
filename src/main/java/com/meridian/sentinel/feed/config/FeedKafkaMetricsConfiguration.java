package com.meridian.sentinel.feed.config;

import java.util.Map;

import com.meridian.sentinel.feed.consumer.FeedTopicResolver;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.config.MeterFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class FeedKafkaMetricsConfiguration {
    @Bean
    MeterFilter feedKafkaMetricTopicTags(FeedTopicResolver topics) {
        Map<String, String> originalTopics = Map.of(
                kafkaTag(topics.getSignTopic()), topics.getSignTopic(),
                kafkaTag(topics.getAlertTopic()), topics.getAlertTopic(),
                kafkaTag(topics.getBreachTopic()), topics.getBreachTopic());
        return new MeterFilter() {
            @Override
            public Meter.Id map(Meter.Id id) {
                if (!id.getName().startsWith("kafka.consumer.")) {
                    return id;
                }
                String topicTag = id.getTag("topic");
                if (topicTag == null) {
                    return id;
                }
                String topic = originalTopics.get(topicTag);
                if (topic == null) {
                    return id;
                }
                return id.replaceTags(id.getTags().stream()
                        .map(tag -> "topic".equals(tag.getKey()) ? Tag.of("topic", topic) : tag).toList());
            }
        };
    }

    private static String kafkaTag(String topic) {
        return topic.replace('.', '_');
    }
}
