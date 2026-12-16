package com.meridian.sentinel.feed.consumer;

import java.util.Objects;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.ModelCode;
import com.meridian.sentinel.feed.config.FeedProperties;
import org.springframework.stereotype.Component;

@Component
public class FeedTopicResolver {
    private final FeedProperties properties;

    public FeedTopicResolver(FeedProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties");
    }

    public String getSignTopic() {
        return topicFor(ModelCode.SIGN);
    }

    public String getAlertTopic() {
        return topicFor(ModelCode.ALERT);
    }

    public String getBreachTopic() {
        return topicFor(ModelCode.BREACH);
    }

    public String getSignGroupId() {
        return groupId(ModelCode.SIGN);
    }

    public String getAlertGroupId() {
        return groupId(ModelCode.ALERT);
    }

    public String getBreachGroupId() {
        return groupId(ModelCode.BREACH);
    }

    private String topicFor(ModelCode modelCode) {
        String topic = KafkaConventions.topicFor(modelCode);
        return properties.getDualRun().isEnabled()
                ? topic + properties.getDualRun().getTopicSuffix()
                : topic;
    }

    private String groupId(ModelCode modelCode) {
        String topic = KafkaConventions.topicFor(modelCode);
        String model = topic.substring(topic.lastIndexOf('.') + 1);
        String group = properties.getConsumer().getGroupPrefix() + "." + model;
        return properties.getDualRun().isEnabled()
                ? group + properties.getDualRun().getGroupSuffix()
                : group;
    }
}
