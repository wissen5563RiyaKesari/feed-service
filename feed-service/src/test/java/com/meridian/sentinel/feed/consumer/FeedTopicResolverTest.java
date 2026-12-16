package com.meridian.sentinel.feed.consumer;

import static org.assertj.core.api.Assertions.assertThat;

import com.meridian.sentinel.contract.KafkaConventions;
import com.meridian.sentinel.contract.model.ModelCode;
import com.meridian.sentinel.feed.config.FeedProperties;
import org.junit.jupiter.api.Test;

class FeedTopicResolverTest {
    @Test
    void usesContractTopicsAndDistinctPerModelGroups() {
        FeedTopicResolver resolver = new FeedTopicResolver(new FeedProperties());

        assertThat(resolver.getSignTopic()).isEqualTo(KafkaConventions.topicFor(ModelCode.SIGN));
        assertThat(resolver.getAlertTopic()).isEqualTo(KafkaConventions.topicFor(ModelCode.ALERT));
        assertThat(resolver.getBreachTopic()).isEqualTo(KafkaConventions.topicFor(ModelCode.BREACH));
        assertThat(resolver.getSignGroupId()).isEqualTo("sentinel-feed.sign");
        assertThat(resolver.getAlertGroupId()).isEqualTo("sentinel-feed.alert");
        assertThat(resolver.getBreachGroupId()).isEqualTo("sentinel-feed.breach");
    }

    @Test
    void appliesDualSuffixToTopicsAndConsumerGroupsOnlyWhenEnabled() {
        FeedProperties properties = new FeedProperties();
        properties.getDualRun().setEnabled(true);
        properties.getDualRun().setGroupSuffix(".dual");
        FeedTopicResolver resolver = new FeedTopicResolver(properties);

        assertThat(resolver.getSignTopic()).isEqualTo("sentinel.feed.sign.dual");
        assertThat(resolver.getAlertTopic()).isEqualTo("sentinel.feed.alert.dual");
        assertThat(resolver.getBreachTopic()).isEqualTo("sentinel.feed.breach.dual");
        assertThat(resolver.getSignGroupId()).isEqualTo("sentinel-feed.sign.dual");
        assertThat(resolver.getAlertGroupId()).isEqualTo("sentinel-feed.alert.dual");
        assertThat(resolver.getBreachGroupId()).isEqualTo("sentinel-feed.breach.dual");
    }
}
