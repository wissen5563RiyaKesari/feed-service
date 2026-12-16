package io.projectsentinel.support;

import java.util.UUID;
import java.util.Properties;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;

public final class Topics {
    public static final List<String> FEEDS = List.of(
            "sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach",
            "sentinel.feed.retry", "sentinel.feed.dlq");

    private Topics() {}

    public static String suffix(Class<?> testClass) {
        return testClass.getSimpleName().replaceAll("[^A-Za-z0-9]", "-").toLowerCase()
                + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    public static List<String> names(Class<?> testClass) {
        String suffix = suffix(testClass);
        List<String> names = new ArrayList<>();
        for (String feed : FEEDS) names.add(feed + "." + suffix);
        return names;
    }

    public static void create(String bootstrap, Collection<String> names) throws Exception {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrap);
        properties.put("default.api.timeout.ms", "1000");
        properties.put("request.timeout.ms", "1000");
        try (AdminClient admin = AdminClient.create(properties)) {
            List<NewTopic> topics = names.stream().map(name -> new NewTopic(name, 3, (short) 1)).toList();
            for (KafkaFuture<?> future : admin.createTopics(topics).values().values()) {
                future.get();
            }
        }
    }
}
