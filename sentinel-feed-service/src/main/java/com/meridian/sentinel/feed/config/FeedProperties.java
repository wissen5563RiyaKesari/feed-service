package com.meridian.sentinel.feed.config;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "sentinel.feed")
public class FeedProperties {
    @Valid
    private Consumer consumer = new Consumer();
    @Valid
    private Retry retry = new Retry();
    @Valid
    private Archive archive = new Archive();
    @Valid
    private DualRun dualRun = new DualRun();

    public Consumer getConsumer() {
        return consumer;
    }

    public void setConsumer(Consumer consumer) {
        this.consumer = consumer;
    }

    public Retry getRetry() {
        return retry;
    }

    public void setRetry(Retry retry) {
        this.retry = retry;
    }

    public Archive getArchive() {
        return archive;
    }

    public void setArchive(Archive archive) {
        this.archive = archive;
    }

    public DualRun getDualRun() {
        return dualRun;
    }

    public void setDualRun(DualRun dualRun) {
        this.dualRun = dualRun;
    }

    public static class Consumer {
        @NotBlank
        private String groupPrefix = "sentinel-feed";
        @Positive
        private int concurrency = 1;
        private Integer maxPollRecords;
        @NotBlank
        private String ackMode = "MANUAL";

        public String getGroupPrefix() {
            return groupPrefix;
        }

        public void setGroupPrefix(String groupPrefix) {
            this.groupPrefix = groupPrefix;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public Integer getMaxPollRecords() {
            return maxPollRecords;
        }

        public void setMaxPollRecords(Integer maxPollRecords) {
            this.maxPollRecords = maxPollRecords;
        }

        public String getAckMode() {
            return ackMode;
        }

        public void setAckMode(String ackMode) {
            this.ackMode = ackMode;
        }
    }

    public static class Retry {
        @Min(1)
        private int maxAttempts = 5;
        @NotEmpty
        private List<@NotNull @Positive Integer> backoffSeconds = new ArrayList<>(List.of(2, 5, 10, 20, 40));

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public List<Integer> getBackoffSeconds() {
            return backoffSeconds;
        }

        public void setBackoffSeconds(List<Integer> backoffSeconds) {
            this.backoffSeconds = backoffSeconds;
        }

        @AssertTrue(message = "retry.backoff-seconds must provide a positive delay for each retry attempt")
        public boolean isBackoffScheduleValid() {
            return backoffSeconds != null && (maxAttempts < 1 || backoffSeconds.size() >= maxAttempts - 1);
        }
    }

    public static class Archive {
        @NotNull
        private Path root = Path.of("./archive");

        public Path getRoot() {
            return root;
        }

        public void setRoot(Path root) {
            this.root = root;
        }
    }

    public static class DualRun {
        private boolean enabled;
        @NotBlank
        private String topicSuffix = ".dual";
        private String groupSuffix;
        private String storeSchema;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getTopicSuffix() {
            return topicSuffix;
        }

        public void setTopicSuffix(String topicSuffix) {
            this.topicSuffix = topicSuffix;
        }

        public String getGroupSuffix() {
            return groupSuffix;
        }

        public void setGroupSuffix(String groupSuffix) {
            this.groupSuffix = groupSuffix;
        }

        public String getStoreSchema() {
            return storeSchema;
        }

        public void setStoreSchema(String storeSchema) {
            this.storeSchema = storeSchema;
        }

        @AssertTrue(message = "dual-run.group-suffix is required when dual run is enabled")
        public boolean isGroupSuffixConfigured() {
            return !enabled || (groupSuffix != null && !groupSuffix.isBlank());
        }

        @AssertTrue(message = "dual-run.store-schema is required when dual run is enabled")
        public boolean isStoreSchemaConfigured() {
            return !enabled || (storeSchema != null && !storeSchema.isBlank());
        }
    }
}
