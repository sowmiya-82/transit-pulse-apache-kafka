package in.transitpulse.ingest.config;

import in.transitpulse.common.Topics;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Topics are declared in code so the layout is reviewable and reproducible, instead of being
 * conjured by auto-creation with whatever broker defaults happen to be in force.
 */
@Configuration
public class KafkaTopicsConfig {

    /**
     * Six partitions gives room to scale consumers well past the current volume while staying
     * cheap on a laptop. Partition count is the one setting that is painful to change later:
     * raising it re-hashes keys, so records for a given key can land in a different partition and
     * per-key ordering is lost across the change.
     */
    private static final int STANDARD_PARTITIONS = 6;

    private static final short REPLICATION_FACTOR = 1; // Single-broker dev stack; raise to 3 in production.

    @Bean
    public NewTopic vehiclePositionsTopic() {
        return TopicBuilder.name(Topics.VEHICLE_POSITIONS)
                .partitions(STANDARD_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.RETENTION_MS_CONFIG, millis(Duration.ofDays(3)))
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    @Bean
    public NewTopic stopArrivalsTopic() {
        return TopicBuilder.name(Topics.STOP_ARRIVALS)
                .partitions(STANDARD_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.RETENTION_MS_CONFIG, millis(Duration.ofDays(7)))
                .build();
    }

    /**
     * Route reference data is current state, not a stream of events: compaction keeps the newest
     * record per route indefinitely so a restarting KTable can rebuild the full picture.
     */
    @Bean
    public NewTopic routeMetadataTopic() {
        return TopicBuilder.name(Topics.ROUTE_METADATA)
                .partitions(STANDARD_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.1")
                .build();
    }

    @Bean
    public NewTopic routeDelaysTopic() {
        return TopicBuilder.name(Topics.ROUTE_DELAYS)
                .partitions(STANDARD_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.RETENTION_MS_CONFIG, millis(Duration.ofDays(14)))
                .build();
    }

    @Bean
    public NewTopic delayAlertsTopic() {
        return TopicBuilder.name(Topics.DELAY_ALERTS)
                .partitions(STANDARD_PARTITIONS)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.RETENTION_MS_CONFIG, millis(Duration.ofDays(30)))
                .build();
    }

    /** Long retention: a dead letter is worthless if it expires before anyone investigates it. */
    @Bean
    public NewTopic ingestDlqTopic() {
        return TopicBuilder.name(Topics.INGEST_DLQ)
                .partitions(1)
                .replicas(REPLICATION_FACTOR)
                .config(TopicConfig.RETENTION_MS_CONFIG, millis(Duration.ofDays(30)))
                .build();
    }

    private static String millis(Duration duration) {
        return String.valueOf(duration.toMillis());
    }
}
