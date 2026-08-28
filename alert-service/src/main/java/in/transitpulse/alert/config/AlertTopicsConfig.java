package in.transitpulse.alert.config;

import in.transitpulse.common.Topics;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * The dead letter topic this service writes to.
 *
 * <p>Declared here rather than alongside the main topics because it belongs to this consumer:
 * the service that produces dead letters is the service that should own the topic's existence.
 * The broker has auto-creation disabled, so without this bean the first poison record would fail
 * to be parked and would block its partition — the exact outcome the dead letter topic exists to
 * prevent.
 */
@Configuration
public class AlertTopicsConfig {

    /** Must match the suffix used by the recoverer in {@link KafkaConsumerConfig}. */
    private static final String ALERTS_DLT = Topics.DELAY_ALERTS + ".dlt";

    @Bean
    public NewTopic delayAlertsDeadLetterTopic() {
        return TopicBuilder.name(ALERTS_DLT)
                .partitions(1)
                .replicas((short) 1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(30).toMillis()))
                .build();
    }
}
