package in.transitpulse.processor.config;

import org.apache.kafka.streams.KafkaStreams;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

/**
 * Reports the topology's actual state through {@code /actuator/health}.
 *
 * <p>Without this the service looks healthy as long as its HTTP port answers, which it happily
 * does while the Streams client sits in {@code ERROR} and no data is being processed at all. An
 * orchestrator would never restart it and nobody would be paged.
 *
 * <p>{@code REBALANCING} is reported as healthy on purpose: it is a normal, transient state during
 * startup and scaling, and failing the check there would cause restart loops that prevent the
 * rebalance from ever completing.
 */
@Component
public class StreamsHealthIndicator implements HealthIndicator {

    private final StreamsBuilderFactoryBean streamsFactory;

    public StreamsHealthIndicator(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    @Override
    public Health health() {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null) {
            return Health.down().withDetail("state", "NOT_STARTED").build();
        }

        KafkaStreams.State state = streams.state();
        Health.Builder builder = switch (state) {
            case RUNNING, REBALANCING -> Health.up();
            case CREATED, PENDING_SHUTDOWN, PENDING_ERROR -> Health.unknown();
            case ERROR, NOT_RUNNING -> Health.down();
        };

        return builder
                .withDetail("state", state.name())
                .withDetail("threads", streams.metadataForLocalThreads().size())
                .build();
    }
}
