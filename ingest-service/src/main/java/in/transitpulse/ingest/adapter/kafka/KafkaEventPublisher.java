package in.transitpulse.ingest.adapter.kafka;

import in.transitpulse.common.Topics;
import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.domain.EventPublisherPort;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Kafka implementation of the outbound port.
 *
 * <p>Sends are asynchronous and never block the polling threads. Delivery is confirmed in a
 * callback: a failed send increments a metric and logs the key, rather than being swallowed by an
 * ignored future — silent send failures are the classic way a pipeline appears healthy while
 * losing data.
 */
@Component
public class KafkaEventPublisher implements EventPublisherPort {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);

    private final KafkaTemplate<String, SpecificRecord> avroTemplate;
    private final KafkaTemplate<String, String> stringTemplate;
    private final Counter published;
    private final Counter failed;
    private final Counter deadLettered;

    public KafkaEventPublisher(KafkaTemplate<String, SpecificRecord> avroKafkaTemplate,
                               KafkaTemplate<String, String> dlqKafkaTemplate,
                               MeterRegistry meters) {
        this.avroTemplate = avroKafkaTemplate;
        this.stringTemplate = dlqKafkaTemplate;
        this.published = Counter.builder("transit.events.published").register(meters);
        this.failed = Counter.builder("transit.events.failed").register(meters);
        this.deadLettered = Counter.builder("transit.events.dead.lettered").register(meters);
    }

    @Override
    public void publishPosition(VehiclePosition position) {
        // Keyed by vehicle: every observation of one bus lands on one partition, in order.
        send(Topics.VEHICLE_POSITIONS, String.valueOf(position.getVehicleId()), position);
    }

    @Override
    public void publishArrival(StopArrival arrival) {
        send(Topics.STOP_ARRIVALS, String.valueOf(arrival.getVehicleId()), arrival);
    }

    @Override
    public void publishRouteMetadata(RouteMetadata metadata) {
        // Keyed by route so log compaction retains exactly one current record per route.
        send(Topics.ROUTE_METADATA, String.valueOf(metadata.getRouteId()), metadata);
    }

    @Override
    public void publishToDeadLetter(String key, String payload, String reason) {
        ProducerRecord<String, String> record = new ProducerRecord<>(Topics.INGEST_DLQ, key, payload);
        // Failure context travels as headers so the payload stays exactly as received and can be replayed verbatim.
        record.headers().add("x-failure-reason", reason.getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-failed-at", String.valueOf(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8));

        stringTemplate.send(record).whenComplete((result, error) -> {
            if (error != null) {
                log.error("Could not write to the dead letter topic for key {}", key, error);
            } else {
                deadLettered.increment();
            }
        });
    }

    private void send(String topic, String key, SpecificRecord value) {
        avroTemplate.send(topic, key, value).whenComplete((result, error) -> {
            if (error != null) {
                failed.increment();
                log.error("Failed to publish to {} with key {}", topic, key, error);
            } else {
                published.increment();
            }
        });
    }
}
