package in.transitpulse.ingest.adapter.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import in.transitpulse.common.Topics;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * End-to-end publish against a real broker in Docker.
 *
 * <p>Tagged {@code integration} and excluded from the default build, because a test suite that
 * silently requires Docker is a test suite that fails for the next person who clones the repo.
 * Run it with {@code mvn verify -Pintegration}.
 *
 * <p>Schema Registry is mocked in-process via the {@code mock://} scheme rather than run as a
 * container: the serialisation path being tested here is identical, and the container is not.
 */
@Tag("integration")
class KafkaEventPublisherIT {

    private static final String MOCK_REGISTRY = "mock://ingest-publisher-it";

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    private static KafkaEventPublisher publisher;
    private static KafkaConsumer<String, SpecificRecord> consumer;

    @BeforeAll
    static void startBroker() {
        KAFKA.start();

        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        producerProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_REGISTRY);
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        KafkaTemplate<String, SpecificRecord> avroTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        Map<String, Object> dlqProps = new HashMap<>();
        dlqProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        dlqProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        dlqProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> dlqTemplate =
                new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(dlqProps));

        publisher = new KafkaEventPublisher(avroTemplate, dlqTemplate, new SimpleMeterRegistry());

        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "publisher-it");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        consumerProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_REGISTRY);
        consumerProps.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        consumer = new KafkaConsumer<>(consumerProps);
        consumer.subscribe(List.of(Topics.VEHICLE_POSITIONS, Topics.STOP_ARRIVALS));
    }

    @AfterAll
    static void stopBroker() {
        if (consumer != null) {
            consumer.close();
        }
        KAFKA.stop();
    }

    @Test
    @DisplayName("an Avro event survives a real round trip and lands on the key it was published with")
    void publishesAndRoundTripsThroughABroker() {
        Instant observedAt = Instant.parse("2026-08-22T17:12:23Z");

        publisher.publishPosition(VehiclePosition.newBuilder()
                .setVehicleId(3887L)
                .setVehicleNumber("K0076")
                .setRouteId(32739L)
                .setRouteNo("29C R1")
                .setServiceType("Ordinary")
                .setLatitude(12.9976)
                .setLongitude(80.2567)
                .setHeading(0)
                .setCrowdLevel(1)
                .setTripPosition(1)
                .setObservedAt(observedAt)
                .setIngestedAt(observedAt.plusSeconds(5))
                .build());

        publisher.publishArrival(StopArrival.newBuilder()
                .setRouteId(32739L)
                .setRouteNo("29C R1")
                .setStationId(6839L)
                .setStationName("PERAMBUR B.T")
                .setVehicleId(3887L)
                .setVehicleNumber("K0076")
                .setServiceDate(LocalDate.of(2026, 8, 22))
                .setScheduledMinuteOfDay(19 * 60 + 56)
                .setActualMinuteOfDay(20 * 60 + 17)
                .setDelaySeconds(21 * 60)
                .setStopCovered(true)
                .setDistanceOnRouteKm(0.0)
                .setArrivedAt(observedAt.minusSeconds(600))
                .setObservedAt(observedAt)
                .setIngestedAt(observedAt.plusSeconds(5))
                .build());

        List<ConsumerRecord<String, SpecificRecord>> received = new CopyOnWriteArrayList<>();

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            consumer.poll(Duration.ofMillis(500)).forEach(received::add);
            assertThat(received).hasSize(2);
        });

        // Both events are keyed by vehicle, which is what guarantees per-bus ordering.
        assertThat(received).allSatisfy(record -> assertThat(record.key()).isEqualTo("3887"));

        VehiclePosition position = (VehiclePosition) received.stream()
                .filter(record -> record.topic().equals(Topics.VEHICLE_POSITIONS))
                .findFirst().orElseThrow().value();
        assertThat(position.getVehicleNumber()).isEqualTo("K0076");
        assertThat(position.getObservedAt()).isEqualTo(observedAt);

        StopArrival arrival = (StopArrival) received.stream()
                .filter(record -> record.topic().equals(Topics.STOP_ARRIVALS))
                .findFirst().orElseThrow().value();
        assertThat(arrival.getDelaySeconds()).isEqualTo(21 * 60);
    }
}
