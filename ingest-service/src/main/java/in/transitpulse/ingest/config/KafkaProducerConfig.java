package in.transitpulse.ingest.config;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.util.HashMap;
import java.util.Map;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * Producer wiring, with the durability settings stated explicitly rather than inherited.
 *
 * <p>Keys are Strings across every topic in this system. Numeric ids would be more type-honest,
 * but string keys keep the topics readable in Kafka UI, console tools and Connect sinks without a
 * deserialiser, and the partitioning behaviour (murmur2 over the key bytes) is identical.
 */
@Configuration
public class KafkaProducerConfig {

    private final KafkaProperties kafkaProperties;
    private final String schemaRegistryUrl;

    public KafkaProducerConfig(KafkaProperties kafkaProperties,
                               @Value("${transit.kafka.schema-registry-url}") String schemaRegistryUrl) {
        this.kafkaProperties = kafkaProperties;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Bean
    public ProducerFactory<String, SpecificRecord> avroProducerFactory() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(AbstractKafkaSchemaSerDeConfig.AUTO_REGISTER_SCHEMAS, true);

        // No silent data loss: wait for all in-sync replicas before considering a write done.
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Idempotence turns a retry storm into exactly-one-copy-per-record on the broker side.
        // It also pins max.in.flight <= 5 and retries to MAX_VALUE, which preserves per-key order.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Small batching window. The feed arrives in bursts of a few hundred records per poll, so
        // a few milliseconds of linger buys real compression and throughput at negligible latency.
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 64 * 1024);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        // Fail loudly instead of blocking a scheduler thread forever when the broker is unreachable.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, SpecificRecord> avroKafkaTemplate(
            ProducerFactory<String, SpecificRecord> avroProducerFactory) {
        KafkaTemplate<String, SpecificRecord> template = new KafkaTemplate<>(avroProducerFactory);
        template.setObservationEnabled(true);
        return template;
    }

    /**
     * The dead letter topic carries raw text, not Avro: a payload lands there precisely because it
     * could not be parsed into a schema, so demanding a schema to store it would be circular.
     */
    @Bean
    public KafkaTemplate<String, String> dlqKafkaTemplate() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }
}
