package in.transitpulse.processor.config;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import java.util.Map;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serde;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Serde plumbing for the topology.
 *
 * <p>Every Avro serde needs the Schema Registry URL and needs to know it is handling record values
 * rather than keys. Building them through one factory keeps that detail in a single place, where
 * getting it wrong is a compile-time-visible mistake instead of a runtime deserialisation failure.
 */
@Configuration
public class StreamsConfig {

    private final String schemaRegistryUrl;

    public StreamsConfig(@Value("${transit.kafka.schema-registry-url}") String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Bean
    public SerdeFactory serdeFactory() {
        return new SerdeFactory(schemaRegistryUrl);
    }

    /** Creates configured {@link SpecificAvroSerde} instances on demand. */
    public static class SerdeFactory {

        private final String schemaRegistryUrl;

        public SerdeFactory(String schemaRegistryUrl) {
            this.schemaRegistryUrl = schemaRegistryUrl;
        }

        public <T extends SpecificRecord> Serde<T> forValue() {
            SpecificAvroSerde<T> serde = new SpecificAvroSerde<>();
            serde.configure(
                    Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl),
                    false);
            return serde;
        }
    }
}
