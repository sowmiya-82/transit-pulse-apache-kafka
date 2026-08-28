package in.transitpulse.alert.config;

import in.transitpulse.events.DelayAlert;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Consumer wiring for the alert feed.
 *
 * <p>Two settings here carry most of the weight. {@code read_committed} is required because the
 * upstream Streams topology writes transactionally under exactly-once: without it this service
 * would read records from transactions that later aborted, and would alert commuters about delays
 * that were rolled back. And auto-commit is off, so an offset advances only after the record has
 * actually been handled — at-least-once delivery, with idempotency handled in the database.
 */
@Configuration
public class KafkaConsumerConfig {

    private final KafkaProperties kafkaProperties;
    private final String schemaRegistryUrl;

    public KafkaConsumerConfig(KafkaProperties kafkaProperties,
                               @Value("${transit.kafka.schema-registry-url}") String schemaRegistryUrl) {
        this.kafkaProperties = kafkaProperties;
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    @Bean
    public ConsumerFactory<String, DelayAlert> alertConsumerFactory() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties(null));

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        // Deserialise into the generated DelayAlert class rather than a GenericRecord.
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Small batches keep rebalances quick and make the poll loop's work predictable.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, DelayAlert> alertListenerContainerFactory(
            ConsumerFactory<String, DelayAlert> alertConsumerFactory,
            DefaultErrorHandler alertErrorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, DelayAlert> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(alertConsumerFactory);
        // One consumer per partition at most; more threads than partitions just leaves some idle.
        factory.setConcurrency(3);
        factory.setCommonErrorHandler(alertErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    /**
     * Retry a handful of times with growing backoff, then move the record aside so one poison
     * message cannot block its partition forever.
     */
    @Bean
    public DefaultErrorHandler alertErrorHandler(KafkaTemplate<Object, Object> deadLetterTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                deadLetterTemplate,
                // Partition -1 lets the producer pick. Mirroring the source partition would break
                // the moment the dead letter topic has a different partition count.
                (record, exception) -> new TopicPartition(record.topic() + ".dlt", -1));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(30_000L);

        return new DefaultErrorHandler(recoverer, backOff);
    }

    /**
     * The dead letter template has to serialise two quite different things: a successfully
     * deserialised {@link DelayAlert} that failed later in processing, and the raw bytes of a
     * record that never deserialised at all. Delegating by type covers both without one path
     * corrupting the other.
     */
    @Bean
    public KafkaTemplate<Object, Object> deadLetterTemplate() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));

        KafkaAvroSerializer avroSerializer = new KafkaAvroSerializer();
        avroSerializer.configure(
                Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl), false);

        // Values: an Avro record when processing failed after deserialising, raw bytes when the
        // record never deserialised at all.
        Map<Class<?>, Serializer<?>> valueDelegates = new LinkedHashMap<>();
        valueDelegates.put(byte[].class, new ByteArraySerializer());
        valueDelegates.put(SpecificRecord.class, avroSerializer);

        // Keys: usually a String, but a key that failed to deserialise also arrives as bytes.
        Map<Class<?>, Serializer<?>> keyDelegates = new LinkedHashMap<>();
        keyDelegates.put(byte[].class, new ByteArraySerializer());
        keyDelegates.put(String.class, new StringSerializer());

        // assignable = true so subclasses match their registered supertype (every generated Avro
        // class is a SpecificRecord, and none of them are registered individually).
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                props,
                new DelegatingByTypeSerializer(keyDelegates, true),
                new DelegatingByTypeSerializer(valueDelegates, true)));
    }
}
