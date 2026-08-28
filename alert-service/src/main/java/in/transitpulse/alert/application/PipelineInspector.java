package in.transitpulse.alert.application;

import in.transitpulse.common.Topics;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

/**
 * Reads the real shape of the pipeline out of Kafka, for the flow diagram on the dashboard.
 *
 * <p>The point of the diagram is that it is not a drawing. Every partition bar is an actual end
 * offset from the broker and the lag figure is this service's own committed position, so a reader
 * can watch records accumulate per partition and see the uneven spread that keying by
 * {@code vehicleId} produces.
 *
 * <p>One {@link AdminClient} is held open for the life of the service. Creating one per request
 * would open and tear down broker connections on a timer, which is a lot of churn for a screen that
 * refreshes every few seconds.
 */
@Service
public class PipelineInspector implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(PipelineInspector.class);

    private static final int TIMEOUT_SECONDS = 5;

    /** The topics worth drawing, in pipeline order, with the stage each belongs to. */
    private static final List<TopicStage> STAGES = List.of(
            new TopicStage(Topics.VEHICLE_POSITIONS, "ingest", "Raw GPS positions", "vehicleId"),
            new TopicStage(Topics.STOP_ARRIVALS, "ingest", "Arrivals vs timetable", "vehicleId"),
            new TopicStage(Topics.ROUTE_METADATA, "ingest", "Route names (compacted)", "routeId"),
            new TopicStage(Topics.ROUTE_DELAYS, "process", "Windowed delay per route", "routeId"),
            new TopicStage(Topics.DELAY_ALERTS, "process", "Settled alerts", "routeId"),
            new TopicStage(Topics.INGEST_DLQ, "ingest", "Unparseable payloads", "vehicleId"));

    private final AdminClient admin;
    private final String consumerGroup;

    public PipelineInspector(KafkaAdmin kafkaAdmin,
                             @Value("${transit.alert.consumer-group}") String consumerGroup) {
        this.admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        this.consumerGroup = consumerGroup;
    }

    public PipelineView describe() {
        List<TopicView> topics = new ArrayList<>();
        Map<TopicPartition, Long> committed = committedOffsets();

        for (TopicStage stage : STAGES) {
            try {
                topics.add(describeTopic(stage, committed));
            } catch (Exception e) {
                // A topic that does not exist yet is normal on a cold stack, not an error worth
                // failing the whole diagram over.
                log.debug("Could not describe {}: {}", stage.topic(), e.toString());
                topics.add(new TopicView(stage.topic(), stage.stage(), stage.purpose(), stage.key(),
                        List.of(), 0, null, false));
            }
        }

        return new PipelineView(topics, Instant.now());
    }

    private TopicView describeTopic(TopicStage stage, Map<TopicPartition, Long> committed) throws Exception {
        var description = admin.describeTopics(List.of(stage.topic()))
                .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .get(stage.topic());

        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        description.partitions().forEach(p ->
                request.put(new TopicPartition(stage.topic(), p.partition()), OffsetSpec.latest()));

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                admin.listOffsets(request).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        List<PartitionView> partitions = new ArrayList<>();
        long total = 0;
        Long lag = null;

        for (var entry : ends.entrySet()) {
            long end = entry.getValue().offset();
            total += end;

            Long consumed = committed.get(entry.getKey());
            if (consumed != null) {
                lag = (lag == null ? 0 : lag) + Math.max(0, end - consumed);
            }

            partitions.add(new PartitionView(entry.getKey().partition(), end, consumed));
        }

        partitions.sort((a, b) -> Integer.compare(a.partition(), b.partition()));
        return new TopicView(stage.topic(), stage.stage(), stage.purpose(), stage.key(),
                partitions, total, lag, true);
    }

    /** This service's own committed positions, so the diagram can show real consumer lag. */
    private Map<TopicPartition, Long> committedOffsets() {
        try {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin
                    .listConsumerGroupOffsets(consumerGroup)
                    .partitionsToOffsetAndMetadata()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<TopicPartition, Long> out = new HashMap<>();
            offsets.forEach((tp, meta) -> {
                if (meta != null) {
                    out.put(tp, meta.offset());
                }
            });
            return out;
        } catch (Exception e) {
            log.debug("Could not read consumer group offsets: {}", e.toString());
            return Map.of();
        }
    }

    @Override
    public void destroy() {
        admin.close();
    }

    private record TopicStage(String topic, String stage, String purpose, String key) { }

    public record PartitionView(int partition, long endOffset, Long committedOffset) { }

    public record TopicView(String topic,
                            String stage,
                            String purpose,
                            String key,
                            List<PartitionView> partitions,
                            long totalRecords,
                            Long consumerLag,
                            boolean available) { }

    public record PipelineView(List<TopicView> topics, Instant generatedAt) { }
}
