package in.transitpulse.processor.web;

import in.transitpulse.common.DelayClassifier;
import in.transitpulse.events.RouteDelayAggregate;
import in.transitpulse.processor.topology.DelayTopology;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Reads the topology's own state store directly, with no database in the path.
 *
 * <p>This is Kafka Streams' interactive queries: the windowed aggregation is already materialised
 * locally on the instance that owns the route's partition, so a "how late is route 29C right now"
 * question can be answered from memory. In a multi-instance deployment this endpoint would consult
 * {@code KafkaStreams#queryMetadataForKey} and forward to whichever instance owns the key; with a
 * single instance every key is local, so that hop is deliberately left out.
 */
@RestController
@RequestMapping("/api/delays")
public class DelayQueryController {

    private final StreamsBuilderFactoryBean streamsFactory;

    public DelayQueryController(StreamsBuilderFactoryBean streamsFactory) {
        this.streamsFactory = streamsFactory;
    }

    @GetMapping("/routes/{routeId}")
    public ResponseEntity<?> currentDelay(@PathVariable long routeId,
                                          @RequestParam(defaultValue = "60") int lookbackMinutes) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(503).body(
                    "The stream processor is not running yet; state is "
                            + (streams == null ? "not started" : streams.state()));
        }

        ReadOnlyWindowStore<String, RouteDelayAggregate> store = streams.store(
                StoreQueryParameters.fromNameAndType(
                        DelayTopology.DELAY_WINDOW_STORE, QueryableStoreTypes.windowStore()));

        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(lookbackMinutes));

        List<WindowView> windows = new ArrayList<>();
        try (WindowStoreIterator<RouteDelayAggregate> iterator =
                     store.fetch(String.valueOf(routeId), from, to)) {
            while (iterator.hasNext()) {
                KeyValue<Long, RouteDelayAggregate> entry = iterator.next();
                windows.add(WindowView.of(entry.key, entry.value));
            }
        }

        if (windows.isEmpty()) {
            return ResponseEntity.ok(new RouteDelayView(routeId, "no data in the last %d min".formatted(lookbackMinutes), List.of()));
        }

        WindowView latest = windows.getLast();
        String summary = "about %d min late across %d sample(s)".formatted(
                Math.round(latest.avgDelaySeconds() / 60.0), latest.sampleCount());
        return ResponseEntity.ok(new RouteDelayView(routeId, summary, windows));
    }

    /** Lists every route currently held in the window store, newest window first. */
    @GetMapping("/active")
    public ResponseEntity<?> activeRoutes(@RequestParam(defaultValue = "60") int lookbackMinutes) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || streams.state() != KafkaStreams.State.RUNNING) {
            return ResponseEntity.status(503).body("The stream processor is not running yet");
        }

        ReadOnlyWindowStore<String, RouteDelayAggregate> store = streams.store(
                StoreQueryParameters.fromNameAndType(
                        DelayTopology.DELAY_WINDOW_STORE, QueryableStoreTypes.windowStore()));

        Instant to = Instant.now();
        Instant from = to.minus(Duration.ofMinutes(lookbackMinutes));

        List<RouteSummary> summaries = new ArrayList<>();
        try (var iterator = store.fetchAll(from, to)) {
            while (iterator.hasNext()) {
                KeyValue<Windowed<String>, RouteDelayAggregate> entry = iterator.next();
                RouteDelayAggregate aggregate = entry.value;
                if (aggregate == null || aggregate.getSampleCount() == 0) {
                    continue;
                }
                double average = (double) aggregate.getSumDelaySeconds() / aggregate.getSampleCount();
                summaries.add(new RouteSummary(
                        aggregate.getRouteId(),
                        aggregate.getRouteNo(),
                        Math.round(average / 60.0),
                        aggregate.getVehicleIds().size(),
                        DelayClassifier.classify(average).name(),
                        entry.key.window().startTime()));
            }
        }
        return ResponseEntity.ok(summaries);
    }

    public record RouteDelayView(long routeId, String summary, List<WindowView> windows) {
    }

    public record WindowView(Instant windowStart,
                             double avgDelaySeconds,
                             int maxDelaySeconds,
                             long sampleCount,
                             int activeVehicles,
                             String level) {

        static WindowView of(long windowStartMillis, RouteDelayAggregate aggregate) {
            double average = aggregate.getSampleCount() == 0
                    ? 0
                    : (double) aggregate.getSumDelaySeconds() / aggregate.getSampleCount();
            return new WindowView(
                    Instant.ofEpochMilli(windowStartMillis),
                    average,
                    aggregate.getMaxDelaySeconds(),
                    aggregate.getSampleCount(),
                    aggregate.getVehicleIds().size(),
                    DelayClassifier.classify(average).name());
        }
    }

    public record RouteSummary(long routeId,
                               String routeNo,
                               long avgDelayMinutes,
                               int activeVehicles,
                               String level,
                               Instant windowStart) {
    }
}
