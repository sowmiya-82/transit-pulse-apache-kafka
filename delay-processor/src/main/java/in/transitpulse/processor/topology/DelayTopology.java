package in.transitpulse.processor.topology;

import in.transitpulse.common.DelayClassifier;
import in.transitpulse.common.Topics;
import in.transitpulse.common.TransitTime;
import in.transitpulse.events.DelayAlert;
import in.transitpulse.events.RouteDelayAggregate;
import in.transitpulse.events.RouteDelaySnapshot;
import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.processor.config.ProcessorProperties;
import in.transitpulse.processor.config.StreamsConfig.SerdeFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueBytesStoreSupplier;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The heart of Transit Pulse: raw arrivals in, commuter-grade delay intelligence out.
 *
 * <pre>
 *   stop-arrivals ──▶ dedupe (state store) ──▶ sanity filter ──▶ rekey by route
 *                                                                     │
 *                                                          windowed aggregation
 *                                                                     │
 *                                          ┌──────────────────────────┴───────────────────┐
 *                                          ▼                                              ▼
 *                              every update (live view)                    only final results (alerts)
 *                                          │                                              │
 *                              enrich via route KTable                          threshold + corroboration
 *                                          │                                              │
 *                                          ▼                                              ▼
 *                                    route-delays                                   delay-alerts
 * </pre>
 *
 * <p>The split is the interesting part. The dashboard wants continuous updates and tolerates a
 * figure that moves. Alerts want the opposite: one settled statement per window, because a push
 * notification cannot be retracted. {@code suppress} is what buys that difference, and it is the
 * reason both branches can share one aggregation instead of computing the numbers twice.
 */
@Configuration
public class DelayTopology {

    private static final Logger log = LoggerFactory.getLogger(DelayTopology.class);

    /** Windowed aggregation state; also the store the REST layer queries interactively. */
    public static final String DELAY_WINDOW_STORE = "route-delay-windows";

    private final ProcessorProperties properties;
    private final SerdeFactory serdes;

    public DelayTopology(ProcessorProperties properties, SerdeFactory serdes) {
        this.properties = properties;
        this.serdes = serdes;
    }

    @Bean
    public KStream<String, StopArrival> delayPipeline(StreamsBuilder builder) {
        Serde<StopArrival> arrivalSerde = serdes.forValue();
        Serde<RouteDelayAggregate> aggregateSerde = serdes.forValue();
        Serde<RouteDelaySnapshot> snapshotSerde = serdes.forValue();
        Serde<RouteMetadata> metadataSerde = serdes.forValue();
        Serde<DelayAlert> alertSerde = serdes.forValue();

        registerDedupeStore(builder);

        // Route reference data as a table: the newest record per route wins, which is exactly what
        // the compacted source topic already guarantees.
        KTable<String, RouteMetadata> routes = builder.table(
                Topics.ROUTE_METADATA,
                Consumed.with(Serdes.String(), metadataSerde),
                Materialized.as("route-metadata-store"));

        KStream<String, StopArrival> observedArrivals = builder
                .stream(Topics.STOP_ARRIVALS,
                        Consumed.with(Serdes.String(), arrivalSerde)
                                .withTimestampExtractor(new ArrivalTimeExtractor()))
                .process(() -> new ArrivalDeduplicator(properties.dedupeRetention()),
                        ArrivalDeduplicator.STORE_NAME)
                .filter((vehicleId, arrival) -> isPlausible(arrival));

        // Rekey from vehicle to route. This forces a repartition, and that is the point: delay is a
        // property of a route, so every arrival on a route must reach the same task to be averaged.
        KTable<Windowed<String>, RouteDelayAggregate> windowed = observedArrivals
                .selectKey((vehicleId, arrival) -> String.valueOf(arrival.getRouteId()))
                .groupByKey(Grouped.with("arrivals-by-route", Serdes.String(), arrivalSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(properties.windowSize(), properties.windowGrace()))
                .aggregate(
                        DelayTopology::emptyAggregate,
                        (routeId, arrival, aggregate) -> accumulate(aggregate, arrival),
                        Materialized.<String, RouteDelayAggregate, WindowStore<Bytes, byte[]>>as(DELAY_WINDOW_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(aggregateSerde));

        publishLiveSnapshots(windowed, routes, snapshotSerde, metadataSerde);
        publishSettledAlerts(windowed, routes, alertSerde, metadataSerde);

        return observedArrivals;
    }

    /**
     * Live branch: emits on every update so the dashboard moves as buses report, then enriches each
     * snapshot with the route's human-readable name via a stream-table join.
     */
    private void publishLiveSnapshots(KTable<Windowed<String>, RouteDelayAggregate> windowed,
                                      KTable<String, RouteMetadata> routes,
                                      Serde<RouteDelaySnapshot> snapshotSerde,
                                      Serde<RouteMetadata> metadataSerde) {
        windowed.toStream()
                .map((window, aggregate) -> KeyValue.pair(window.key(), toSnapshot(window, aggregate)))
                .filter((routeId, snapshot) -> snapshot != null)
                // Left join, not inner: a delay figure is still useful for a route whose metadata
                // has not arrived yet. An inner join would silently drop those routes.
                .leftJoin(routes,
                        DelayTopology::withRouteName,
                        Joined.with(Serdes.String(), snapshotSerde, metadataSerde))
                .to(Topics.ROUTE_DELAYS, Produced.with(Serdes.String(), snapshotSerde));
    }

    /**
     * Alert branch: one settled result per window, filtered down to delays a commuter should act on.
     */
    private void publishSettledAlerts(KTable<Windowed<String>, RouteDelayAggregate> windowed,
                                      KTable<String, RouteMetadata> routes,
                                      Serde<DelayAlert> alertSerde,
                                      Serde<RouteMetadata> metadataSerde) {
        windowed
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .filter((window, aggregate) -> aggregate != null
                        && aggregate.getSampleCount() >= properties.minSamplesForAlert())
                .map((window, aggregate) -> KeyValue.pair(window.key(), toAlert(window, aggregate)))
                .filter((routeId, alert) -> alert != null && DelayClassifier.isAlertworthy(alert.getDelayLevel()))
                // Same left join as the live branch: a commuter reads "Perambur B.T TO Besant
                // Nagar" far more easily than a route id, but a missing name must not lose the alert.
                .leftJoin(routes,
                        DelayTopology::withRouteName,
                        Joined.with(Serdes.String(), alertSerde, metadataSerde))
                .peek((routeId, alert) -> log.info("Alert: {}", alert.getHeadline()))
                .to(Topics.DELAY_ALERTS, Produced.with(Serdes.String(), alertSerde));
    }

    private void registerDedupeStore(StreamsBuilder builder) {
        KeyValueBytesStoreSupplier supplier = Stores.persistentKeyValueStore(ArrivalDeduplicator.STORE_NAME);
        StoreBuilder<KeyValueStore<String, Long>> store = Stores.keyValueStoreBuilder(
                supplier, Serdes.String(), Serdes.Long());
        builder.addStateStore(store);
    }

    /**
     * Guards against clock skew and data errors upstream. A bus is not four hours late; a device
     * whose clock is wrong will say it is, and one such record can poison a whole window's average.
     */
    private boolean isPlausible(StopArrival arrival) {
        if (arrival == null || arrival.getDelaySeconds() == null || !arrival.getStopCovered()) {
            return false;
        }
        int limitSeconds = properties.maxPlausibleDelayMinutes() * 60;
        return Math.abs(arrival.getDelaySeconds()) <= limitSeconds;
    }

    private static RouteDelayAggregate emptyAggregate() {
        return RouteDelayAggregate.newBuilder()
                .setRouteId(0L)
                .setRouteNo("")
                .setSumDelaySeconds(0L)
                .setSampleCount(0L)
                .setMaxDelaySeconds(Integer.MIN_VALUE)
                .setVehicleIds(List.of())
                .build();
    }

    private static RouteDelayAggregate accumulate(RouteDelayAggregate aggregate, StopArrival arrival) {
        int delay = arrival.getDelaySeconds();

        List<Long> vehicles = new ArrayList<>(aggregate.getVehicleIds());
        if (!vehicles.contains(arrival.getVehicleId())) {
            vehicles.add(arrival.getVehicleId());
        }

        return RouteDelayAggregate.newBuilder()
                .setRouteId(arrival.getRouteId())
                .setRouteNo(arrival.getRouteNo())
                .setSumDelaySeconds(aggregate.getSumDelaySeconds() + delay)
                .setSampleCount(aggregate.getSampleCount() + 1)
                .setMaxDelaySeconds(Math.max(aggregate.getMaxDelaySeconds(), delay))
                .setVehicleIds(vehicles)
                .build();
    }

    private static RouteDelaySnapshot toSnapshot(Windowed<String> window, RouteDelayAggregate aggregate) {
        if (aggregate == null || aggregate.getSampleCount() == 0) {
            return null;
        }
        double average = (double) aggregate.getSumDelaySeconds() / aggregate.getSampleCount();

        return RouteDelaySnapshot.newBuilder()
                .setRouteId(aggregate.getRouteId())
                .setRouteNo(aggregate.getRouteNo())
                .setRouteName(null)
                .setWindowStart(window.window().startTime())
                .setWindowEnd(window.window().endTime())
                .setAvgDelaySeconds(average)
                .setMaxDelaySeconds(aggregate.getMaxDelaySeconds())
                .setSampleCount(aggregate.getSampleCount())
                .setActiveVehicles(aggregate.getVehicleIds().size())
                .setDelayLevel(DelayClassifier.classify(average))
                .setComputedAt(Instant.now())
                .build();
    }

    private static RouteDelaySnapshot withRouteName(RouteDelaySnapshot snapshot, RouteMetadata metadata) {
        if (metadata == null) {
            return snapshot;
        }
        snapshot.setRouteName(metadata.getRouteName());
        return snapshot;
    }

    private static DelayAlert withRouteName(DelayAlert alert, RouteMetadata metadata) {
        if (metadata == null) {
            return alert;
        }
        alert.setRouteName(metadata.getRouteName());
        return alert;
    }

    private static DelayAlert toAlert(Windowed<String> window, RouteDelayAggregate aggregate) {
        RouteDelaySnapshot snapshot = toSnapshot(window, aggregate);
        if (snapshot == null) {
            return null;
        }

        long delayMinutes = Math.round(snapshot.getAvgDelaySeconds() / 60.0);
        String headline = "Route %s is running about %d min late (%d bus%s reporting since %s)".formatted(
                snapshot.getRouteNo(),
                delayMinutes,
                snapshot.getActiveVehicles(),
                snapshot.getActiveVehicles() == 1 ? "" : "es",
                TransitTime.formatClock(snapshot.getWindowStart()));

        return DelayAlert.newBuilder()
                // Deterministic id: replaying the topic regenerates the same alert rather than a new one.
                .setAlertId("%d:%d:%s".formatted(
                        snapshot.getRouteId(),
                        snapshot.getWindowStart().toEpochMilli(),
                        snapshot.getDelayLevel()))
                .setRouteId(snapshot.getRouteId())
                .setRouteNo(snapshot.getRouteNo())
                .setRouteName(snapshot.getRouteName())
                .setDelayLevel(snapshot.getDelayLevel())
                .setAvgDelaySeconds(snapshot.getAvgDelaySeconds())
                .setMaxDelaySeconds(snapshot.getMaxDelaySeconds())
                .setActiveVehicles(snapshot.getActiveVehicles())
                .setHeadline(headline)
                .setWindowStart(snapshot.getWindowStart())
                .setWindowEnd(snapshot.getWindowEnd())
                .setTriggeredAt(Instant.now())
                .build();
    }
}
