package in.transitpulse.processor.topology;

import static org.assertj.core.api.Assertions.assertThat;

import in.transitpulse.common.Topics;
import in.transitpulse.events.DelayAlert;
import in.transitpulse.events.DelayLevel;
import in.transitpulse.events.RouteDelaySnapshot;
import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.processor.config.ProcessorProperties;
import in.transitpulse.processor.config.StreamsConfig.SerdeFactory;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Drives the real topology through {@link TopologyTestDriver}: no broker, no Docker, millisecond
 * runtime, and full control over event time.
 *
 * <p>Controlling event time is the point. Windowing, suppression and late-arrival handling are
 * impossible to test honestly against wall-clock time, and they are exactly the parts of a Streams
 * application most likely to be subtly wrong.
 */
class DelayTopologyTest {

    /**
     * The {@code mock://} scheme gives every serde an in-process Schema Registry keyed by this
     * name, so schemas resolve without a running registry.
     */
    private static final String MOCK_REGISTRY = "mock://transit-topology-test";

    private static final long ROUTE_ID = 32739L;
    private static final String ROUTE_KEY = String.valueOf(ROUTE_ID);
    private static final Instant START = Instant.parse("2026-08-22T09:00:00Z");

    private TopologyTestDriver driver;
    private TestInputTopic<String, StopArrival> arrivals;
    private TestInputTopic<String, RouteMetadata> routes;
    private TestOutputTopic<String, RouteDelaySnapshot> delays;
    private TestOutputTopic<String, DelayAlert> alerts;

    private final SerdeFactory serdes = new SerdeFactory(MOCK_REGISTRY);

    @BeforeEach
    void setUp() {
        ProcessorProperties properties = new ProcessorProperties(
                Duration.ofMinutes(15),  // window
                Duration.ofMinutes(3),   // grace
                Duration.ofHours(6),     // dedupe retention
                180,                     // max plausible delay
                3);                      // minimum samples before alerting

        StreamsBuilder builder = new StreamsBuilder();
        new DelayTopology(properties, serdes).delayPipeline(builder);

        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "delay-topology-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        config.put("schema.registry.url", MOCK_REGISTRY);
        // Keep RocksDB state inside the build directory rather than the OS temp folder, which
        // Streams rightly warns can be cleared underneath a running topology.
        config.put(StreamsConfig.STATE_DIR_CONFIG, "target/kafka-streams-test");

        driver = new TopologyTestDriver(builder.build(), config);

        Serde<StopArrival> arrivalSerde = serdes.forValue();
        Serde<RouteMetadata> metadataSerde = serdes.forValue();
        Serde<RouteDelaySnapshot> snapshotSerde = serdes.forValue();
        Serde<DelayAlert> alertSerde = serdes.forValue();

        arrivals = driver.createInputTopic(Topics.STOP_ARRIVALS,
                Serdes.String().serializer(), arrivalSerde.serializer());
        routes = driver.createInputTopic(Topics.ROUTE_METADATA,
                Serdes.String().serializer(), metadataSerde.serializer());
        delays = driver.createOutputTopic(Topics.ROUTE_DELAYS,
                Serdes.String().deserializer(), snapshotSerde.deserializer());
        alerts = driver.createOutputTopic(Topics.DELAY_ALERTS,
                Serdes.String().deserializer(), alertSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    @DisplayName("averages delay per route and emits a live snapshot")
    void aggregatesDelayAcrossBuses() {
        publishRoute();
        sendArrival(1001L, 6839L, 600, START);           // 10 min late
        sendArrival(1002L, 6840L, 1200, START.plusSeconds(60)); // 20 min late

        List<RouteDelaySnapshot> emitted = delays.readValuesToList();

        assertThat(emitted).isNotEmpty();
        RouteDelaySnapshot latest = emitted.getLast();
        assertThat(latest.getAvgDelaySeconds()).isEqualTo(900.0); // (600 + 1200) / 2
        assertThat(latest.getMaxDelaySeconds()).isEqualTo(1200);
        assertThat(latest.getSampleCount()).isEqualTo(2);
        assertThat(latest.getActiveVehicles()).isEqualTo(2);
        assertThat(latest.getDelayLevel()).isEqualTo(DelayLevel.MODERATE);
    }

    @Test
    @DisplayName("enriches snapshots with the route name via the stream-table join")
    void joinsRouteMetadata() {
        publishRoute();
        sendArrival(1001L, 6839L, 600, START);

        RouteDelaySnapshot snapshot = delays.readValuesToList().getLast();

        assertThat(snapshot.getRouteName()).isEqualTo("Perambur B.T TO Besant Nagar");
    }

    @Test
    @DisplayName("still reports a delay when route metadata has not arrived yet")
    void leftJoinKeepsUnknownRoutes() {
        // No metadata published at all: an inner join would silently swallow this route.
        sendArrival(1001L, 6839L, 900, START);

        List<RouteDelaySnapshot> emitted = delays.readValuesToList();

        assertThat(emitted).isNotEmpty();
        assertThat(emitted.getLast().getRouteName()).isNull();
        assertThat(emitted.getLast().getAvgDelaySeconds()).isEqualTo(900.0);
    }

    @Test
    @DisplayName("counts one bus reaching one stop exactly once, however often the feed repeats it")
    void deduplicatesRepeatedArrivals() {
        publishRoute();

        // The same real-world arrival, delivered three times as the upstream re-serves it.
        sendArrival(1001L, 6839L, 600, START);
        sendArrival(1001L, 6839L, 600, START.plusSeconds(30));
        sendArrival(1001L, 6839L, 600, START.plusSeconds(60));

        RouteDelaySnapshot snapshot = delays.readValuesToList().getLast();

        assertThat(snapshot.getSampleCount()).isEqualTo(1);
        assertThat(snapshot.getActiveVehicles()).isEqualTo(1);
    }

    @Test
    @DisplayName("discards implausible delays instead of letting them poison the average")
    void filtersOutClockSkew() {
        publishRoute();
        sendArrival(1001L, 6839L, 600, START);
        sendArrival(1002L, 6840L, 240 * 60, START.plusSeconds(30)); // four hours: a broken clock

        RouteDelaySnapshot snapshot = delays.readValuesToList().getLast();

        assertThat(snapshot.getSampleCount()).isEqualTo(1);
        assertThat(snapshot.getAvgDelaySeconds()).isEqualTo(600.0);
    }

    @Test
    @DisplayName("raises an alert only once the window closes, and only with enough corroboration")
    void emitsSuppressedAlertsAfterTheWindowCloses() {
        publishRoute();

        // Three buses, all badly late, inside one 15-minute window.
        sendArrival(1001L, 6839L, 1500, START);
        sendArrival(1002L, 6840L, 1560, START.plusSeconds(60));
        sendArrival(1003L, 6841L, 1620, START.plusSeconds(120));

        // Nothing yet: suppression holds the result until the window and its grace period pass.
        assertThat(alerts.isEmpty()).isTrue();

        // Advance stream time past window end (15 min) plus grace (3 min).
        sendArrival(1004L, 6899L, 300, START.plus(Duration.ofMinutes(20)));

        List<DelayAlert> raised = alerts.readValuesToList();

        assertThat(raised).hasSize(1);
        DelayAlert alert = raised.getFirst();
        assertThat(alert.getDelayLevel()).isEqualTo(DelayLevel.SEVERE);
        assertThat(alert.getActiveVehicles()).isEqualTo(3);
        assertThat(alert.getHeadline()).contains("29C").contains("26 min late");
        // Enriched by the same left join the live branch uses.
        assertThat(alert.getRouteName()).isEqualTo("Perambur B.T TO Besant Nagar");
    }

    @Test
    @DisplayName("stays quiet when only one bus is having a bad day")
    void doesNotAlertWithoutCorroboration() {
        publishRoute();

        sendArrival(1001L, 6839L, 1800, START); // Severely late, but the only sample.

        sendArrival(1002L, 6899L, 60, START.plus(Duration.ofMinutes(20))); // Close the window.

        assertThat(alerts.isEmpty()).isTrue();
    }

    @Test
    @DisplayName("windows on when the bus arrived, not on when the feed told us")
    void windowsOnArrivalTimeNotObservationTime() {
        publishRoute();

        // Every arrival here is stamped three hours late by sendArrival, and the record timestamp
        // carries that late observation. If the topology used it, these would land in a window
        // three hours ahead and the assertion below would find nothing in the arrival window.
        sendArrival(1001L, 6839L, 600, START);
        sendArrival(1002L, 6840L, 900, START.plusSeconds(60));

        RouteDelaySnapshot snapshot = delays.readValuesToList().getLast();

        assertThat(snapshot.getWindowStart()).isBeforeOrEqualTo(START);
        assertThat(snapshot.getWindowEnd()).isAfter(START);
        assertThat(snapshot.getSampleCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("keeps a mildly late route out of the alert stream entirely")
    void doesNotAlertOnMinorDelays() {
        publishRoute();

        sendArrival(1001L, 6839L, 360, START); // 6 min
        sendArrival(1002L, 6840L, 300, START.plusSeconds(30)); // 5 min
        sendArrival(1003L, 6841L, 420, START.plusSeconds(60)); // 7 min

        // Read the live snapshots before advancing, otherwise the last value read belongs to the
        // next window rather than the one under test.
        assertThat(delays.readValuesToList().getLast().getDelayLevel()).isEqualTo(DelayLevel.MINOR);

        sendArrival(1004L, 6899L, 60, START.plus(Duration.ofMinutes(20)));

        // Six minutes on a Chennai bus route is noise, not news.
        assertThat(alerts.isEmpty()).isTrue();
    }

    private void publishRoute() {
        routes.pipeInput(ROUTE_KEY, RouteMetadata.newBuilder()
                .setRouteId(ROUTE_ID)
                .setRouteNo("29C")
                .setRouteName("Perambur B.T TO Besant Nagar")
                .setOrigin("Perambur B.T")
                .setDestination("Besant Nagar")
                .setDirection("UP")
                .setUpdatedAt(START)
                .build());
    }

    /**
     * @param arrivedAt when the bus reached the stop — the event time the topology windows on.
     *                  {@code observedAt} is set deliberately later to prove the topology ignores
     *                  it: the upstream re-serves finished trips for hours.
     */
    private void sendArrival(long vehicleId, long stationId, int delaySeconds, Instant arrivedAt) {
        Instant observedAt = arrivedAt.plus(Duration.ofHours(3));

        StopArrival arrival = StopArrival.newBuilder()
                .setRouteId(ROUTE_ID)
                .setRouteNo("29C")
                .setStationId(stationId)
                .setStationName("Station " + stationId)
                .setVehicleId(vehicleId)
                .setVehicleNumber("K" + vehicleId)
                .setServiceDate(LocalDate.of(2026, 8, 22))
                .setScheduledMinuteOfDay(9 * 60)
                .setActualMinuteOfDay(9 * 60 + delaySeconds / 60)
                .setDelaySeconds(delaySeconds)
                .setStopCovered(true)
                .setDistanceOnRouteKm(1.5)
                .setArrivedAt(arrivedAt)
                .setObservedAt(observedAt)
                .setIngestedAt(observedAt.plusSeconds(5))
                .build();

        // Keyed by vehicle, exactly as the ingest service produces it. The record timestamp is the
        // late observation time; the topology's extractor must prefer arrivedAt over it.
        arrivals.pipeInput(String.valueOf(vehicleId), arrival, observedAt);
    }
}
