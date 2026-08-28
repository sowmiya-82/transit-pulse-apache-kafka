package in.transitpulse.ingest.application;

import static org.assertj.core.api.Assertions.assertThat;

import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.config.IngestProperties;
import in.transitpulse.ingest.domain.EventPublisherPort;
import in.transitpulse.ingest.domain.RouteObservation;
import in.transitpulse.ingest.domain.TransitFeedPort;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The ingest use case tested through its ports with hand-written fakes: no Spring context, no
 * broker, no HTTP. This is the payoff for keeping the application layer free of framework types.
 */
class RouteIngestServiceTest {

    private static final long ROUTE_ID = 32739L;
    private static final Instant OBSERVED_AT = Instant.parse("2026-08-22T17:12:23Z");

    private RecordingPublisher publisher;
    private StubFeed feed;
    private RouteIngestService service;

    @BeforeEach
    void setUp() {
        publisher = new RecordingPublisher();
        feed = new StubFeed();

        IngestProperties properties = new IngestProperties(
                List.of(ROUTE_ID), 40, Duration.ofSeconds(30), Duration.ofMinutes(15),
                2.0, 4, Duration.ofHours(6), 10_000, true);

        service = new RouteIngestService(
                feed, publisher,
                new ObservationDeduplicator(properties, new SimpleMeterRegistry()),
                new SimpleMeterRegistry());
    }

    @Test
    @DisplayName("publishes everything the first time it sees it")
    void publishesFreshObservations() {
        feed.willReturn(new RouteObservation(ROUTE_ID,
                List.of(position(3887L, OBSERVED_AT)),
                List.of(arrival(3887L, 6839L, 1260))));

        RouteIngestService.IngestResult result = service.ingestRoute(ROUTE_ID);

        assertThat(result.positionsPublished()).isEqualTo(1);
        assertThat(result.arrivalsPublished()).isEqualTo(1);
        assertThat(publisher.positions).hasSize(1);
        assertThat(publisher.arrivals).hasSize(1);
    }

    @Test
    @DisplayName("republishes nothing when the upstream re-serves an unchanged observation")
    void suppressesRepeatedPolls() {
        RouteObservation unchanged = new RouteObservation(ROUTE_ID,
                List.of(position(3887L, OBSERVED_AT)),
                List.of(arrival(3887L, 6839L, 1260)));

        feed.willReturn(unchanged);
        service.ingestRoute(ROUTE_ID);

        // Second poll a moment later: the bus has not reported again, so upstream repeats itself.
        feed.willReturn(unchanged);
        RouteIngestService.IngestResult second = service.ingestRoute(ROUTE_ID);

        assertThat(second.published()).isZero();
        assertThat(publisher.positions).hasSize(1);
        assertThat(publisher.arrivals).hasSize(1);
    }

    @Test
    @DisplayName("publishes again once the bus reports a newer position")
    void publishesWhenTheBusMoves() {
        feed.willReturn(new RouteObservation(ROUTE_ID,
                List.of(position(3887L, OBSERVED_AT)), List.of()));
        service.ingestRoute(ROUTE_ID);

        feed.willReturn(new RouteObservation(ROUTE_ID,
                List.of(position(3887L, OBSERVED_AT.plusSeconds(30))), List.of()));
        RouteIngestService.IngestResult second = service.ingestRoute(ROUTE_ID);

        assertThat(second.positionsPublished()).isEqualTo(1);
        assertThat(publisher.positions).hasSize(2);
    }

    @Test
    @DisplayName("survives an upstream outage without publishing anything")
    void handlesEmptyObservationFromFailedUpstream() {
        // This is what the circuit breaker's fallback hands back during an outage.
        feed.willReturn(RouteObservation.empty(ROUTE_ID));

        RouteIngestService.IngestResult result = service.ingestRoute(ROUTE_ID);

        assertThat(result.published()).isZero();
        assertThat(publisher.positions).isEmpty();
    }

    private static VehiclePosition position(long vehicleId, Instant observedAt) {
        return VehiclePosition.newBuilder()
                .setVehicleId(vehicleId)
                .setVehicleNumber("K0076")
                .setRouteId(ROUTE_ID)
                .setRouteNo("29C R1")
                .setServiceType("Ordinary")
                .setLatitude(12.9976)
                .setLongitude(80.2567)
                .setHeading(0)
                .setCrowdLevel(1)
                .setTripPosition(1)
                .setObservedAt(observedAt)
                .setIngestedAt(observedAt.plusSeconds(5))
                .build();
    }

    private static StopArrival arrival(long vehicleId, long stationId, int delaySeconds) {
        return StopArrival.newBuilder()
                .setRouteId(ROUTE_ID)
                .setRouteNo("29C R1")
                .setStationId(stationId)
                .setStationName("PERAMBUR B.T")
                .setVehicleId(vehicleId)
                .setVehicleNumber("K0076")
                .setServiceDate(LocalDate.of(2026, 8, 22))
                .setScheduledMinuteOfDay(19 * 60 + 56)
                .setActualMinuteOfDay(20 * 60 + 17)
                .setDelaySeconds(delaySeconds)
                .setStopCovered(true)
                .setDistanceOnRouteKm(0.0)
                .setArrivedAt(OBSERVED_AT.minusSeconds(600))
                .setObservedAt(OBSERVED_AT)
                .setIngestedAt(OBSERVED_AT.plusSeconds(5))
                .build();
    }

    /** Returns whatever the test told it to return, one poll at a time. */
    private static final class StubFeed implements TransitFeedPort {

        private RouteObservation next = RouteObservation.empty(ROUTE_ID);

        void willReturn(RouteObservation observation) {
            this.next = observation;
        }

        @Override
        public List<RouteMetadata> fetchRouteCatalog() {
            return List.of();
        }

        @Override
        public RouteObservation fetchRouteObservation(long routeId) {
            return next;
        }
    }

    private static final class RecordingPublisher implements EventPublisherPort {

        private final List<VehiclePosition> positions = new ArrayList<>();
        private final List<StopArrival> arrivals = new ArrayList<>();

        @Override
        public void publishPosition(VehiclePosition position) {
            positions.add(position);
        }

        @Override
        public void publishArrival(StopArrival arrival) {
            arrivals.add(arrival);
        }

        @Override
        public void publishRouteMetadata(RouteMetadata metadata) {
            // Not exercised here.
        }

        @Override
        public void publishToDeadLetter(String key, String payload, String reason) {
            // Not exercised here.
        }
    }
}
