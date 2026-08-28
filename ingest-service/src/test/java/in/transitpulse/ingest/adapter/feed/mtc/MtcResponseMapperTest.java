package in.transitpulse.ingest.adapter.feed.mtc;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteDetailResponse;
import in.transitpulse.ingest.domain.RouteObservation;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Exercised against a fixture trimmed from a genuine MTC response, so the awkward parts of the real
 * feed — a bus repeated under every stop, blank arrival times, uncovered stops — are actually
 * covered rather than imagined.
 */
class MtcResponseMapperTest {

    private static final long ROUTE_ID = 32739L;
    private static final Instant FIXED_NOW = Instant.parse("2026-08-22T17:15:00Z");

    private ObjectMapper json;
    private MtcResponseMapper mapper;

    @BeforeEach
    void setUp() {
        json = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        mapper = new MtcResponseMapper(Clock.fixed(FIXED_NOW, ZoneOffset.UTC));
    }

    @Test
    @DisplayName("collapses one bus repeated across many stops into a single position")
    void deduplicatesVehiclesWithinOneResponse() throws IOException {
        RouteObservation observation = map();

        // Bus 3887 appears under both stops in the fixture; bus 5502 and 9999 once each.
        assertThat(observation.positions())
                .extracting(VehiclePosition::getVehicleId)
                .containsExactlyInAnyOrder(3887L, 5502L, 9999L);
    }

    @Test
    @DisplayName("emits an arrival only for stops the bus has actually passed")
    void onlyEmitsObservedArrivals() throws IOException {
        RouteObservation observation = map();

        // Bus 9999 has stopCoveredStatus 0 and a blank actual time: a prediction, not an observation.
        assertThat(observation.arrivals())
                .extracting(StopArrival::getVehicleId)
                .doesNotContain(9999L);

        assertThat(observation.arrivals()).hasSize(3);
    }

    @Test
    @DisplayName("computes the delay that makes this project worth building")
    void computesDelayFromScheduledAndActual() throws IOException {
        RouteObservation observation = map();

        StopArrival lateBus = observation.arrivals().stream()
                .filter(arrival -> arrival.getVehicleId() == 5502L)
                .findFirst()
                .orElseThrow();

        // Scheduled 20:08, actually arrived 21:33 — eighty-five minutes late.
        assertThat(lateBus.getDelaySeconds()).isEqualTo(85 * 60);
        assertThat(lateBus.getStopCovered()).isTrue();
        assertThat(lateBus.getStationName()).isEqualTo("PERAMBUR B.T");
    }

    @Test
    @DisplayName("resolves when the bus actually arrived, not when the feed mentioned it")
    void resolvesTrueArrivalTime() throws IOException {
        RouteObservation observation = map();

        StopArrival lateBus = observation.arrivals().stream()
                .filter(arrival -> arrival.getVehicleId() == 5502L)
                .findFirst()
                .orElseThrow();

        // Observed at 22:40 IST, but it reached the stop at 21:33 IST that same evening.
        assertThat(lateBus.getArrivedAt()).isEqualTo(Instant.parse("2026-08-22T16:03:00Z"));
        assertThat(lateBus.getArrivedAt()).isBefore(lateBus.getObservedAt());
    }

    @Test
    @DisplayName("carries event time from the feed and processing time from the clock")
    void separatesEventTimeFromIngestTime() throws IOException {
        RouteObservation observation = map();

        VehiclePosition position = observation.positions().stream()
                .filter(candidate -> candidate.getVehicleId() == 3887L)
                .findFirst()
                .orElseThrow();

        // 22:42:23 IST on 22 Aug 2026 is 17:12:23 UTC.
        assertThat(position.getObservedAt()).isEqualTo(Instant.parse("2026-08-22T17:12:23Z"));
        assertThat(position.getIngestedAt()).isEqualTo(FIXED_NOW);
        assertThat(position.getObservedAt()).isBefore(position.getIngestedAt());
    }

    @Test
    @DisplayName("does not carry the on-board device identifier into Kafka")
    void dropsTheDeviceIdentifier() throws IOException {
        RouteObservation observation = map();

        // Data minimisation: the field exists upstream and has no place in our topics.
        assertThat(observation.positions().getFirst().toString()).doesNotContain("864337059102682");
    }

    @Test
    void reportsNoRejectionsForAWellFormedResponse() throws IOException {
        assertThat(map().rejections()).isEmpty();
    }

    private RouteObservation map() throws IOException {
        return mapper.toObservation(ROUTE_ID, load());
    }

    private MtcRouteDetailResponse load() throws IOException {
        try (InputStream stream = getClass().getResourceAsStream("/fixtures/route-detail-29c.json")) {
            return json.readValue(stream, MtcRouteDetailResponse.class);
        }
    }
}
