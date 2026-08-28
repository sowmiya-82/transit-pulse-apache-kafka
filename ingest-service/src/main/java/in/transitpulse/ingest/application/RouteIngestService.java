package in.transitpulse.ingest.application;

import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.domain.EventPublisherPort;
import in.transitpulse.ingest.domain.RouteObservation;
import in.transitpulse.ingest.domain.TransitFeedPort;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Fetch one route, discard what we have already seen, publish the rest.
 *
 * <p>This is the entire ingest use case, and it depends only on the two ports. Neither the HTTP
 * client nor Kafka appears here, which is what makes the flow testable with plain fakes.
 */
@Service
public class RouteIngestService {

    private static final Logger log = LoggerFactory.getLogger(RouteIngestService.class);

    private final TransitFeedPort feed;
    private final EventPublisherPort publisher;
    private final ObservationDeduplicator deduplicator;
    private final Timer ingestTimer;

    public RouteIngestService(TransitFeedPort feed,
                              EventPublisherPort publisher,
                              ObservationDeduplicator deduplicator,
                              MeterRegistry meters) {
        this.feed = feed;
        this.publisher = publisher;
        this.deduplicator = deduplicator;
        this.ingestTimer = Timer.builder("transit.ingest.route.duration")
                .description("Time to fetch, filter and publish one route")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(meters);
    }

    /** Returns how many events were actually published, which is normally far below what was fetched. */
    public IngestResult ingestRoute(long routeId) {
        return ingestTimer.record(() -> {
            RouteObservation observation = feed.fetchRouteObservation(routeId);
            if (observation.isEmpty()) {
                return new IngestResult(routeId, 0, 0, 0);
            }

            int positionsPublished = 0;
            for (VehiclePosition position : observation.positions()) {
                if (deduplicator.isNewPosition(position)) {
                    publisher.publishPosition(position);
                    positionsPublished++;
                }
            }

            int arrivalsPublished = 0;
            for (StopArrival arrival : observation.arrivals()) {
                if (deduplicator.isNewArrival(arrival)) {
                    publisher.publishArrival(arrival);
                    arrivalsPublished++;
                }
            }

            // Nothing the upstream sent is dropped in silence. A record we could not understand
            // is parked with its reason so it can be diagnosed and replayed.
            for (String rejection : observation.rejections()) {
                publisher.publishToDeadLetter(String.valueOf(routeId), rejection,
                        "unmappable record on route " + routeId);
            }

            int fetched = observation.positions().size() + observation.arrivals().size();
            IngestResult result = new IngestResult(routeId, fetched, positionsPublished, arrivalsPublished);
            if (result.published() > 0) {
                log.debug("Route {}: published {} of {} fetched records", routeId, result.published(), fetched);
            }
            return result;
        });
    }

    public record IngestResult(long routeId, int fetched, int positionsPublished, int arrivalsPublished) {

        public int published() {
            return positionsPublished + arrivalsPublished;
        }
    }
}
