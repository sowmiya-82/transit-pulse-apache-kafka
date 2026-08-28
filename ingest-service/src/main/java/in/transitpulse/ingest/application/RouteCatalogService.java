package in.transitpulse.ingest.application;

import in.transitpulse.events.RouteMetadata;
import in.transitpulse.ingest.config.IngestProperties;
import in.transitpulse.ingest.domain.EventPublisherPort;
import in.transitpulse.ingest.domain.TransitFeedPort;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Keeps route reference data current in Kafka, and owns the set of routes being polled.
 *
 * <p>MTC publishes around 31,000 directional routes and its catalogue endpoint says nothing about
 * which of them currently have buses on the road — that signal simply is not exposed. Sweeping all
 * of them to find out is not an option either: at a polite two requests per second a single pass
 * would take over four hours, by which time the answer is stale.
 *
 * <p>So the watch list is curated rather than discovered: a configured set of real corridors, plus
 * anything added at runtime through the admin endpoint. The full catalogue is still fetched, but
 * for a different purpose — publishing route names to the compacted topic that the Streams
 * topology joins against.
 */
@Service
public class RouteCatalogService {

    private static final Logger log = LoggerFactory.getLogger(RouteCatalogService.class);

    private final TransitFeedPort feed;
    private final EventPublisherPort publisher;
    private final IngestProperties properties;

    /**
     * Last published fingerprint per route. Route data barely changes, and republishing 31,000
     * identical records on every refresh would churn the compacted topic for no information gain.
     */
    private final Map<Long, Integer> publishedFingerprints = new ConcurrentHashMap<>();

    private volatile Set<Long> watchedRoutes;
    private final AtomicInteger knownRouteCount = new AtomicInteger();

    public RouteCatalogService(TransitFeedPort feed,
                               EventPublisherPort publisher,
                               IngestProperties properties,
                               MeterRegistry meters) {
        this.feed = feed;
        this.publisher = publisher;
        this.properties = properties;
        this.watchedRoutes = new LinkedHashSet<>(properties.seedRoutes());

        meters.gauge("transit.ingest.watched.routes", this, service -> service.watchedRoutes.size());
        meters.gauge("transit.ingest.known.routes", knownRouteCount);
    }

    /**
     * Pulls the full catalogue and republishes whatever changed.
     *
     * <p>An upstream failure returns an empty catalogue rather than throwing. Route names are a
     * nicety; losing them for one cycle must not disturb the polling that produces the actual
     * delay data.
     */
    public void refresh() {
        List<RouteMetadata> routes = feed.fetchRouteCatalog();
        if (routes.isEmpty()) {
            log.warn("Catalog refresh returned nothing; route names may be missing from enrichment "
                    + "until the next refresh. Still watching {} route(s).", watchedRoutes.size());
            return;
        }

        knownRouteCount.set(routes.size());
        int republished = publishChangedRoutes(routes);
        log.info("Catalog refreshed: {} routes known, {} published, watching {}",
                routes.size(), republished, watchedRoutes.size());
    }

    private int publishChangedRoutes(List<RouteMetadata> routes) {
        int republished = 0;
        for (RouteMetadata route : routes) {
            int fingerprint = Objects.hash(
                    route.getRouteNo(), route.getRouteName(), route.getOrigin(), route.getDestination());
            Integer previous = publishedFingerprints.put(route.getRouteId(), fingerprint);
            if (previous == null || previous != fingerprint) {
                publisher.publishRouteMetadata(route);
                republished++;
            }
        }
        return republished;
    }

    /** The routes the poller should visit this cycle. */
    public Set<Long> watchedRoutes() {
        return Set.copyOf(watchedRoutes);
    }

    /**
     * Adds a route to the watch list at runtime, for a demo or to chase a specific complaint.
     * Copy-on-write so the polling loop never iterates a set that is being mutated.
     */
    public void watch(long routeId) {
        if (watchedRoutes.size() >= properties.maxWatchedRoutes() && !watchedRoutes.contains(routeId)) {
            // The cap is what keeps the poll cycle inside its interval at the configured rate limit.
            throw new IllegalStateException(
                    "Already watching the maximum of " + properties.maxWatchedRoutes() + " routes");
        }
        Set<Long> updated = new LinkedHashSet<>(watchedRoutes);
        if (updated.add(routeId)) {
            watchedRoutes = updated;
            log.info("Now watching route {} ({} total)", routeId, updated.size());
        }
    }

    public boolean unwatch(long routeId) {
        Set<Long> updated = new LinkedHashSet<>(watchedRoutes);
        boolean removed = updated.remove(routeId);
        if (removed) {
            watchedRoutes = updated;
        }
        return removed;
    }
}
