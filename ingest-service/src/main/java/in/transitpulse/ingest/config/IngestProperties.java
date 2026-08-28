package in.transitpulse.ingest.config;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Ingest policy: which routes to watch, how often, and how hard to push.
 *
 * <p>MTC publishes roughly 31,000 directional routes. Polling all of them would be both useless
 * (most are idle) and abusive, so the service watches a bounded working set: a hand-picked seed
 * list plus whichever routes upstream currently reports as having buses on the road.
 */
@ConfigurationProperties(prefix = "transit.ingest")
public record IngestProperties(
        List<Long> seedRoutes,
        int maxWatchedRoutes,
        Duration pollInterval,
        Duration catalogRefreshInterval,
        double requestsPerSecond,
        int workerThreads,
        Duration dedupeTtl,
        long dedupeCacheSize,
        boolean enabled) {

    public IngestProperties {
        seedRoutes = seedRoutes == null ? List.of() : List.copyOf(seedRoutes);
        maxWatchedRoutes = maxWatchedRoutes <= 0 ? 40 : maxWatchedRoutes;
        pollInterval = pollInterval == null ? Duration.ofSeconds(30) : pollInterval;
        catalogRefreshInterval = catalogRefreshInterval == null ? Duration.ofMinutes(15) : catalogRefreshInterval;
        requestsPerSecond = requestsPerSecond <= 0 ? 2.0 : requestsPerSecond;
        workerThreads = workerThreads <= 0 ? 4 : workerThreads;
        dedupeTtl = dedupeTtl == null ? Duration.ofHours(6) : dedupeTtl;
        dedupeCacheSize = dedupeCacheSize <= 0 ? 200_000 : dedupeCacheSize;
    }
}
