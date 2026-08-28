package in.transitpulse.ingest.application;

import in.transitpulse.ingest.config.IngestProperties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Drives the polling loop.
 *
 * <p>Routes are fetched concurrently on a small bounded pool, but the pool is not the throttle:
 * the rate limiter on the feed client is. The pool only decides how much waiting happens in
 * parallel, which keeps one slow route from delaying the other thirty-nine.
 *
 * <p>{@code fixedDelay} rather than {@code fixedRate}: if a cycle overruns, the next one starts
 * after it finishes instead of piling up behind it.
 */
@Component
public class IngestScheduler {

    private static final Logger log = LoggerFactory.getLogger(IngestScheduler.class);

    private final RouteCatalogService catalog;
    private final RouteIngestService ingest;
    private final IngestProperties properties;
    private final Executor executor;

    public IngestScheduler(RouteCatalogService catalog,
                           RouteIngestService ingest,
                           IngestProperties properties,
                           @Qualifier("ingestExecutor") Executor executor) {
        this.catalog = catalog;
        this.ingest = ingest;
        this.properties = properties;
        this.executor = executor;
    }

    /**
     * Warm the catalogue as soon as the app is up, so the first poll has something to poll.
     * Failures here are logged and left alone: the scheduled refresh will try again shortly.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void primeCatalogOnStartup() {
        if (!properties.enabled()) {
            log.info("Ingest is disabled by configuration; no polling will happen");
            return;
        }
        try {
            catalog.refresh();
        } catch (RuntimeException e) {
            log.warn("Initial catalog refresh failed; the scheduled refresh will retry", e);
        }
    }

    @Scheduled(fixedDelayString = "${transit.ingest.catalog-refresh-interval}",
            initialDelayString = "${transit.ingest.catalog-refresh-interval}")
    public void refreshCatalog() {
        if (!properties.enabled()) {
            return;
        }
        catalog.refresh();
    }

    @Scheduled(fixedDelayString = "${transit.ingest.poll-interval}")
    public void pollWatchedRoutes() {
        if (!properties.enabled()) {
            return;
        }

        Set<Long> routes = catalog.watchedRoutes();
        if (routes.isEmpty()) {
            log.debug("No routes are being watched yet");
            return;
        }

        long startedAt = System.nanoTime();
        CompletableFuture<?>[] cycle = routes.stream()
                .map(routeId -> CompletableFuture
                        .supplyAsync(() -> ingest.ingestRoute(routeId), executor)
                        .exceptionally(error -> {
                            // One bad route must never abort the cycle for the other routes.
                            log.warn("Route {} failed this cycle", routeId, error);
                            return new RouteIngestService.IngestResult(routeId, 0, 0, 0);
                        }))
                .toArray(CompletableFuture[]::new);

        CompletableFuture.allOf(cycle).join();
        long elapsedMs = (System.nanoTime() - startedAt) / 1_000_000;
        log.info("Polled {} route(s) in {} ms", routes.size(), elapsedMs);
    }
}
