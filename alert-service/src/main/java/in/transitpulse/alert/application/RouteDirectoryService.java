package in.transitpulse.alert.application;

import in.transitpulse.alert.config.RoutesProperties;
import in.transitpulse.alert.domain.RouteDelayHistoryRepository;
import in.transitpulse.alert.domain.RouteDelayHistoryRepository.RouteStats;
import in.transitpulse.alert.web.dto.RouteDirectory;
import in.transitpulse.alert.web.dto.RouteRow;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

/**
 * Backend-for-frontend for the routes screen.
 *
 * <p>A route's story is spread across three services: {@code ingest-service} decides which routes
 * are polled, {@code delay-processor} holds the live windowed delay in its Streams state store, and
 * this service holds the alert and history tables. A browser could call all three, but then every
 * client re-implements the merge, and two of the three would need CORS opened up. Doing it here
 * keeps that fan-out on one side of one network boundary.
 *
 * <p>Each upstream is called independently and failures are contained: if the processor is down you
 * still get the watch list and the history counts, flagged as degraded rather than silently thin.
 */
@Service
public class RouteDirectoryService {

    private static final Logger log = LoggerFactory.getLogger(RouteDirectoryService.class);

    /** Matches the default lookback of the processor's own endpoint. */
    private static final int LOOKBACK_MINUTES = 60;
    private static final Duration HISTORY_WINDOW = Duration.ofHours(24);

    private final RestClient ingest;
    private final RestClient processor;
    private final RouteDelayHistoryRepository history;

    public RouteDirectoryService(RoutesProperties properties, RouteDelayHistoryRepository history) {
        this.history = history;
        this.ingest = client(properties.ingestBaseUrl(), properties.timeout());
        this.processor = client(properties.processorBaseUrl(), properties.timeout());
    }

    private static RestClient client(String baseUrl, Duration timeout) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout((int) timeout.toMillis());
        factory.setReadTimeout((int) timeout.toMillis());
        return RestClient.builder().baseUrl(baseUrl).requestFactory(factory).build();
    }

    public RouteDirectory directory() {
        Map<String, String> sources = new LinkedHashMap<>();

        Set<Long> watched = fetchWatched(sources);
        List<ActiveRoute> active = fetchActive(sources);
        Map<Long, RouteStats> stats = fetchStats(sources);

        // Union of everything known, keyed by routeId — the one identifier all three agree on.
        // routeNo is a display label and is not guaranteed present on every source.
        Map<Long, RouteRow> merged = new HashMap<>();

        for (Long routeId : watched) {
            merged.put(routeId, new RouteRow(routeId, null, null, true,
                    null, null, null, null, 0, null, 0));
        }

        for (ActiveRoute route : active) {
            RouteRow existing = merged.get(route.routeId());
            merged.put(route.routeId(), new RouteRow(
                    route.routeId(),
                    blankToNull(route.routeNo()),
                    existing == null ? null : existing.routeName(),
                    existing != null && existing.watched(),
                    route.avgDelayMinutes(),
                    blankToNull(route.level()),
                    route.activeVehicles(),
                    route.windowStart(),
                    0, null, 0));
        }

        for (Map.Entry<Long, RouteStats> entry : stats.entrySet()) {
            RouteStats s = entry.getValue();
            RouteRow existing = merged.get(entry.getKey());
            merged.put(entry.getKey(), new RouteRow(
                    entry.getKey(),
                    existing != null && existing.routeNo() != null ? existing.routeNo() : blankToNull(s.routeNo()),
                    blankToNull(s.routeName()),
                    existing != null && existing.watched(),
                    existing == null ? null : existing.avgDelayMinutes(),
                    existing == null ? null : existing.delayLevel(),
                    existing == null ? null : existing.activeVehicles(),
                    existing == null ? null : existing.lastWindow(),
                    s.alertCount(),
                    s.lastAlertAt(),
                    s.historyWindows()));
        }

        List<RouteRow> rows = new ArrayList<>(merged.values());
        // A stable default order: worst delay first, then routes with any data, then the rest.
        rows.sort(Comparator
                .comparing((RouteRow r) -> r.avgDelayMinutes() == null ? Long.MIN_VALUE : r.avgDelayMinutes(),
                        Comparator.reverseOrder())
                .thenComparing(RouteRow::routeId));

        return new RouteDirectory(rows, sources, Instant.now());
    }

    /* ---- actions, proxied to the service that owns them ---- */

    public void watch(long routeId) {
        ingest.post().uri("/api/ingest/routes/{id}/poll", routeId).retrieve().toBodilessEntity();
    }

    public void unwatch(long routeId) {
        ingest.delete().uri("/api/ingest/routes/{id}", routeId).retrieve().toBodilessEntity();
    }

    public void refreshCatalog() {
        ingest.post().uri("/api/ingest/catalog/refresh").retrieve().toBodilessEntity();
    }

    /* ---- upstream reads ---- */

    private Set<Long> fetchWatched(Map<String, String> sources) {
        try {
            Set<Long> ids = ingest.get().uri("/api/ingest/watched-routes")
                    .retrieve()
                    .body(new org.springframework.core.ParameterizedTypeReference<Set<Long>>() { });
            sources.put("ingest", RouteDirectory.OK);
            return ids == null ? Set.of() : ids;
        } catch (Exception e) {
            log.warn("ingest-service did not answer for the routes screen: {}", e.toString());
            sources.put("ingest", RouteDirectory.UNAVAILABLE);
            return Set.of();
        }
    }

    private List<ActiveRoute> fetchActive(Map<String, String> sources) {
        try {
            List<ActiveRoute> rows = processor.get()
                    .uri("/api/delays/active?lookbackMinutes={m}", LOOKBACK_MINUTES)
                    .retrieve()
                    .body(new org.springframework.core.ParameterizedTypeReference<List<ActiveRoute>>() { });
            sources.put("processor", RouteDirectory.OK);
            return rows == null ? List.of() : rows;
        } catch (Exception e) {
            log.warn("delay-processor did not answer for the routes screen: {}", e.toString());
            sources.put("processor", RouteDirectory.UNAVAILABLE);
            return List.of();
        }
    }

    private Map<Long, RouteStats> fetchStats(Map<String, String> sources) {
        try {
            Map<Long, RouteStats> stats = history.findRouteStats(Instant.now().minus(HISTORY_WINDOW));
            sources.put("history", RouteDirectory.OK);
            return stats;
        } catch (Exception e) {
            log.warn("route history is not queryable: {}", e.toString());
            sources.put("history", RouteDirectory.UNAVAILABLE);
            return Map.of();
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    /** The shape {@code delay-processor} returns from {@code /api/delays/active}. */
    public record ActiveRoute(long routeId,
                              String routeNo,
                              Long avgDelayMinutes,
                              Integer activeVehicles,
                              String level,
                              Instant windowStart) {
    }
}
