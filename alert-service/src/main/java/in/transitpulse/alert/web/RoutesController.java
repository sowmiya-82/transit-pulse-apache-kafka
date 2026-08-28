package in.transitpulse.alert.web;

import in.transitpulse.alert.application.RouteDirectoryService;
import in.transitpulse.alert.web.dto.RouteDirectory;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClientException;

/**
 * The routes screen's API.
 *
 * <p>Reads are one merged call so the browser makes one request and cannot render a half-joined
 * view. Writes are proxied straight through to {@code ingest-service}, which owns the watch list —
 * this service deliberately keeps no copy of it, because two sources of truth for "is this route
 * being polled" would drift the first time a write failed.
 *
 * <p>Searching, sorting and paging are done client-side. The watch list is capped at 40 routes
 * upstream, so the whole set is a few kilobytes; shipping it once and filtering in the browser is
 * faster than a round trip per keystroke. If that cap were lifted this would move server-side.
 */
@RestController
@RequestMapping("/api/routes")
public class RoutesController {

    private final RouteDirectoryService routes;

    public RoutesController(RouteDirectoryService routes) {
        this.routes = routes;
    }

    @GetMapping
    public RouteDirectory list() {
        return routes.directory();
    }

    @PostMapping("/{routeId}/watch")
    public ResponseEntity<?> watch(@PathVariable long routeId) {
        routes.watch(routeId);
        return ResponseEntity.accepted().body(Map.of("routeId", routeId, "watched", true));
    }

    @DeleteMapping("/{routeId}/watch")
    public ResponseEntity<?> unwatch(@PathVariable long routeId) {
        routes.unwatch(routeId);
        return ResponseEntity.accepted().body(Map.of("routeId", routeId, "watched", false));
    }

    @PostMapping("/catalog/refresh")
    public ResponseEntity<?> refresh() {
        routes.refreshCatalog();
        return ResponseEntity.accepted().body(Map.of("refreshed", true));
    }

    /**
     * An upstream that is down is a 502, not a 500: the fault is not in this service, and the
     * distinction is what tells an operator which log to open.
     */
    @org.springframework.web.bind.annotation.ExceptionHandler(RestClientException.class)
    public ResponseEntity<Map<String, String>> upstreamDown(RestClientException e) {
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(Map.of("error", "The ingest service did not accept that change.",
                             "detail", e.getMostSpecificCause().getMessage()));
    }
}
