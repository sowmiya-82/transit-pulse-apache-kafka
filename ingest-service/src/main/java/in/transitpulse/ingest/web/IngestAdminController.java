package in.transitpulse.ingest.web;

import in.transitpulse.ingest.application.RouteCatalogService;
import in.transitpulse.ingest.application.RouteIngestService;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * A small operator surface: see what is being watched, force a refresh, pull one route on demand.
 *
 * <p>Useful during a demo, and the honest way to debug "why is route X missing" without restarting
 * the service or reaching into the broker.
 */
@RestController
@RequestMapping("/api/ingest")
public class IngestAdminController {

    private final RouteCatalogService catalog;
    private final RouteIngestService ingest;

    public IngestAdminController(RouteCatalogService catalog, RouteIngestService ingest) {
        this.catalog = catalog;
        this.ingest = ingest;
    }

    @GetMapping("/watched-routes")
    public Set<Long> watchedRoutes() {
        return catalog.watchedRoutes();
    }

    @PostMapping("/catalog/refresh")
    public ResponseEntity<String> refreshCatalog() {
        catalog.refresh();
        return ResponseEntity.ok("Catalog refreshed; watching " + catalog.watchedRoutes().size() + " route(s)");
    }

    @PostMapping("/routes/{routeId}/poll")
    public RouteIngestService.IngestResult pollNow(@PathVariable long routeId) {
        catalog.watch(routeId);
        return ingest.ingestRoute(routeId);
    }

    @DeleteMapping("/routes/{routeId}")
    public ResponseEntity<Void> stopWatching(@PathVariable long routeId) {
        return catalog.unwatch(routeId)
                ? ResponseEntity.noContent().build()
                : ResponseEntity.notFound().build();
    }

    /** The watch list is capped, so asking for one route too many is a client error, not a 500. */
    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<String> handleWatchListFull(IllegalStateException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(e.getMessage());
    }
}
