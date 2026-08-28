package in.transitpulse.alert.web;

import in.transitpulse.alert.domain.RouteDelayHistoryRepository;
import in.transitpulse.alert.web.dto.RouteHistoryPoint;
import in.transitpulse.alert.web.dto.RouteOption;
import in.transitpulse.alert.web.dto.RouteSeries;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Historical delay data for the dashboard's trend chart.
 *
 * <p>Complements {@link AlertController}, which only ever answers "what is happening now". This
 * reads the Kafka Connect sink, so it can answer "was this morning worse than yesterday" — a
 * question the live topics cannot, because they hold events rather than a queryable history.
 */
@RestController
@RequestMapping("/api/history")
public class RouteHistoryController {

    /** A day of 15-minute windows is 96 points per route: plenty to plot, cheap to send. */
    private static final int MAX_HOURS = 24;
    private static final int MAX_ROUTES = 6;
    private static final int MAX_OPTIONS = 40;

    private final RouteDelayHistoryRepository history;

    public RouteHistoryController(RouteDelayHistoryRepository history) {
        this.history = history;
    }

    /** Routes with data in the window, so the picker only offers routes that will actually plot. */
    @GetMapping("/routes")
    public List<RouteOption> routes(@RequestParam(defaultValue = "6") int hours) {
        return history.findAvailableRoutes(since(hours), MAX_OPTIONS);
    }

    /**
     * One series per requested route, chronological.
     *
     * @param routes comma-separated route numbers, e.g. {@code 29C,21G}
     * @param hours  how far back to look, clamped to {@link #MAX_HOURS}
     */
    @GetMapping("/series")
    public List<RouteSeries> series(@RequestParam String routes,
                                    @RequestParam(defaultValue = "6") int hours) {

        List<String> wanted = Arrays.stream(routes.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .limit(MAX_ROUTES)
                .toList();

        List<RouteHistoryPoint> points = history.findSeries(wanted, since(hours));

        // Group in the requested order rather than the database's, so the chart's colours stay
        // stable as the user toggles routes on and off.
        Map<String, List<RouteHistoryPoint>> byRoute = new LinkedHashMap<>();
        wanted.forEach(route -> byRoute.put(route, new java.util.ArrayList<>()));
        for (RouteHistoryPoint point : points) {
            byRoute.computeIfAbsent(point.routeNo(), k -> new java.util.ArrayList<>()).add(point);
        }

        return byRoute.entrySet().stream()
                .filter(e -> !e.getValue().isEmpty())
                .map(e -> RouteSeries.of(e.getKey(), e.getValue()))
                .toList();
    }

    private static Instant since(int hours) {
        return Instant.now().minus(Duration.ofHours(Math.clamp(hours, 1, MAX_HOURS)));
    }
}
