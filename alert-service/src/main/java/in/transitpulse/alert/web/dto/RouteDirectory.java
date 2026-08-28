package in.transitpulse.alert.web.dto;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The routes payload, plus which upstreams answered.
 *
 * <p>{@code sources} is the point of this wrapper: the screen aggregates three services, and any of
 * them can be down independently. Reporting per-source health lets the UI show the rows it does
 * have under an honest "live delays unavailable" banner, instead of either failing wholesale or
 * quietly presenting a half-populated table as complete.
 */
public record RouteDirectory(List<RouteRow> routes,
                             Map<String, String> sources,
                             Instant generatedAt) {

    public static final String OK = "ok";
    public static final String UNAVAILABLE = "unavailable";
}
