package in.transitpulse.alert.web.dto;

import java.util.List;

/**
 * One plotted line: a route, and its windows in chronological order.
 *
 * <p>The summary figures are computed server-side so every client renders the same numbers, rather
 * than each one re-deriving them from the points and drifting.
 */
public record RouteSeries(String routeNo,
                          String routeName,
                          double avgDelaySeconds,
                          double peakDelaySeconds,
                          long totalSamples,
                          List<RouteHistoryPoint> points) {

    public static RouteSeries of(String routeNo, List<RouteHistoryPoint> points) {
        String name = points.stream()
                .map(RouteHistoryPoint::routeName)
                .filter(n -> n != null && !n.isBlank())
                .findFirst()
                .orElse(null);

        double mean = points.stream().mapToDouble(RouteHistoryPoint::avgDelaySeconds).average().orElse(0);
        double peak = points.stream().mapToDouble(RouteHistoryPoint::maxDelaySeconds).max().orElse(0);
        long samples = points.stream().mapToLong(RouteHistoryPoint::sampleCount).sum();

        return new RouteSeries(routeNo, name, mean, peak, samples, points);
    }
}
