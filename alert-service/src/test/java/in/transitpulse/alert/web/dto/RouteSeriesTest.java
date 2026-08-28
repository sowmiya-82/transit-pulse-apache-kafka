package in.transitpulse.alert.web.dto;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RouteSeriesTest {

    private static final Instant T0 = Instant.parse("2026-08-26T09:00:00Z");

    private static RouteHistoryPoint point(String routeName, int minutesIn, double avgSeconds, int maxSeconds, long samples) {
        Instant start = T0.plusSeconds(minutesIn * 60L);
        return new RouteHistoryPoint(
                "29C", routeName, start, start.plusSeconds(900),
                avgSeconds, maxSeconds, samples, 2, "MODERATE");
    }

    @Test
    @DisplayName("averages the windows and takes the peak of the per-window maxima")
    void summarises() {
        RouteSeries series = RouteSeries.of("29C", List.of(
                point("Perambur B.T → Besant Nagar", 0, 600, 900, 4),
                point("Perambur B.T → Besant Nagar", 15, 1200, 1800, 6),
                point("Perambur B.T → Besant Nagar", 30, 900, 1500, 5)));

        // The mean of the window averages, not of the raw arrivals: each window is one data point
        // on the chart, so the headline figure has to agree with what is plotted.
        assertThat(series.avgDelaySeconds()).isEqualTo(900.0);
        assertThat(series.peakDelaySeconds()).isEqualTo(1800.0);
        assertThat(series.totalSamples()).isEqualTo(15);
        assertThat(series.points()).hasSize(3);
    }

    @Test
    @DisplayName("takes the first non-blank route name, so one unnamed window does not blank the label")
    void prefersAKnownRouteName() {
        RouteSeries series = RouteSeries.of("29C", List.of(
                point(null, 0, 600, 900, 4),
                point("  ", 15, 600, 900, 4),
                point("Perambur B.T → Besant Nagar", 30, 600, 900, 4)));

        assertThat(series.routeName()).isEqualTo("Perambur B.T → Besant Nagar");
    }

    @Test
    @DisplayName("leaves the name null when the metadata join never landed")
    void toleratesNoRouteNameAtAll() {
        RouteSeries series = RouteSeries.of("29C", List.of(point(null, 0, 600, 900, 4)));

        assertThat(series.routeName()).isNull();
        assertThat(series.avgDelaySeconds()).isEqualTo(600.0);
    }
}
