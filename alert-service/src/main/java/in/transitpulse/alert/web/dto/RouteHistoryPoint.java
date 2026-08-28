package in.transitpulse.alert.web.dto;

import java.time.Instant;

/**
 * One route's delay for one 15-minute window — a single point on the chart.
 *
 * <p>Separate from the Avro event on purpose, for the same reason {@link AlertView} is: the browser
 * contract and the inter-service wire contract change for different reasons.
 */
public record RouteHistoryPoint(String routeNo,
                                String routeName,
                                Instant windowStart,
                                Instant windowEnd,
                                double avgDelaySeconds,
                                int maxDelaySeconds,
                                long sampleCount,
                                int activeVehicles,
                                String delayLevel) {
}
