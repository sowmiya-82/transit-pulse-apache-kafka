package in.transitpulse.alert.web.dto;

import java.time.Instant;

/**
 * One row of the routes screen, merged from all three services.
 *
 * <p>Every field that can be unknown is a boxed type rather than a primitive, so "no live data" is
 * {@code null} and not a misleading zero. A route with no buses reporting is not a route running
 * zero minutes late.
 */
public record RouteRow(long routeId,
                       String routeNo,
                       String routeName,
                       boolean watched,
                       Long avgDelayMinutes,
                       String delayLevel,
                       Integer activeVehicles,
                       Instant lastWindow,
                       long alertCount,
                       Instant lastAlertAt,
                       long historyWindows) {
}
