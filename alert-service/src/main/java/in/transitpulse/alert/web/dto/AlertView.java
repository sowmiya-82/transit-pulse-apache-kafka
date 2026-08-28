package in.transitpulse.alert.web.dto;

import in.transitpulse.alert.domain.AlertHistory;
import in.transitpulse.events.DelayAlert;
import java.time.Instant;

/**
 * What the dashboard sees.
 *
 * <p>Deliberately a separate type from the Avro event: the wire contract between services and the
 * contract with a browser change for different reasons and should not be forced to move together.
 */
public record AlertView(String alertId,
                        long routeId,
                        String routeNo,
                        String routeName,
                        String delayLevel,
                        double avgDelaySeconds,
                        int maxDelaySeconds,
                        int activeVehicles,
                        String headline,
                        Instant windowStart,
                        Instant windowEnd,
                        Instant triggeredAt) {

    public static AlertView from(DelayAlert alert) {
        return new AlertView(
                alert.getAlertId(),
                alert.getRouteId(),
                alert.getRouteNo(),
                alert.getRouteName(),
                alert.getDelayLevel().name(),
                alert.getAvgDelaySeconds(),
                alert.getMaxDelaySeconds(),
                alert.getActiveVehicles(),
                alert.getHeadline(),
                alert.getWindowStart(),
                alert.getWindowEnd(),
                alert.getTriggeredAt());
    }

    public static AlertView from(AlertHistory alert) {
        return new AlertView(
                alert.getAlertId(),
                alert.getRouteId(),
                alert.getRouteNo(),
                alert.getRouteName(),
                alert.getDelayLevel(),
                alert.getAvgDelaySeconds(),
                alert.getMaxDelaySeconds(),
                alert.getActiveVehicles(),
                alert.getHeadline(),
                alert.getWindowStart(),
                alert.getWindowEnd(),
                alert.getTriggeredAt());
    }
}
