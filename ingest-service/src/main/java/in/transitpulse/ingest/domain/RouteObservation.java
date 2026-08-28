package in.transitpulse.ingest.domain;

import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import java.util.List;

/**
 * Everything one poll of one route yielded, already normalised into event shapes.
 *
 * @param rejections records the upstream sent that could not be understood. They travel with the
 *                   good data rather than being logged and forgotten, so the application layer can
 *                   park them on the dead letter topic and someone can find out why later.
 */
public record RouteObservation(long routeId,
                               List<VehiclePosition> positions,
                               List<StopArrival> arrivals,
                               List<String> rejections) {

    public RouteObservation {
        positions = List.copyOf(positions);
        arrivals = List.copyOf(arrivals);
        rejections = List.copyOf(rejections);
    }

    public RouteObservation(long routeId, List<VehiclePosition> positions, List<StopArrival> arrivals) {
        this(routeId, positions, arrivals, List.of());
    }

    public static RouteObservation empty(long routeId) {
        return new RouteObservation(routeId, List.of(), List.of(), List.of());
    }

    public boolean isEmpty() {
        return positions.isEmpty() && arrivals.isEmpty() && rejections.isEmpty();
    }
}
