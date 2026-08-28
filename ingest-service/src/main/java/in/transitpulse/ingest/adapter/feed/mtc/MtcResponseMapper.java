package in.transitpulse.ingest.adapter.feed.mtc;

import in.transitpulse.common.TransitTime;
import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteDetailResponse;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteListResponse;
import in.transitpulse.ingest.domain.RouteObservation;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Translates upstream JSON into the Avro events the rest of the system speaks.
 *
 * <p>Deliberately free of Spring and Kafka so the trickiest logic in the ingest path — midnight
 * rollovers, half-populated vehicle records, one bus repeated across forty stops — can be tested
 * as plain functions.
 */
public class MtcResponseMapper {

    private final Clock clock;

    public MtcResponseMapper(Clock clock) {
        this.clock = clock;
    }

    public RouteObservation toObservation(long routeId, MtcRouteDetailResponse response) {
        Instant ingestedAt = clock.instant();
        List<String> rejections = new ArrayList<>();

        // One bus is repeated under every stop on its route. Keep the first sighting per vehicle.
        Map<Long, VehiclePosition> positionsByVehicle = new LinkedHashMap<>();
        List<StopArrival> arrivals = new ArrayList<>();

        for (MtcRouteDetailResponse.Stop stop : response.allStops()) {
            for (MtcRouteDetailResponse.Vehicle vehicle : stop.vehiclesOrEmpty()) {
                if (vehicle.vehicleId() == null) {
                    rejections.add("vehicle without an id on station " + stop.stationId());
                    continue;
                }

                Optional<Instant> observedAt = TransitTime.parseTimestamp(vehicle.lastRefreshOn());
                if (observedAt.isEmpty()) {
                    rejections.add("vehicle %d has unparseable lastrefreshon '%s'"
                            .formatted(vehicle.vehicleId(), vehicle.lastRefreshOn()));
                    continue;
                }

                positionsByVehicle.computeIfAbsent(vehicle.vehicleId(),
                        id -> toPosition(routeId, stop, vehicle, observedAt.get(), ingestedAt));

                toArrival(stop, vehicle, observedAt.get(), ingestedAt).ifPresent(arrivals::add);
            }
        }

        return new RouteObservation(
                routeId, List.copyOf(positionsByVehicle.values()), arrivals, rejections);
    }

    private VehiclePosition toPosition(long routeId,
                                       MtcRouteDetailResponse.Stop stop,
                                       MtcRouteDetailResponse.Vehicle vehicle,
                                       Instant observedAt,
                                       Instant ingestedAt) {
        return VehiclePosition.newBuilder()
                .setVehicleId(vehicle.vehicleId())
                .setVehicleNumber(orUnknown(vehicle.vehicleNumber()))
                .setRouteId(routeId)
                .setRouteNo(orUnknown(stop.routeNo()))
                .setServiceType(vehicle.serviceType())
                .setLatitude(vehicle.latitude() == null ? 0.0 : vehicle.latitude())
                .setLongitude(vehicle.longitude() == null ? 0.0 : vehicle.longitude())
                .setHeading(vehicle.heading())
                .setCrowdLevel(vehicle.crowdData())
                .setTripPosition(vehicle.tripPosition())
                .setObservedAt(observedAt)
                .setIngestedAt(ingestedAt)
                .build();
    }

    /**
     * An arrival is only emitted once the bus has actually passed the stop and both times are
     * present. Uncovered stops carry timetable values with no observation behind them; treating
     * those as delay measurements would quietly invent data.
     */
    private Optional<StopArrival> toArrival(MtcRouteDetailResponse.Stop stop,
                                            MtcRouteDetailResponse.Vehicle vehicle,
                                            Instant observedAt,
                                            Instant ingestedAt) {
        if (!vehicle.covered() || stop.stationId() == null) {
            return Optional.empty();
        }

        Optional<Integer> scheduled = TransitTime.parseMinuteOfDay(vehicle.scheduledArrival());
        Optional<Integer> actual = TransitTime.parseMinuteOfDay(vehicle.actualArrival());
        if (scheduled.isEmpty() || actual.isEmpty()) {
            return Optional.empty();
        }

        int delaySeconds = TransitTime.delaySeconds(scheduled.get(), actual.get());
        LocalDate serviceDate = TransitTime.serviceDate(observedAt);
        // When the bus actually reached the stop, which can be hours before we were told about it.
        Instant arrivedAt = TransitTime.resolveArrivalInstant(observedAt, actual.get());

        return Optional.of(StopArrival.newBuilder()
                .setRouteId(stop.routeId() == null ? 0L : stop.routeId())
                .setRouteNo(orUnknown(stop.routeNo()))
                .setStationId(stop.stationId())
                .setStationName(orUnknown(stop.stationName()))
                .setVehicleId(vehicle.vehicleId())
                .setVehicleNumber(orUnknown(vehicle.vehicleNumber()))
                .setServiceDate(serviceDate)
                .setScheduledMinuteOfDay(scheduled.get())
                .setActualMinuteOfDay(actual.get())
                .setDelaySeconds(delaySeconds)
                .setStopCovered(true)
                .setDistanceOnRouteKm(stop.distanceOnStation())
                .setArrivedAt(arrivedAt)
                .setObservedAt(observedAt)
                .setIngestedAt(ingestedAt)
                .build());
    }

    public List<RouteMetadata> toRouteCatalog(MtcRouteListResponse response) {
        Instant updatedAt = clock.instant();
        List<RouteMetadata> routes = new ArrayList<>();

        for (MtcRouteListResponse.Route route : response.dataOrEmpty()) {
            if (route.routeId() == null) {
                continue;
            }
            // routeno arrives as "17D UP": the label and the direction in one string. Splitting
            // them means a commuter watching "17D" matches both directions of their route.
            String rawRouteNo = orUnknown(route.routeNo());
            String[] parts = rawRouteNo.split("\\s+", 2);
            String label = parts[0];
            String direction = parts.length > 1 ? parts[1].trim().toUpperCase() : null;

            routes.add(RouteMetadata.newBuilder()
                    .setRouteId(route.routeId())
                    .setRouteNo(label)
                    .setRouteName(route.routeName() != null ? route.routeName().trim() : rawRouteNo)
                    .setOrigin(blankToNull(route.fromStation()))
                    .setDestination(blankToNull(route.toStation()))
                    .setDirection(direction)
                    .setUpdatedAt(updatedAt)
                    .build());
        }
        return routes;
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String orUnknown(String value) {
        return value == null || value.isBlank() ? "UNKNOWN" : value.trim();
    }
}
