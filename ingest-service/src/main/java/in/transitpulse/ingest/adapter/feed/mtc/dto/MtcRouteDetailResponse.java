package in.transitpulse.ingest.adapter.feed.mtc.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.List;

/**
 * Envelope returned by {@code WebAPI/SearchByRouteDetails_v4}: the live picture of one route.
 *
 * <p>The payload is stop-major — every stop on the route carries the full list of buses currently
 * running it, each with that bus's scheduled and actual time <em>for that stop</em>. So a single
 * bus appears dozens of times in one response, which is exactly why deduplication matters.
 */
public record MtcRouteDetailResponse(
        @JsonProperty("up") Section up,
        @JsonProperty("down") Section down,
        @JsonProperty("message") String message,
        @JsonProperty("issuccess") Boolean success,
        @JsonProperty("rowCount") Integer rowCount,
        @JsonProperty("responsecode") Integer responseCode) {

    /** Both directions flattened; either side may be absent. */
    public List<Stop> allStops() {
        List<Stop> stops = new ArrayList<>();
        if (up != null && up.data() != null) {
            stops.addAll(up.data());
        }
        if (down != null && down.data() != null) {
            stops.addAll(down.data());
        }
        return stops;
    }

    public record Section(@JsonProperty("data") List<Stop> data) {
    }

    public record Stop(
            @JsonProperty("routeid") Long routeId,
            @JsonProperty("routeno") String routeNo,
            @JsonProperty("stationid") Long stationId,
            @JsonProperty("stationname") String stationName,
            @JsonProperty("from") String from,
            @JsonProperty("to") String to,
            @JsonProperty("distance_on_station") Double distanceOnStation,
            @JsonProperty("centerlat") Double latitude,
            @JsonProperty("centerlong") Double longitude,
            @JsonProperty("vehicleDetails") List<Vehicle> vehicleDetails) {

        public List<Vehicle> vehiclesOrEmpty() {
            return vehicleDetails == null ? List.of() : vehicleDetails;
        }
    }

    /**
     * One bus as seen from one stop.
     *
     * <p>{@code deviceuniqueid} is present upstream and deliberately not mapped: it identifies a
     * specific on-board device and Transit Pulse has no use for it. Not carrying it into Kafka
     * means it cannot leak out of a topic that outlives this decision.
     */
    public record Vehicle(
            @JsonProperty("vehicleid") Long vehicleId,
            @JsonProperty("vehiclenumber") String vehicleNumber,
            @JsonProperty("servicetype") String serviceType,
            @JsonProperty("centerlat") Double latitude,
            @JsonProperty("centerlong") Double longitude,
            @JsonProperty("sch_arrivaltime") String scheduledArrival,
            @JsonProperty("actual_arrivaltime") String actualArrival,
            @JsonProperty("stopCoveredStatus") Integer stopCoveredStatus,
            @JsonProperty("heading") Integer heading,
            @JsonProperty("crowddata") Integer crowdData,
            @JsonProperty("tripposition") Integer tripPosition,
            @JsonProperty("lastrefreshon") String lastRefreshOn) {

        /** Upstream marks a stop as covered with 1 once the bus has actually passed it. */
        public boolean covered() {
            return stopCoveredStatus != null && stopCoveredStatus == 1;
        }
    }
}
