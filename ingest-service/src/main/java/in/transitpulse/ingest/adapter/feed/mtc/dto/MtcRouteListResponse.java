package in.transitpulse.ingest.adapter.feed.mtc.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * Envelope returned by {@code WebAPI/GetAllRouteList}.
 *
 * <p>Note the capitalised {@code Message}/{@code Issuccess} keys: the route-detail endpoint spells
 * the same fields in lower case. The upstream is not internally consistent, so each response gets
 * its own DTO rather than a shared "envelope" abstraction that would paper over the difference.
 */
public record MtcRouteListResponse(
        @JsonProperty("data") List<Route> data,
        @JsonProperty("Message") String message,
        @JsonProperty("Issuccess") Boolean success,
        @JsonProperty("RowCount") Integer rowCount,
        @JsonProperty("responsecode") Integer responseCode) {

    public List<Route> dataOrEmpty() {
        return data == null ? List.of() : data;
    }

    /**
     * One directional route.
     *
     * <p>The field set here is narrower than the route-search endpoint returns: this response
     * carries no {@code active_fleets}, so there is no global "which routes have buses on them
     * right now" signal to be had. That absence is what drives the curated watch list in
     * {@code RouteCatalogService} rather than automatic discovery.
     */
    public record Route(
            @JsonProperty("routeid") Long routeId,
            @JsonProperty("routeno") String routeNo,
            @JsonProperty("routename") String routeName,
            @JsonProperty("fromstation") String fromStation,
            @JsonProperty("tostation") String toStation) {
    }
}
