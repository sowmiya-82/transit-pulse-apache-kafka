package in.transitpulse.ingest.domain;

import in.transitpulse.events.RouteMetadata;
import java.util.List;

/**
 * The inbound port: what Transit Pulse needs from any live transit feed.
 *
 * <p>The application layer talks only to this interface, so the MTC adapter can be swapped for a
 * GTFS-Realtime adapter, a recorded-fixture replayer, or another city entirely without a single
 * change above it. Given the upstream here is an undocumented endpoint that may change without
 * notice, that seam is insurance rather than ceremony.
 */
public interface TransitFeedPort {

    /** Every route the operator knows about, with its current active-fleet count. */
    List<RouteMetadata> fetchRouteCatalog();

    /** Live vehicles and their scheduled-versus-actual arrivals for one directional route. */
    RouteObservation fetchRouteObservation(long routeId);
}
