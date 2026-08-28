package in.transitpulse.common;

/**
 * Single source of truth for topic names and their partitioning contract.
 *
 * <p>Names carry an explicit {@code .v1} suffix: a breaking schema change that Schema Registry
 * cannot reconcile ships as a new topic rather than a silent break for existing consumers.
 */
public final class Topics {

    private Topics() {
    }

    /**
     * Raw GPS observations, keyed by {@code vehicleId}.
     *
     * <p>Keying by vehicle (not route) guarantees per-bus ordering, which is what deduplication
     * needs: the same observation is re-served by the upstream API on every poll until the device
     * reports again. Route-level aggregation repartitions downstream, and that repartition is
     * deliberate rather than accidental.
     */
    public static final String VEHICLE_POSITIONS = "transit.vehicle-positions.v1";

    /** Scheduled-vs-actual arrivals, keyed by {@code vehicleId} for the same ordering reason. */
    public static final String STOP_ARRIVALS = "transit.stop-arrivals.v1";

    /** Log-compacted route reference data, keyed by {@code routeId}, read as a KTable. */
    public static final String ROUTE_METADATA = "transit.route-metadata.v1";

    /** Windowed per-route delay summaries produced by the Streams topology, keyed by {@code routeId}. */
    public static final String ROUTE_DELAYS = "transit.route-delays.v1";

    /** Threshold breaches worth telling a commuter about, keyed by {@code routeId}. */
    public static final String DELAY_ALERTS = "transit.delay-alerts.v1";

    /**
     * Payloads that could not be parsed or produced. Nothing is ever dropped silently; a poison
     * record parks here with its failure context for replay.
     */
    public static final String INGEST_DLQ = "transit.ingest.dlq.v1";
}
