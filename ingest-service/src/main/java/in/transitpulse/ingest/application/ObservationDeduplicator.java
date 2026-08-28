package in.transitpulse.ingest.application;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;
import in.transitpulse.ingest.config.IngestProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Suppresses the enormous amount of repetition in the upstream feed.
 *
 * <p>Two separate effects are at work. Within a single response, one bus is listed under every
 * stop on its route — forty-odd copies of the same GPS fix. Across responses, the same fix is
 * re-served on every poll until the on-board device reports again, which for a stationary bus can
 * be minutes. Without this filter the pipeline would publish two orders of magnitude more records
 * than there is information, and every downstream average would be skewed towards whichever buses
 * happen to report most often.
 *
 * <p>This is a best-effort filter in front of Kafka, not a correctness guarantee: the caches are
 * bounded and per-instance, so a restart or an eviction lets a duplicate through. The Streams
 * topology therefore deduplicates again on its own state store. Cheap filtering here, authoritative
 * filtering there.
 */
@Component
public class ObservationDeduplicator {

    private final Cache<Long, Long> lastPositionByVehicle;
    private final Cache<String, Integer> lastArrivalByStop;
    private final Counter suppressedPositions;
    private final Counter suppressedArrivals;

    public ObservationDeduplicator(IngestProperties properties, MeterRegistry meters) {
        this.lastPositionByVehicle = Caffeine.newBuilder()
                .maximumSize(properties.dedupeCacheSize())
                .expireAfterWrite(properties.dedupeTtl())
                .build();
        this.lastArrivalByStop = Caffeine.newBuilder()
                .maximumSize(properties.dedupeCacheSize())
                .expireAfterWrite(properties.dedupeTtl())
                .build();
        this.suppressedPositions = Counter.builder("transit.ingest.deduplicated")
                .tag("type", "position").register(meters);
        this.suppressedArrivals = Counter.builder("transit.ingest.deduplicated")
                .tag("type", "arrival").register(meters);
    }

    /** True when this fix is genuinely newer than the last one published for that bus. */
    public boolean isNewPosition(VehiclePosition position) {
        long observedAt = position.getObservedAt().toEpochMilli();
        Long previous = lastPositionByVehicle.getIfPresent(position.getVehicleId());
        if (previous != null && previous >= observedAt) {
            suppressedPositions.increment();
            return false;
        }
        lastPositionByVehicle.put(position.getVehicleId(), observedAt);
        return true;
    }

    /**
     * True the first time a given bus is seen to have covered a given stop on a given service day.
     * Once observed, that arrival time is historical fact and will not change.
     */
    public boolean isNewArrival(StopArrival arrival) {
        String key = arrival.getVehicleId() + ":" + arrival.getStationId() + ":" + arrival.getServiceDate();
        Integer previous = lastArrivalByStop.getIfPresent(key);
        if (previous != null && previous.equals(arrival.getActualMinuteOfDay())) {
            suppressedArrivals.increment();
            return false;
        }
        lastArrivalByStop.put(key, arrival.getActualMinuteOfDay());
        return true;
    }
}
