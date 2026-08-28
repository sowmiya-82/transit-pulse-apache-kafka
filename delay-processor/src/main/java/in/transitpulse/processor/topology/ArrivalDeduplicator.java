package in.transitpulse.processor.topology;

import in.transitpulse.events.StopArrival;
import java.time.Duration;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authoritative deduplication of stop arrivals, backed by a fault-tolerant state store.
 *
 * <p>The ingest service already filters duplicates in memory, but that filter is per-instance and
 * evaporates on restart. This one is backed by a changelog topic, so it survives restarts,
 * rebalances and replays. Without it, reprocessing the topic from the beginning — which is the
 * whole point of keeping the log — would count every arrival twice and double the reported delays.
 *
 * <p>Entries are purged by a punctuator rather than left to grow, because a state store that only
 * ever grows is a slow-motion outage.
 */
public class ArrivalDeduplicator implements Processor<String, StopArrival, String, StopArrival> {

    private static final Logger log = LoggerFactory.getLogger(ArrivalDeduplicator.class);

    public static final String STORE_NAME = "arrival-dedupe-store";

    private final Duration retention;
    private ProcessorContext<String, StopArrival> context;
    private KeyValueStore<String, Long> seenArrivals;

    public ArrivalDeduplicator(Duration retention) {
        this.retention = retention;
    }

    @Override
    public void init(ProcessorContext<String, StopArrival> context) {
        this.context = context;
        this.seenArrivals = context.getStateStore(STORE_NAME);

        // Sweep on stream time, not wall-clock: during a replay the sweep must follow the data,
        // otherwise a backfill of yesterday's log would purge entries it still needs.
        context.schedule(retention.dividedBy(4), PunctuationType.STREAM_TIME, this::purgeExpired);
    }

    @Override
    public void process(Record<String, StopArrival> record) {
        StopArrival arrival = record.value();
        if (arrival == null) {
            return;
        }

        String dedupeKey = dedupeKey(arrival);
        Long seenAt = seenArrivals.get(dedupeKey);
        if (seenAt != null) {
            return; // Already counted this bus arriving at this stop today.
        }

        seenArrivals.put(dedupeKey, record.timestamp());
        context.forward(record);
    }

    /**
     * One bus reaching one stop on one service day is a single real-world fact, no matter how many
     * times the upstream feed repeats it.
     */
    private String dedupeKey(StopArrival arrival) {
        return arrival.getVehicleId() + ":" + arrival.getStationId() + ":" + arrival.getServiceDate();
    }

    private void purgeExpired(long streamTime) {
        long cutoff = streamTime - retention.toMillis();
        int purged = 0;
        try (KeyValueIterator<String, Long> entries = seenArrivals.all()) {
            while (entries.hasNext()) {
                KeyValue<String, Long> entry = entries.next();
                if (entry.value < cutoff) {
                    seenArrivals.delete(entry.key);
                    purged++;
                }
            }
        }
        if (purged > 0) {
            log.debug("Purged {} expired dedupe entries", purged);
        }
    }
}
