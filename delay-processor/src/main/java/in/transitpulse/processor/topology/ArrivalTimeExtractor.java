package in.transitpulse.processor.topology;

import in.transitpulse.events.StopArrival;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Makes the topology reason in true event time: when the bus reached the stop.
 *
 * <p>Three timestamps travel with every arrival and picking the wrong one quietly ruins the
 * results:
 *
 * <ul>
 *   <li>{@code arrivedAt} — when the bus actually reached the stop. This is the real event time.
 *   <li>{@code observedAt} — when the feed told us. The upstream keeps re-serving a finished trip,
 *       so this can be hours later.
 *   <li>the broker timestamp — when the record was written, which also depends on our poll cycle.
 * </ul>
 *
 * <p>Windowing on anything but the first would report a three-hour-old delay as current, and on a
 * replay would collapse an entire day's history into one window at the moment of the replay.
 * Falling back is deliberately ordered from most to least truthful.
 */
public class ArrivalTimeExtractor implements TimestampExtractor {

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof StopArrival arrival) {
            if (arrival.getArrivedAt() != null) {
                return arrival.getArrivedAt().toEpochMilli();
            }
            if (arrival.getObservedAt() != null) {
                return arrival.getObservedAt().toEpochMilli();
            }
        }
        // Unknown shape or a tombstone: use the broker timestamp rather than a negative value,
        // which Streams treats as fatal and which would shut the task down.
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
