package in.transitpulse.ingest.domain;

import in.transitpulse.events.RouteMetadata;
import in.transitpulse.events.StopArrival;
import in.transitpulse.events.VehiclePosition;

/**
 * The outbound port: where normalised events go. Kafka is the only implementation today, and the
 * application layer is written so it never has to know that.
 */
public interface EventPublisherPort {

    void publishPosition(VehiclePosition position);

    void publishArrival(StopArrival arrival);

    void publishRouteMetadata(RouteMetadata metadata);

    /** Parks a payload that could not be handled, with the context needed to diagnose it later. */
    void publishToDeadLetter(String key, String payload, String reason);
}
