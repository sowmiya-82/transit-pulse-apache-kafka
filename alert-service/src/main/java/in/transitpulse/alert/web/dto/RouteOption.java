package in.transitpulse.alert.web.dto;

import java.time.Instant;

/** A route the history chart can offer, with enough context to rank and label it. */
public record RouteOption(String routeNo,
                          String routeName,
                          long windowCount,
                          Instant latestWindow) {
}
