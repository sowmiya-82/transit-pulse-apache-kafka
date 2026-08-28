package in.transitpulse.alert.web.dto;

import in.transitpulse.alert.domain.CommuterSubscription;
import java.time.Instant;

public record SubscriptionView(Long id,
                               String commuterName,
                               String routeNo,
                               String minimumLevel,
                               Instant createdAt) {

    public static SubscriptionView from(CommuterSubscription subscription) {
        return new SubscriptionView(
                subscription.getId(),
                subscription.getCommuterName(),
                subscription.getRouteNo(),
                subscription.getMinimumLevel(),
                subscription.getCreatedAt());
    }
}
