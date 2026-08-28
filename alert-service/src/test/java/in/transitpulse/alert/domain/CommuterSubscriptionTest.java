package in.transitpulse.alert.domain;

import static org.assertj.core.api.Assertions.assertThat;

import in.transitpulse.events.DelayLevel;
import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The rule that decides whether a person's phone buzzes. Worth testing precisely: alerting too
 * eagerly is how a useful service becomes one people mute.
 */
class CommuterSubscriptionTest {

    @Test
    @DisplayName("a subscriber who wants severe alerts is not woken for a moderate one")
    void respectsTheMinimumLevel() {
        CommuterSubscription severeOnly = subscription(DelayLevel.SEVERE);

        assertThat(severeOnly.matches(DelayLevel.SEVERE)).isTrue();
        assertThat(severeOnly.matches(DelayLevel.MODERATE)).isFalse();
        assertThat(severeOnly.matches(DelayLevel.MINOR)).isFalse();
    }

    @Test
    @DisplayName("a subscriber who wants everything gets moderate and severe alike")
    void escalatesAboveTheMinimum() {
        CommuterSubscription everything = subscription(DelayLevel.MINOR);

        assertThat(everything.matches(DelayLevel.MINOR)).isTrue();
        assertThat(everything.matches(DelayLevel.MODERATE)).isTrue();
        assertThat(everything.matches(DelayLevel.SEVERE)).isTrue();
    }

    @Test
    @DisplayName("nobody is ever notified that their bus is on time")
    void neverMatchesOnTimeOrUnknown() {
        CommuterSubscription everything = subscription(DelayLevel.MINOR);

        assertThat(everything.matches(DelayLevel.ON_TIME)).isFalse();
        assertThat(everything.matches(DelayLevel.UNKNOWN)).isFalse();
    }

    private static CommuterSubscription subscription(DelayLevel minimum) {
        return new CommuterSubscription("Priya", "29C", minimum, Instant.now());
    }
}
