package in.transitpulse.alert.web.dto;

import in.transitpulse.events.DelayLevel;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Input is validated at the edge so nothing malformed reaches the domain or the database.
 */
public record SubscriptionRequest(
        @NotBlank(message = "Tell us who you are so we know whom to alert")
        @Size(max = 128)
        String commuterName,

        @NotBlank(message = "A route number is required, for example 29C")
        @Size(max = 64)
        @Pattern(regexp = "[A-Za-z0-9 /-]+", message = "Route numbers contain letters, digits, spaces, slashes and dashes only")
        String routeNo,

        @Pattern(regexp = "MINOR|MODERATE|SEVERE",
                message = "Minimum level must be MINOR, MODERATE or SEVERE")
        String minimumLevel) {

    /** Defaults to MODERATE: the level at which a commuter would actually change plans. */
    public DelayLevel level() {
        return minimumLevel == null || minimumLevel.isBlank()
                ? DelayLevel.MODERATE
                : DelayLevel.valueOf(minimumLevel);
    }
}
