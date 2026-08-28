package in.transitpulse.processor.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Tuning knobs for the delay topology.
 *
 * <p>Window size is the main judgement call. Too short and a single stuck bus dominates the
 * average; too long and the system reports a jam that has already cleared. Fifteen minutes is
 * about one bus headway on a busy Chennai corridor.
 */
@ConfigurationProperties(prefix = "transit.processor")
public record ProcessorProperties(
        Duration windowSize,
        Duration windowGrace,
        Duration dedupeRetention,
        int maxPlausibleDelayMinutes,
        long minSamplesForAlert) {

    public ProcessorProperties {
        windowSize = windowSize == null ? Duration.ofMinutes(15) : windowSize;
        windowGrace = windowGrace == null ? Duration.ofMinutes(3) : windowGrace;
        dedupeRetention = dedupeRetention == null ? Duration.ofHours(6) : dedupeRetention;
        // Anything beyond this is a clock problem or a bus that never ran, not a delay.
        maxPlausibleDelayMinutes = maxPlausibleDelayMinutes <= 0 ? 180 : maxPlausibleDelayMinutes;
        // One unlucky bus is an anecdote. Alerting needs corroboration.
        minSamplesForAlert = minSamplesForAlert <= 0 ? 3 : minSamplesForAlert;
    }
}
