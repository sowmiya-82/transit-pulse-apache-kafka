package in.transitpulse.ingest.config;

import jakarta.validation.constraints.NotBlank;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Connection settings for the upstream MTC ITS gateway.
 *
 * <p>The base URL is configuration rather than a constant on purpose: this is an undocumented
 * government endpoint that can move, and swapping it (or pointing at a recorded fixture server)
 * must never require a recompile.
 */
@Validated
@ConfigurationProperties(prefix = "transit.mtc")
public record MtcProperties(
        @NotBlank String baseUrl,
        Duration connectTimeout,
        Duration readTimeout,
        String language,
        String deviceType,
        String userAgent) {

    public MtcProperties {
        connectTimeout = connectTimeout == null ? Duration.ofSeconds(10) : connectTimeout;
        readTimeout = readTimeout == null ? Duration.ofSeconds(30) : readTimeout;
        language = language == null ? "en" : language;
        deviceType = deviceType == null ? "WEB" : deviceType;
        userAgent = userAgent == null ? "TransitPulse/1.0 (open-source transit reliability project)" : userAgent;
    }
}
