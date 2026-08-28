package in.transitpulse.alert.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Where the routes screen finds the other two services.
 *
 * <p>Defaults are the host ports, because that is how the services run from an IDE. The Docker
 * overlays override them with in-network names — see the environment block in
 * {@code docker/docker-compose.apps.yml}.
 */
@ConfigurationProperties(prefix = "transit.routes")
public record RoutesProperties(String ingestBaseUrl,
                               String processorBaseUrl,
                               Duration timeout) {

    public RoutesProperties {
        ingestBaseUrl = ingestBaseUrl == null ? "http://localhost:8091" : ingestBaseUrl;
        processorBaseUrl = processorBaseUrl == null ? "http://localhost:8092" : processorBaseUrl;
        // Short: this backs a screen a person is waiting on, and a degraded row beats a spinner.
        timeout = timeout == null ? Duration.ofSeconds(4) : timeout;
    }
}
