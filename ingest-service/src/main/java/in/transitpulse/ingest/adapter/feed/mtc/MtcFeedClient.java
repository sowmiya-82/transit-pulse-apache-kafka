package in.transitpulse.ingest.adapter.feed.mtc;

import in.transitpulse.events.RouteMetadata;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteDetailResponse;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteListResponse;
import in.transitpulse.ingest.domain.RouteObservation;
import in.transitpulse.ingest.domain.TransitFeedPort;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.github.resilience4j.retry.annotation.Retry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * The MTC adapter: the only class in the system that knows this upstream exists.
 *
 * <p>It is wrapped in three separate protections, each for a different failure mode:
 * a <strong>rate limiter</strong> so we stay a polite guest on a public service, a
 * <strong>retry</strong> for transient network blips, and a <strong>circuit breaker</strong> so a
 * sustained upstream outage fails fast instead of tying up every worker thread on timeouts.
 *
 * <p>The order those annotations compose in matters, and getting it wrong is silent. Resilience4j
 * nests them Retry(CircuitBreaker(RateLimiter(method))), so the fallback belongs on the
 * <em>outermost</em> aspect. Putting it on the circuit breaker instead — the more natural-looking
 * choice — means the breaker converts every failure into a normal return before the retry can see
 * it, and the retry silently never fires.
 */
@Component
public class MtcFeedClient implements TransitFeedPort {

    private static final Logger log = LoggerFactory.getLogger(MtcFeedClient.class);

    private static final String ROUTE_LIST_PATH = "/WebAPI/GetAllRouteList";
    private static final String ROUTE_DETAIL_PATH = "/WebAPI/SearchByRouteDetails_v4";

    /** 0 means "any service type"; the endpoint requires the field to be present. */
    private static final int ALL_SERVICE_TYPES = 0;

    private final RestClient restClient;
    private final MtcResponseMapper mapper;
    private final LenientJsonReader jsonReader;
    private final Counter catalogFetches;
    private final Counter observationFetches;
    private final Counter upstreamFailures;
    private final Counter mappingRejections;

    public MtcFeedClient(RestClient mtcRestClient,
                         MtcResponseMapper mapper,
                         LenientJsonReader jsonReader,
                         MeterRegistry meters) {
        this.restClient = mtcRestClient;
        this.mapper = mapper;
        this.jsonReader = jsonReader;
        this.catalogFetches = Counter.builder("transit.upstream.requests")
                .tag("endpoint", "route-catalog").register(meters);
        this.observationFetches = Counter.builder("transit.upstream.requests")
                .tag("endpoint", "route-detail").register(meters);
        this.upstreamFailures = Counter.builder("transit.upstream.failures").register(meters);
        this.mappingRejections = Counter.builder("transit.ingest.mapping.rejections").register(meters);
    }

    @Override
    @RateLimiter(name = "mtcApi")
    @CircuitBreaker(name = "mtcApi")
    @Retry(name = "mtcApi", fallbackMethod = "emptyCatalog")
    public List<RouteMetadata> fetchRouteCatalog() {
        catalogFetches.increment();
        // Read as text and parse explicitly, because this endpoint has been seen returning its
        // payload double-encoded. See LenientJsonReader for the details.
        String body = restClient.post()
                .uri(ROUTE_LIST_PATH)
                .retrieve()
                .body(String.class);

        MtcRouteListResponse response;
        try {
            response = jsonReader.read(body, MtcRouteListResponse.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not parse the route catalog response", e);
        }

        List<RouteMetadata> routes = mapper.toRouteCatalog(response);
        log.debug("Fetched {} routes from upstream catalog", routes.size());
        return routes;
    }

    @Override
    @RateLimiter(name = "mtcApi")
    @CircuitBreaker(name = "mtcApi")
    @Retry(name = "mtcApi", fallbackMethod = "emptyObservation")
    public RouteObservation fetchRouteObservation(long routeId) {
        observationFetches.increment();
        MtcRouteDetailResponse response = restClient.post()
                .uri(ROUTE_DETAIL_PATH)
                .body(new RouteDetailRequest(routeId, ALL_SERVICE_TYPES))
                .retrieve()
                .body(MtcRouteDetailResponse.class);

        if (response == null) {
            return RouteObservation.empty(routeId);
        }

        RouteObservation observation = mapper.toObservation(routeId, response);
        if (!observation.rejections().isEmpty()) {
            mappingRejections.increment(observation.rejections().size());
            log.warn("Route {}: {} record(s) rejected during mapping, first was: {}",
                    routeId, observation.rejections().size(), observation.rejections().getFirst());
        }
        return observation;
    }

    /**
     * Circuit-breaker fallbacks. Returning empty rather than throwing keeps the scheduler alive:
     * a route that cannot be read this cycle is simply read next cycle.
     */
    @SuppressWarnings("unused")
    private List<RouteMetadata> emptyCatalog(Throwable failure) {
        upstreamFailures.increment();
        log.warn("Route catalog unavailable ({}); continuing with the previously known set",
                describe(failure));
        return List.of();
    }

    @SuppressWarnings("unused")
    private RouteObservation emptyObservation(long routeId, Throwable failure) {
        upstreamFailures.increment();
        log.warn("Route {} unavailable ({})", routeId, describe(failure));
        return RouteObservation.empty(routeId);
    }

    /**
     * Spring wraps the interesting failure two or three layers down, and the outermost message is
     * usually the useless one ("Error while extracting response..."). A fallback that swallows the
     * real cause turns a diagnosable problem into a mystery, so the whole chain is reported.
     */
    private static String describe(Throwable failure) {
        StringBuilder chain = new StringBuilder();
        for (Throwable current = failure; current != null && chain.length() < 500; current = current.getCause()) {
            if (!chain.isEmpty()) {
                chain.append(" <- ");
            }
            chain.append(current.getClass().getSimpleName()).append(": ").append(current.getMessage());
            if (current.getCause() == current) {
                break;
            }
        }
        return chain.toString();
    }

    /** Request body shape expected by {@code SearchByRouteDetails_v4}. */
    private record RouteDetailRequest(long routeid, int servicetypeid) {
    }
}
