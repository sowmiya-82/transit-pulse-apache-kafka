package in.transitpulse.ingest.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import in.transitpulse.ingest.adapter.feed.mtc.LenientJsonReader;
import in.transitpulse.ingest.adapter.feed.mtc.MtcResponseMapper;
import java.net.http.HttpClient;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
public class MtcClientConfig {

    /**
     * A single injected clock keeps every timestamp in the ingest path consistent and lets tests
     * freeze time instead of sleeping.
     */
    @Bean
    public Clock systemClock() {
        return Clock.systemUTC();
    }

    @Bean
    public MtcResponseMapper mtcResponseMapper(Clock clock) {
        return new MtcResponseMapper(clock);
    }

    @Bean
    public LenientJsonReader lenientJsonReader(ObjectMapper objectMapper) {
        return new LenientJsonReader(objectMapper);
    }

    /**
     * The route catalogue is a single 6 MB JSON document, which is enough to expose the difference
     * between HTTP clients. {@link java.net.http.HttpClient} streams it reliably;
     * {@code SimpleClientHttpRequestFactory}, built on the legacy {@code HttpURLConnection}, was
     * observed truncating it. The timeouts are sized for that response, not for a small one.
     */
    @Bean
    public RestClient mtcRestClient(MtcProperties properties) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(properties.connectTimeout())
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();

        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(properties.readTimeout());

        return RestClient.builder()
                .baseUrl(properties.baseUrl())
                .requestFactory(requestFactory)
                .defaultHeaders(headers -> {
                    headers.setContentType(MediaType.APPLICATION_JSON);
                    // Deliberately no Accept header, matching MTC's own web client.
                    //
                    // This is not cosmetic. Sent `Accept: application/json`, the route-catalogue
                    // endpoint returns its payload double-encoded — a JSON *string* containing
                    // escaped JSON, 7.1 MB instead of 6.4 MB — which no ordinary object mapper
                    // will bind. Omitting the header returns a normal JSON object. The other
                    // endpoints are unaffected either way.
                    headers.add("lan", properties.language());
                    headers.add("deviceType", properties.deviceType());
                    // Identify ourselves honestly so the operator can see who is polling and why.
                    headers.add(HttpHeaders.USER_AGENT, properties.userAgent());
                })
                .build();
    }
}
