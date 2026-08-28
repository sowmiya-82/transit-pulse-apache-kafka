package in.transitpulse.ingest.adapter.feed.mtc;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parses an upstream body that is <em>usually</em> a JSON object and <em>sometimes</em> a JSON
 * string containing that object.
 *
 * <p>This is not defensive programming against an imagined problem. MTC's route-catalogue endpoint
 * was observed returning both shapes depending on the request's {@code Accept} header: a 6.4 MB
 * JSON object with the header omitted, and the same content double-encoded as a 7.1 MB escaped
 * string with {@code Accept: application/json}. The client no longer sends that header, so the
 * plain shape is what arrives today — but this is an undocumented endpoint with no contract and no
 * deprecation policy, and the failure mode it produces is a total loss of route names.
 *
 * <p>Unwrapping one layer is cheap insurance. It is deliberately limited to one layer: anything
 * more exotic than that should fail loudly rather than be quietly accommodated.
 */
public class LenientJsonReader {

    private static final Logger log = LoggerFactory.getLogger(LenientJsonReader.class);

    private final ObjectMapper objectMapper;

    public LenientJsonReader(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public <T> T read(String body, Class<T> type) throws IOException {
        if (body == null || body.isBlank()) {
            throw new IOException("Upstream returned an empty body for " + type.getSimpleName());
        }

        String payload = body.stripLeading();
        if (payload.startsWith("\"")) {
            log.warn("Upstream returned a double-encoded body for {}; unwrapping one layer",
                    type.getSimpleName());
            payload = objectMapper.readValue(payload, String.class);
        }

        return objectMapper.readValue(payload, type);
    }
}
