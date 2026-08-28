package in.transitpulse.ingest.adapter.feed.mtc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import in.transitpulse.ingest.adapter.feed.mtc.dto.MtcRouteListResponse;
import java.io.IOException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class LenientJsonReaderTest {

    private final LenientJsonReader reader = new LenientJsonReader(
            new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES));

    private static final String PLAIN = """
            {"data":[{"routeid":165,"routeno":"17D UP","routename":"Broadway - KK Nagar",\
            "fromstation":"Broadway","tostation":"K.K.Nagar B.T"}],"RowCount":1}""";

    @Test
    @DisplayName("parses the ordinary shape the endpoint returns today")
    void parsesAPlainObject() throws IOException {
        MtcRouteListResponse response = reader.read(PLAIN, MtcRouteListResponse.class);

        assertThat(response.dataOrEmpty()).hasSize(1);
        assertThat(response.dataOrEmpty().getFirst().routeNo()).isEqualTo("17D UP");
    }

    @Test
    @DisplayName("unwraps the double-encoded shape the endpoint returns for some requests")
    void unwrapsAJsonStringContainingJson() throws IOException {
        // Exactly what the upstream sends when Accept: application/json is present: the whole
        // document as a quoted, escaped string.
        String doubleEncoded = new ObjectMapper().writeValueAsString(PLAIN);
        assertThat(doubleEncoded).startsWith("\"");

        MtcRouteListResponse response = reader.read(doubleEncoded, MtcRouteListResponse.class);

        assertThat(response.dataOrEmpty()).hasSize(1);
        assertThat(response.dataOrEmpty().getFirst().routeName()).isEqualTo("Broadway - KK Nagar");
    }

    @Test
    @DisplayName("treats an empty body as a failure rather than as an empty catalogue")
    void rejectsAnEmptyBody() {
        // Silently returning "no routes" here would look identical to a genuinely empty
        // catalogue and would wipe the enrichment table.
        assertThatThrownBy(() -> reader.read("   ", MtcRouteListResponse.class))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("empty body");
    }
}
