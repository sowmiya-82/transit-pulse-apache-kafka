package in.transitpulse.alert.domain;

import in.transitpulse.alert.web.dto.RouteHistoryPoint;
import in.transitpulse.alert.web.dto.RouteOption;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

/**
 * Read-only access to {@code route_delay_history}, the table Kafka Connect sinks
 * {@code transit.route-delays.v1} into.
 *
 * <p>Deliberately JDBC rather than JPA. This service runs Hibernate with {@code ddl-auto: validate},
 * so mapping an entity onto this table would make startup fail on any database where the sink has
 * never run — and the table is owned by Connect and {@code docker/postgres/init.sql}, not by this
 * service's Flyway migrations. Reading it through a plain query keeps that ownership boundary and
 * turns "the connector was never registered" into an empty chart instead of a crash loop.
 */
@Repository
public class RouteDelayHistoryRepository {

    private static final Logger log = LoggerFactory.getLogger(RouteDelayHistoryRepository.class);

    /**
     * One row per (route, window), newest computation winning.
     *
     * <p>The table is append-only and Streams re-emits a window every time more data lands in it, so
     * the same {@code (route_no, window_start)} legitimately appears many times with a rising
     * average. Charting those raw rows would draw the aggregation's intermediate working rather than
     * its result. {@code DISTINCT ON} keeps the latest {@code computed_at} per window; the outer
     * query then puts them back in chronological order for plotting.
     */
    private static final String SERIES_SQL = """
            SELECT * FROM (
                SELECT DISTINCT ON (route_no, window_start)
                       route_no,
                       route_name,
                       window_start,
                       window_end,
                       avg_delay_seconds,
                       max_delay_seconds,
                       sample_count,
                       active_vehicles,
                       delay_level
                  FROM route_delay_history
                 WHERE window_start >= ?
                   AND route_no = ANY (?)
                 ORDER BY route_no, window_start, computed_at DESC
            ) latest
            ORDER BY route_no, window_start
            """;

    /**
     * Routes that actually have data in the window, so the picker only offers real choices.
     *
     * <p>{@code COUNT(DISTINCT window_start)}, not {@code COUNT(*)}: the table holds one row per
     * re-emission, so a plain count reports the number of times Streams recalculated rather than the
     * number of windows measured — an order of magnitude out, and meaningless to a reader.
     */
    private static final String OPTIONS_SQL = """
            SELECT route_no,
                   MAX(route_name)               AS route_name,
                   COUNT(DISTINCT window_start)  AS window_count,
                   MAX(window_start)             AS latest_window
              FROM route_delay_history
             WHERE window_start >= ?
             GROUP BY route_no
             ORDER BY MAX(window_start) DESC, route_no
             LIMIT ?
            """;

    private static final RowMapper<RouteHistoryPoint> POINT_MAPPER = (rs, i) -> new RouteHistoryPoint(
            rs.getString("route_no"),
            rs.getString("route_name"),
            toInstant(rs.getTimestamp("window_start")),
            toInstant(rs.getTimestamp("window_end")),
            rs.getDouble("avg_delay_seconds"),
            rs.getInt("max_delay_seconds"),
            rs.getLong("sample_count"),
            rs.getInt("active_vehicles"),
            rs.getString("delay_level"));

    private static final RowMapper<RouteOption> OPTION_MAPPER = (rs, i) -> new RouteOption(
            rs.getString("route_no"),
            rs.getString("route_name"),
            rs.getLong("window_count"),
            toInstant(rs.getTimestamp("latest_window")));

    private final JdbcTemplate jdbc;

    public RouteDelayHistoryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<RouteHistoryPoint> findSeries(List<String> routeNumbers, Instant since) {
        if (routeNumbers.isEmpty()) {
            return List.of();
        }
        return query(() -> jdbc.query(
                SERIES_SQL,
                POINT_MAPPER,
                Timestamp.from(since),
                routeNumbers.toArray(String[]::new)));
    }

    public List<RouteOption> findAvailableRoutes(Instant since, int limit) {
        return query(() -> jdbc.query(OPTIONS_SQL, OPTION_MAPPER, Timestamp.from(since), limit));
    }

    /**
     * Per-route history and alert counts for the routes screen, keyed by route id.
     *
     * <p>A FULL OUTER JOIN of two independent aggregates: a route can have measured windows but have
     * never crossed an alert threshold, and — after a retention window has rolled — can have an old
     * alert with no surviving history. An inner join would silently drop whichever side is missing,
     * which is exactly the enrichment mistake the topology avoids with its left joins.
     */
    public Map<Long, RouteStats> findRouteStats(Instant since) {
        Map<Long, RouteStats> out = new LinkedHashMap<>();
        query(() -> jdbc.query(STATS_SQL, (rs, i) -> {
            out.put(rs.getLong("route_id"), new RouteStats(
                    rs.getLong("route_id"),
                    rs.getString("route_no"),
                    rs.getString("route_name"),
                    rs.getLong("history_windows"),
                    rs.getLong("alert_count"),
                    toInstant(rs.getTimestamp("last_alert_at"))));
            return null;
        }, Timestamp.from(since), Timestamp.from(since)));
        return out;
    }

    private static final String STATS_SQL = """
            SELECT COALESCE(h.route_id, a.route_id)     AS route_id,
                   COALESCE(h.route_no, a.route_no)     AS route_no,
                   COALESCE(h.route_name, a.route_name) AS route_name,
                   COALESCE(h.history_windows, 0)       AS history_windows,
                   COALESCE(a.alert_count, 0)           AS alert_count,
                   a.last_alert_at                      AS last_alert_at
              FROM (
                    SELECT route_id,
                           MAX(route_no)                AS route_no,
                           MAX(route_name)              AS route_name,
                           COUNT(DISTINCT window_start) AS history_windows
                      FROM route_delay_history
                     WHERE window_start >= ?
                     GROUP BY route_id
                   ) h
              FULL OUTER JOIN (
                    SELECT route_id,
                           MAX(route_no)     AS route_no,
                           MAX(route_name)   AS route_name,
                           COUNT(*)          AS alert_count,
                           MAX(triggered_at) AS last_alert_at
                      FROM alert_history
                     WHERE triggered_at >= ?
                     GROUP BY route_id
                   ) a ON a.route_id = h.route_id
            """;

    /** History and alerting activity for one route, over the requested window. */
    public record RouteStats(long routeId,
                             String routeNo,
                             String routeName,
                             long historyWindows,
                             long alertCount,
                             Instant lastAlertAt) {
    }

    /**
     * The table belongs to the Kafka Connect sink, which a reader of this project may simply not
     * have registered yet. That is a missing optional feature, not a fault: report it once and hand
     * back nothing, so the dashboard can say "no history yet" instead of failing.
     */
    private <T> List<T> query(java.util.function.Supplier<List<T>> call) {
        try {
            return call.get();
        } catch (BadSqlGrammarException e) {
            log.warn("route_delay_history is not queryable yet — has the Kafka Connect sink been "
                    + "registered? See the Quick start section of the README. ({})", e.getMessage());
            return List.of();
        }
    }

    private static Instant toInstant(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }
}
