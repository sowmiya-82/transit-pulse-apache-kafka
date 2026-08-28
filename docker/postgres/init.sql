-- Transit Pulse - local Postgres bootstrap.
--
-- Runs exactly once, the first time the postgres data volume is created
-- (docker-entrypoint-initdb.d). Wipe it with `docker compose down -v` to re-run.
--
-- The route_delay_history table is also creatable by the JDBC sink itself
-- (auto.create=true), but it is declared here so the shape is explicit, the
-- column types are ours rather than the connector's defaults, and the indexes
-- exist before the first batch lands.

-- =============================================================================
-- route_delay_history
-- Append-only log of the delay aggregates emitted by delay-processor on the
-- topic transit.route-delays.v1. One row per (route, 15-minute window) emission;
-- because Kafka Streams re-emits a window as more data arrives, the same window
-- can legitimately appear more than once - the latest computed_at wins.
-- =============================================================================
CREATE TABLE IF NOT EXISTS route_delay_history (
    id                  BIGSERIAL PRIMARY KEY,
    -- Avro: routeId (long) - MTC internal route identifier.
    route_id            BIGINT           NOT NULL,
    -- Avro: routeNo (string) - the number on the bus, e.g. "29C".
    route_no            VARCHAR(32)      NOT NULL,
    -- Avro: routeName (nullable string) - human readable origin -> destination.
    route_name          VARCHAR(255),
    -- Avro: windowStart / windowEnd (timestamp-millis) - tumbling window bounds.
    window_start        TIMESTAMP        NOT NULL,
    window_end          TIMESTAMP        NOT NULL,
    -- Avro: avgDelaySeconds (double), maxDelaySeconds (int).
    avg_delay_seconds   DOUBLE PRECISION NOT NULL,
    max_delay_seconds   INTEGER          NOT NULL,
    -- Avro: sampleCount (long) - arrivals folded into this window.
    sample_count        BIGINT           NOT NULL,
    -- Avro: activeVehicles (int) - distinct vehicles seen in the window.
    active_vehicles     INTEGER          NOT NULL,
    -- Avro: delayLevel (enum) - stored as text; the enum symbol is written verbatim
    -- (ON_TIME / MINOR / MODERATE / SEVERE ...). Left unconstrained on purpose so
    -- adding a symbol to the Avro schema does not break the sink.
    delay_level         VARCHAR(32)      NOT NULL,
    -- Avro: computedAt (timestamp-millis) - when the processor emitted the record.
    computed_at         TIMESTAMP        NOT NULL
);

-- Primary access pattern: "show me this route's recent windows", newest first.
CREATE INDEX IF NOT EXISTS idx_rdh_route_window
    ON route_delay_history (route_id, window_start DESC);

-- Dashboards slice by the human-facing route number rather than the internal id.
CREATE INDEX IF NOT EXISTS idx_rdh_route_no_window
    ON route_delay_history (route_no, window_start DESC);

-- "What was bad in the last hour, across the whole network?"
CREATE INDEX IF NOT EXISTS idx_rdh_window_start
    ON route_delay_history (window_start DESC);

-- Cheap lookup for the severity filters used by the alerting views.
CREATE INDEX IF NOT EXISTS idx_rdh_delay_level
    ON route_delay_history (delay_level, window_start DESC);

COMMENT ON TABLE route_delay_history IS
    'Append-only sink of transit.route-delays.v1: per-route windowed delay aggregates.';


-- =============================================================================
-- commuter_subscription
-- Who wants to hear about which route, and how bad it has to get before we
-- bother them. Read by alert-service when a delay record crosses a threshold.
-- =============================================================================
CREATE TABLE IF NOT EXISTS commuter_subscription (
    id             BIGSERIAL     PRIMARY KEY,
    commuter_name  VARCHAR(128)  NOT NULL,
    -- Matches route_delay_history.route_no, e.g. "29C". Length must stay in step with
    -- CommuterSubscription in alert-service, which validates its mapping against this table.
    route_no       VARCHAR(64)   NOT NULL,
    -- Minimum delay_level that triggers a notification for this subscriber.
    minimum_level  VARCHAR(32)   NOT NULL,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    -- One subscription per person per route; re-subscribing updates, not duplicates.
    CONSTRAINT uq_commuter_subscription_name_route UNIQUE (commuter_name, route_no)
);

-- Alert fan-out looks up subscribers by route, so this is the hot index.
CREATE INDEX IF NOT EXISTS idx_commuter_subscription_route_no
    ON commuter_subscription (route_no);

COMMENT ON TABLE commuter_subscription IS
    'Commuter alert preferences: which route to watch and the severity floor for notifying.';


-- Handy seed rows for the routes ingest-service polls out of the box.
INSERT INTO commuter_subscription (commuter_name, route_no, minimum_level)
VALUES
    ('demo-commuter', '29C', 'MODERATE'),
    ('demo-commuter', '21G', 'SEVERE')
ON CONFLICT (commuter_name, route_no) DO NOTHING;
