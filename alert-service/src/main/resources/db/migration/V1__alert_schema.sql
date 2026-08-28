-- Schema owned by alert-service.
--
-- IF NOT EXISTS throughout because the local Docker stack also seeds these tables from
-- docker/postgres/init.sql for the benefit of the Kafka Connect sink. Whichever runs first wins,
-- and the other is a no-op, so the stack starts cleanly in either order.

CREATE TABLE IF NOT EXISTS alert_history (
    id                BIGSERIAL PRIMARY KEY,
    -- Deterministic id from the Streams topology (route + window + level). The unique constraint
    -- is what makes the consumer idempotent under at-least-once delivery and replays.
    alert_id          VARCHAR(128) NOT NULL UNIQUE,
    route_id          BIGINT       NOT NULL,
    route_no          VARCHAR(64)  NOT NULL,
    route_name        VARCHAR(255),
    delay_level       VARCHAR(32)  NOT NULL,
    avg_delay_seconds DOUBLE PRECISION NOT NULL,
    max_delay_seconds INTEGER      NOT NULL,
    active_vehicles   INTEGER      NOT NULL,
    headline          VARCHAR(512) NOT NULL,
    window_start      TIMESTAMPTZ  NOT NULL,
    window_end        TIMESTAMPTZ  NOT NULL,
    triggered_at      TIMESTAMPTZ  NOT NULL,
    received_at       TIMESTAMPTZ  NOT NULL
);

-- The dashboard's opening query is "newest alerts first", and route filtering is the common refinement.
CREATE INDEX IF NOT EXISTS idx_alert_history_triggered_at ON alert_history (triggered_at DESC);
CREATE INDEX IF NOT EXISTS idx_alert_history_route_no ON alert_history (route_no, triggered_at DESC);

CREATE TABLE IF NOT EXISTS commuter_subscription (
    id            BIGSERIAL PRIMARY KEY,
    commuter_name VARCHAR(128) NOT NULL,
    route_no      VARCHAR(64)  NOT NULL,
    -- Minimum severity worth interrupting this person for: MINOR, MODERATE or SEVERE.
    minimum_level VARCHAR(32)  NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_commuter_route UNIQUE (commuter_name, route_no)
);

-- Every incoming alert asks "who is watching this route", so the lookup is indexed.
CREATE INDEX IF NOT EXISTS idx_subscription_route_no ON commuter_subscription (route_no);
