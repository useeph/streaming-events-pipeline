-- Schema for the streaming events pipeline. Executed once by the postgres
-- container on first start (docker-entrypoint-initdb.d).

-- Validated, row-level clickstream events (written by stage 1).
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT        NOT NULL,
    user_id         INTEGER     NOT NULL,
    session_id      TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,
    page            TEXT        NOT NULL,
    referrer        TEXT,
    device          TEXT,
    country         TEXT,
    duration_ms     INTEGER,
    price           DOUBLE PRECISION,
    event_ts        TIMESTAMPTZ NOT NULL,
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    batch_id        BIGINT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS events_event_ts_idx ON events (event_ts);

-- Rows that failed one or more Great Expectations checks (written by stage 1).
CREATE TABLE IF NOT EXISTS bad_records (
    id                   BIGSERIAL PRIMARY KEY,
    raw_value            TEXT,
    failure_reasons      TEXT        NOT NULL,
    failed_expectations  INTEGER     NOT NULL,
    kafka_partition      INTEGER,
    kafka_offset         BIGINT,
    batch_id             BIGINT,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 5-minute tumbling window aggregates (written by stage 2, upserted).
CREATE TABLE IF NOT EXISTS event_counts_5m (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    event_type       TEXT        NOT NULL,
    event_count      BIGINT      NOT NULL,
    unique_users     BIGINT      NOT NULL,
    revenue          DOUBLE PRECISION,
    avg_duration_ms  DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, event_type)
);

-- One row per stage-1 micro-batch: how many rows passed / failed validation.
CREATE TABLE IF NOT EXISTS batch_audit (
    batch_id          BIGINT      NOT NULL,
    total_rows        BIGINT      NOT NULL,
    good_rows         BIGINT      NOT NULL,
    bad_rows          BIGINT      NOT NULL,
    gx_success        BOOLEAN     NOT NULL,
    gx_duration_ms    INTEGER     NOT NULL,
    batch_duration_ms INTEGER     NOT NULL,
    processed_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Streaming query progress captured by a StreamingQueryListener
-- (includes rows dropped by the watermark in the aggregation stage).
CREATE TABLE IF NOT EXISTS stream_progress (
    query_name                  TEXT        NOT NULL,
    batch_id                    BIGINT      NOT NULL,
    num_input_rows              BIGINT,
    input_rows_per_second       DOUBLE PRECISION,
    processed_rows_per_second   DOUBLE PRECISION,
    rows_dropped_by_watermark   BIGINT,
    state_rows_total            BIGINT,
    watermark                   TEXT,
    batch_duration_ms           BIGINT,
    recorded_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);
