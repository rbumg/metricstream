-- metricstream schema: time-bucketed metric rollups stored as a TimescaleDB
-- hypertable.
--
-- The unique key (series_key, bucket_start) is what makes sink writes
-- idempotent: re-processing the same window after a restart or replay performs
-- an UPSERT that overwrites the row rather than inserting a duplicate, so totals
-- never double-count.

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS metric_rollups (
    series_key   TEXT             NOT NULL,
    name         TEXT             NOT NULL,
    labels       JSONB            NOT NULL DEFAULT '{}'::jsonb,
    bucket_start TIMESTAMPTZ      NOT NULL,
    count        BIGINT           NOT NULL,
    sum          DOUBLE PRECISION NOT NULL,
    min          DOUBLE PRECISION NOT NULL,
    max          DOUBLE PRECISION NOT NULL,
    p95          DOUBLE PRECISION NOT NULL,
    p99          DOUBLE PRECISION NOT NULL,
    -- Idempotency key. bucket_start is part of the key (and the partitioning
    -- column) so the constraint is compatible with a hypertable.
    PRIMARY KEY (series_key, bucket_start)
);

-- Promote the table to a hypertable partitioned on bucket_start. The chunk
-- interval should comfortably exceed the rollup window; one day is a reasonable
-- default for 1m rollups.
SELECT create_hypertable(
    'metric_rollups',
    'bucket_start',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

-- Common query pattern: fetch a series' rollups over a time range.
CREATE INDEX IF NOT EXISTS metric_rollups_series_time_idx
    ON metric_rollups (series_key, bucket_start DESC);

-- Query by metric name across series.
CREATE INDEX IF NOT EXISTS metric_rollups_name_time_idx
    ON metric_rollups (name, bucket_start DESC);
