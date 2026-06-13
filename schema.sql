-- Convenience copy of the full schema. For incremental deployments apply the
-- numbered files under migrations/ instead. This file is identical to
-- migrations/0001_metric_rollups.sql and is mounted by docker-compose to
-- initialise the local TimescaleDB instance.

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
    PRIMARY KEY (series_key, bucket_start)
);

SELECT create_hypertable(
    'metric_rollups',
    'bucket_start',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists       => TRUE
);

CREATE INDEX IF NOT EXISTS metric_rollups_series_time_idx
    ON metric_rollups (series_key, bucket_start DESC);

CREATE INDEX IF NOT EXISTS metric_rollups_name_time_idx
    ON metric_rollups (name, bucket_start DESC);
