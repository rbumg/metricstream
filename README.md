# metricstream

`metricstream` is a streaming metrics rollup service. It consumes a stream of
metric samples, aggregates them into fixed time-bucketed windows per series, and
writes the resulting rollups (`count`, `sum`, `min`, `max`, and streaming
`p95`/`p99` estimates) idempotently into a TimescaleDB hypertable.

The defining design goal is **replay safety**: a crash, restart, or
re-delivery from the message broker never double-counts. Rollups are keyed on
`(series, bucket)` and written with an idempotent `UPSERT`, so re-processing a
window overwrites its row instead of accumulating onto it.

## Why it is built this way

Raw metric samples are expensive to store and slow to query at scale. The common
remedy is pre-aggregation into time buckets. Doing that correctly in a streaming
system is harder than it looks because:

- Messaging systems give **at-least-once** delivery, so the same sample can
  arrive more than once.
- Processes restart, and a durable consumer will **replay** unacknowledged
  messages.
- Samples arrive **out of order** and **late** relative to their event time.

`metricstream` addresses each of these explicitly rather than hoping they do not
happen. See [Idempotency](#idempotency-design) and
[Windowing and lateness](#windowing-and-lateness).

## Architecture

```
                +-------------------+
   metric       |      Source       |   NATS JetStream (durable pull consumer)
   producers -->|  (interface)      |   or in-memory channel (tests / local)
                +---------+---------+
                          | aggregator.Sample
                          v
                +-------------------+
                |    Aggregator     |   pure, deterministic, clock-injected
                |  - bucket assign  |   count / sum / min / max
                |  - streaming p95  |   P-Square quantile estimator
                |  - lateness/flush |   per (series, bucket)
                +---------+---------+
                          | []aggregator.Rollup (on flush)
                          v
                +-------------------+
                |       Sink        |   TimescaleDB hypertable, idempotent UPSERT
                |   (interface)     |   or in-memory map (tests / local)
                +-------------------+

   self-metrics: Prometheus  /metrics    health: /healthz   logs: slog (JSON)
```

The three stages are decoupled by interfaces (`source.Source`, `sink.Sink`) and
an infrastructure-free core (`internal/aggregator`). The core depends only on an
injected `Clock`, so the entire windowing and aggregation behaviour is tested
deterministically with no broker and no database.

### Packages

| Package                  | Responsibility                                                        |
| ------------------------ | --------------------------------------------------------------------- |
| `internal/aggregator`    | Pure windowing core: bucket assignment, stats, streaming quantiles    |
| `internal/source`        | `Source` interface; NATS JetStream and in-memory implementations      |
| `internal/sink`          | `Sink` interface; TimescaleDB/Postgres and in-memory implementations  |
| `internal/pipeline`      | Wires Source → Aggregator → Sink; owns flushing and graceful shutdown |
| `internal/metrics`       | Prometheus self-metrics                                               |
| `internal/config`        | Environment-based configuration                                       |
| `cmd/metricstream`       | Service entry point                                                   |
| `cmd/samplegen`          | Helper that publishes synthetic samples for local runs                |

## Data flow

1. A producer publishes a JSON sample to the NATS subject (default
   `metrics.samples`):

   ```json
   {
     "name": "http.request.duration",
     "labels": { "method": "GET", "status": "200" },
     "value": 12.5,
     "timestamp": "2026-06-13T12:00:00Z"
   }
   ```

2. The `Source` decodes each message into an `aggregator.Sample`. A durable pull
   consumer means the service resumes from its last acknowledged position after
   a restart.

3. The `Aggregator` derives a stable `SeriesKey` from the metric name and its
   labels (label order does not matter), truncates the sample's **event-time**
   timestamp to the window boundary, and accumulates it into the corresponding
   bucket.

4. On every flush tick the pipeline asks the aggregator for all **closed**
   buckets (those whose window has ended, plus a lateness grace period) and
   writes them to the sink. On shutdown it flushes **all** in-flight buckets so
   no partial window is lost.

5. The `Sink` performs one `UPSERT` per rollup keyed on
   `(series_key, bucket_start)`.

A sample is acknowledged to the broker only after it has been aggregated, giving
at-least-once delivery into a pipeline whose final write is idempotent.

## Idempotency design

End-to-end idempotency is a property of the **whole pipeline**, built from two
pieces:

1. **Deterministic recomputation.** A rollup for a `(series, bucket)` is the
   complete aggregate of every sample that fell in that window. Feeding the same
   samples through the aggregator always produces the same `count`, `sum`,
   `min`, `max`, and the same (deterministic) quantile estimates. This is
   verified by `TestReprocessingIsDeterministic`.

2. **Keyed UPSERT.** The sink writes each rollup with

   ```sql
   INSERT INTO metric_rollups (...) VALUES (...)
   ON CONFLICT (series_key, bucket_start) DO UPDATE SET ...
   ```

   so a write for an existing `(series, bucket)` **overwrites** the row rather
   than inserting a duplicate or adding to it.

Putting these together: if the broker re-delivers a window's samples after a
crash, the aggregator recomputes the identical rollup (or a strictly more
complete one, if additional samples for that window have since arrived) and the
sink overwrites the row. The stored value converges to the correct aggregate and
never drifts upward from double-counting. `TestPipelineReplayIsIdempotent` runs
the same stream through two independent pipelines sharing one sink and asserts
the stored row is unchanged and unduplicated.

Note the scope: the aggregator's in-memory `Add` is *not* sample-level
idempotent (adding the same sample twice within one run counts it twice). The
guarantee is at the **window** level across runs, which is exactly what protects
against restart/replay. The in-memory sink models the database's UPSERT
semantics precisely so this is exercised offline.

## Windowing and lateness

- **Window** (`METRICSTREAM_WINDOW`, default `1m`) is the bucket size. Buckets
  are anchored to the Unix epoch via truncation, so boundaries are identical
  across processes and restarts.
- **Lateness** (`METRICSTREAM_LATENESS`, default `30s`) is how long a closed
  window stays open to absorb out-of-order or delayed samples. The aggregator
  maintains a watermark at `now - window - lateness`; a sample whose bucket
  starts before the watermark is dropped and counted in
  `metricstream_samples_dropped_total`.
- **Flush interval** (`METRICSTREAM_FLUSH_INTERVAL`, default `10s`) is how often
  closed buckets are drained to the sink.

The streaming quantiles use the P-Square algorithm (Jain & Chlamtac, 1985),
which estimates `p95`/`p99` in constant memory without retaining the observed
values. It is an approximation; it is accurate for well-populated buckets and
returns the exact order statistic for buckets with fewer than five samples.

## Schema

The destination is a TimescaleDB hypertable. Full DDL lives in
[`schema.sql`](schema.sql) and [`migrations/`](migrations).

```sql
CREATE TABLE metric_rollups (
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
    PRIMARY KEY (series_key, bucket_start)   -- idempotency key
);

SELECT create_hypertable('metric_rollups', 'bucket_start',
    chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);
```

`bucket_start` is both the idempotency key component and the hypertable
partitioning column, which keeps the primary key compatible with TimescaleDB's
partitioning requirements.

## Running locally

The provided `docker-compose.yml` brings up NATS (with JetStream), TimescaleDB
(initialised from `schema.sql`), and the service:

```sh
docker compose up --build
```

Then publish synthetic samples with the helper:

```sh
go run ./cmd/samplegen -url nats://localhost:4222 -rate 200 -duration 1m
```

Inspect the rollups:

```sh
psql "postgres://metricstream:metricstream@localhost:5432/metricstream" \
  -c "SELECT name, labels, bucket_start, count, sum, p95, p99
      FROM metric_rollups ORDER BY bucket_start DESC LIMIT 20;"
```

Self-metrics and health are served on port 9090:

```sh
curl -s localhost:9090/metrics | grep metricstream_
curl -s localhost:9090/healthz
```

## Configuration

All configuration is via environment variables.

| Variable                       | Default                     | Description                                  |
| ------------------------------ | --------------------------- | -------------------------------------------- |
| `METRICSTREAM_NATS_URL`        | `nats://localhost:4222`     | NATS server URL                              |
| `METRICSTREAM_NATS_STREAM`     | `METRICS`                   | JetStream stream name                        |
| `METRICSTREAM_NATS_SUBJECT`    | `metrics.samples`           | Subject samples are published on             |
| `METRICSTREAM_NATS_DURABLE`    | `metricstream`              | Durable consumer name (enables replay)       |
| `METRICSTREAM_POSTGRES_DSN`    | *(required)*                | TimescaleDB/Postgres connection string       |
| `METRICSTREAM_POSTGRES_TABLE`  | `metric_rollups`            | Destination hypertable                       |
| `METRICSTREAM_WINDOW`          | `1m`                        | Rollup bucket size                           |
| `METRICSTREAM_LATENESS`        | `30s`                       | Grace period for late samples                |
| `METRICSTREAM_FLUSH_INTERVAL`  | `10s`                       | How often closed buckets are flushed         |
| `METRICSTREAM_METRICS_ADDR`    | `:9090`                     | Address for `/metrics` and `/healthz`        |
| `METRICSTREAM_LOG_LEVEL`       | `info`                      | `debug`, `info`, `warn`, or `error`          |

## Observability

Prometheus metrics exposed at `/metrics`:

| Metric                                   | Type      | Meaning                                          |
| ---------------------------------------- | --------- | ------------------------------------------------ |
| `metricstream_samples_processed_total`   | counter   | Samples successfully aggregated                  |
| `metricstream_samples_dropped_total`     | counter   | Samples dropped for being past the watermark     |
| `metricstream_buckets_flushed_total`     | counter   | Rollups written to the sink                      |
| `metricstream_sink_errors_total`         | counter   | Failed sink write attempts                       |
| `metricstream_open_buckets`              | gauge     | In-flight buckets held in memory                 |
| `metricstream_flush_duration_seconds`    | histogram | Wall time per sink flush batch                   |

Logs are structured JSON via `log/slog`.

## Development

No external services are required for the test suite; everything runs against the
in-memory `Source` and `Sink`.

```sh
make build      # compile to ./bin/metricstream
make test       # go test ./...
make race       # go test -race ./...
make vet        # go vet ./...
make fmt-check   # verify gofmt cleanliness
make lint       # golangci-lint run
```

The aggregator tests cover bucket assignment and truncation, `min`/`max`/`sum`/
`count` correctness (including negatives), late-sample acceptance within the
grace period, dropping of too-late samples, flush boundaries, deterministic
re-processing, and label-order-independent series identity. The pipeline tests
run the full Source → Aggregator → Sink path in-memory, including a replay test
that asserts idempotency end to end.

## License

MIT. See [LICENSE](LICENSE).
