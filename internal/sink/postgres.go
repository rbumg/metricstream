package sink

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// Postgres is a Sink backed by TimescaleDB (a Postgres extension). Rollups are
// written into a hypertable via an idempotent UPSERT keyed on
// (series_key, bucket_start), so replays overwrite rather than duplicate.
type Postgres struct {
	pool  *pgxpool.Pool
	table string
}

// PostgresConfig configures the database sink.
type PostgresConfig struct {
	// DSN is a libpq connection string or URL.
	DSN string
	// Table is the destination hypertable name. Defaults to "metric_rollups".
	Table string
}

const defaultTable = "metric_rollups"

// NewPostgres opens a connection pool and verifies connectivity.
func NewPostgres(ctx context.Context, cfg PostgresConfig) (*Postgres, error) {
	if cfg.DSN == "" {
		return nil, fmt.Errorf("postgres sink: DSN is required")
	}
	table := cfg.Table
	if table == "" {
		table = defaultTable
	}

	pool, err := pgxpool.New(ctx, cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}

	return &Postgres{pool: pool, table: table}, nil
}

// WriteRollups implements Sink. All rollups are written in a single batch within
// one transaction. The ON CONFLICT clause makes each write idempotent.
func (p *Postgres) WriteRollups(ctx context.Context, rollups []aggregator.Rollup) error {
	if len(rollups) == 0 {
		return nil
	}

	// Identifiers are not user-supplied (table is operator-configured), but we
	// still build the statement once with the configured table name.
	stmt := fmt.Sprintf(`
INSERT INTO %s
    (series_key, name, labels, bucket_start, count, sum, min, max, p95, p99)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (series_key, bucket_start) DO UPDATE SET
    name  = EXCLUDED.name,
    labels = EXCLUDED.labels,
    count = EXCLUDED.count,
    sum   = EXCLUDED.sum,
    min   = EXCLUDED.min,
    max   = EXCLUDED.max,
    p95   = EXCLUDED.p95,
    p99   = EXCLUDED.p99`, pgx.Identifier{p.table}.Sanitize())

	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	batch := &pgx.Batch{}
	for _, r := range rollups {
		labels, err := json.Marshal(r.Labels)
		if err != nil {
			return fmt.Errorf("marshal labels for %s: %w", r.SeriesKey, err)
		}
		batch.Queue(stmt,
			string(r.SeriesKey),
			r.Name,
			labels,
			r.BucketStart,
			r.Count,
			r.Sum,
			r.Min,
			r.Max,
			r.P95,
			r.P99,
		)
	}

	br := tx.SendBatch(ctx, batch)
	for range rollups {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("upsert rollup: %w", err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("close batch: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// Close releases the connection pool.
func (p *Postgres) Close() error {
	p.pool.Close()
	return nil
}
