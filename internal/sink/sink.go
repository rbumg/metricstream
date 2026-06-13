// Package sink defines the Sink abstraction that persists rollups, plus an
// in-memory implementation for tests and a TimescaleDB/Postgres implementation
// that writes idempotently.
package sink

import (
	"context"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// Sink persists rollups. Implementations MUST be idempotent: writing the same
// (SeriesKey, BucketStart) more than once must leave the stored row equal to
// the last written rollup, never an accumulation across writes. This is the
// property that makes restart/replay safe.
//
// A rollup for a given (series, bucket) is the complete aggregate for that
// window as computed from the source's full message set, so overwriting is the
// correct conflict resolution: a replay recomputes the identical rollup (or a
// strictly more complete one if more samples have since arrived) and overwrites.
type Sink interface {
	WriteRollups(ctx context.Context, rollups []aggregator.Rollup) error
	Close() error
}
