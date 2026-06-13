package sink

import (
	"context"
	"sync"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// memKey mirrors the database unique constraint: a rollup is identified by its
// series key and bucket start (as unix nanos for comparability).
type memKey struct {
	series aggregator.SeriesKey
	bucket int64
}

// Memory is an in-memory Sink. It models the idempotent UPSERT semantics of the
// database sink exactly: a second write for the same (series, bucket) overwrites
// the first rather than accumulating. It is used in tests and for local runs.
type Memory struct {
	mu      sync.Mutex
	rows    map[memKey]aggregator.Rollup
	writes  int // total WriteRollups calls, for assertions about idempotency
	upserts int // total individual rollup upserts
}

// NewMemory creates an empty in-memory sink.
func NewMemory() *Memory {
	return &Memory{rows: make(map[memKey]aggregator.Rollup)}
}

// WriteRollups implements Sink.
func (m *Memory) WriteRollups(_ context.Context, rollups []aggregator.Rollup) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writes++
	for _, r := range rollups {
		m.rows[memKey{series: r.SeriesKey, bucket: r.BucketStart.UnixNano()}] = r
		m.upserts++
	}
	return nil
}

// Close implements Sink.
func (m *Memory) Close() error { return nil }

// Rollups returns a snapshot of the stored rollups. Used by tests.
func (m *Memory) Rollups() []aggregator.Rollup {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]aggregator.Rollup, 0, len(m.rows))
	for _, r := range m.rows {
		out = append(out, r)
	}
	return out
}

// Get returns the stored rollup for a series and bucket, if present.
func (m *Memory) Get(series aggregator.SeriesKey, bucketNanos int64) (aggregator.Rollup, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[memKey{series: series, bucket: bucketNanos}]
	return r, ok
}

// Len returns the number of distinct stored rollups.
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.rows)
}

// Upserts returns the total number of individual rollup upserts performed.
func (m *Memory) Upserts() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.upserts
}
