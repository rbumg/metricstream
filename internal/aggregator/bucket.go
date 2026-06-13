package aggregator

import (
	"math"
	"time"
)

// Rollup is the aggregated result for a single (series, bucket) pair. It is the
// unit that gets persisted to the sink.
//
// The combination of SeriesKey and BucketStart is the idempotency key: writing
// the same Rollup twice (for example after a replay) must not change the stored
// totals. Sinks enforce this with an UPSERT keyed on those two fields.
type Rollup struct {
	SeriesKey   SeriesKey
	Name        string
	Labels      map[string]string
	BucketStart time.Time
	Count       uint64
	Sum         float64
	Min         float64
	Max         float64
	P95         float64
	P99         float64
}

// bucket accumulates samples that fall within one fixed time window for one
// series. It is mutated in place as samples arrive and frozen into a Rollup on
// flush.
type bucket struct {
	seriesKey SeriesKey
	name      string
	labels    map[string]string
	start     time.Time

	count uint64
	sum   float64
	min   float64
	max   float64
	p95   *pSquare
	p99   *pSquare
}

func newBucket(key SeriesKey, name string, labels map[string]string, start time.Time) *bucket {
	return &bucket{
		seriesKey: key,
		name:      name,
		labels:    labels,
		start:     start,
		min:       math.Inf(1),
		max:       math.Inf(-1),
		p95:       newPSquare(0.95),
		p99:       newPSquare(0.99),
	}
}

func (b *bucket) add(value float64) {
	b.count++
	b.sum += value
	if value < b.min {
		b.min = value
	}
	if value > b.max {
		b.max = value
	}
	b.p95.observe(value)
	b.p99.observe(value)
}

func (b *bucket) toRollup() Rollup {
	return Rollup{
		SeriesKey:   b.seriesKey,
		Name:        b.name,
		Labels:      b.labels,
		BucketStart: b.start,
		Count:       b.count,
		Sum:         b.sum,
		Min:         b.min,
		Max:         b.max,
		P95:         b.p95.value(),
		P99:         b.p99.value(),
	}
}

// bucketStart truncates t down to the start of the window of size d that
// contains it. Truncation is anchored to the Unix epoch so that windows are
// stable and independent of process start time, which keeps bucket boundaries
// identical across restarts and across processes.
func bucketStart(t time.Time, d time.Duration) time.Time {
	return t.Truncate(d).UTC()
}
