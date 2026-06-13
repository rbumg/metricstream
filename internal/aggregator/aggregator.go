// Package aggregator contains the pure, infrastructure-free core of
// metricstream. It assigns metric samples to fixed time-bucketed windows per
// series, maintains count/sum/min/max and streaming p95/p99 estimates, and
// emits completed rollups once their window has closed plus a grace period.
//
// The core is deterministic and depends only on an injected clock, so it can be
// exercised exhaustively in unit tests with no external services.
package aggregator

import (
	"sort"
	"time"
)

// Clock supplies the current time to the Aggregator. Production code uses a
// wall-clock implementation; tests inject a controllable clock so that flush
// boundaries and lateness are fully deterministic.
type Clock interface {
	Now() time.Time
}

// Config controls windowing behaviour.
type Config struct {
	// Window is the fixed bucket size, e.g. time.Minute.
	Window time.Duration
	// Lateness is how long after a window closes the Aggregator keeps the
	// bucket open to absorb out-of-order or delayed samples. A sample whose
	// event time is older than the watermark (now - Window - Lateness) is
	// dropped as too late.
	Lateness time.Duration
}

func (c Config) withDefaults() Config {
	if c.Window <= 0 {
		c.Window = time.Minute
	}
	if c.Lateness < 0 {
		c.Lateness = 0
	}
	return c
}

// Aggregator maintains in-flight buckets and produces rollups. It is not
// safe for concurrent use; drive it from a single goroutine (the pipeline owns
// this responsibility).
type Aggregator struct {
	cfg   Config
	clock Clock

	// buckets is indexed by series then by bucket start (unix nanos) so that a
	// sample can be routed to the exact window it belongs to regardless of
	// arrival order.
	buckets map[SeriesKey]map[int64]*bucket

	// droppedLate counts samples rejected for being older than the watermark.
	droppedLate uint64
}

// New constructs an Aggregator. A nil clock is rejected by the caller; the
// pipeline always provides one.
func New(cfg Config, clock Clock) *Aggregator {
	return &Aggregator{
		cfg:     cfg.withDefaults(),
		clock:   clock,
		buckets: make(map[SeriesKey]map[int64]*bucket),
	}
}

// Add routes a sample into its bucket. It returns false if the sample was
// dropped for being too late (older than the current watermark), true
// otherwise.
//
// Add is idempotent only at the bucket level, not the sample level: the same
// sample added twice is counted twice here. End-to-end idempotency against
// replays is provided by the sink's keyed UPSERT, which overwrites a bucket's
// rollup rather than accumulating across writes. See the package and sink
// documentation for the full idempotency story.
func (a *Aggregator) Add(s Sample) bool {
	start := bucketStart(s.Timestamp, a.cfg.Window)
	if start.Before(a.watermark()) {
		a.droppedLate++
		return false
	}

	key := seriesKey(s.Name, s.Labels)
	bySeries := a.buckets[key]
	if bySeries == nil {
		bySeries = make(map[int64]*bucket)
		a.buckets[key] = bySeries
	}

	startNanos := start.UnixNano()
	b := bySeries[startNanos]
	if b == nil {
		b = newBucket(key, s.Name, cloneLabels(s.Labels), start)
		bySeries[startNanos] = b
	}
	b.add(s.Value)
	return true
}

// watermark is the lower bound on event time the Aggregator still accepts. Any
// bucket whose start is before the watermark is considered closed and eligible
// for flushing; any sample older than it is too late.
func (a *Aggregator) watermark() time.Time {
	return a.clock.Now().Add(-a.cfg.Window - a.cfg.Lateness)
}

// Flush removes and returns every bucket whose window has closed (its end plus
// the lateness grace period is at or before now). The returned rollups are
// sorted deterministically by series key then bucket start so output order does
// not depend on map iteration.
//
// Buckets that are still open are retained for future samples.
func (a *Aggregator) Flush() []Rollup {
	wm := a.watermark()
	var out []Rollup

	for key, bySeries := range a.buckets {
		for startNanos, b := range bySeries {
			if !b.start.Before(wm) {
				continue // window still open
			}
			out = append(out, b.toRollup())
			delete(bySeries, startNanos)
		}
		if len(bySeries) == 0 {
			delete(a.buckets, key)
		}
	}

	sortRollups(out)
	return out
}

// FlushAll removes and returns every open bucket regardless of the watermark.
// It is used during graceful shutdown to persist partial in-flight windows so
// no observations are lost.
func (a *Aggregator) FlushAll() []Rollup {
	out := make([]Rollup, 0, a.OpenBuckets())
	for key, bySeries := range a.buckets {
		for _, b := range bySeries {
			out = append(out, b.toRollup())
		}
		delete(a.buckets, key)
	}
	sortRollups(out)
	return out
}

// DroppedLate reports the number of samples rejected for being too late since
// the Aggregator was created.
func (a *Aggregator) DroppedLate() uint64 { return a.droppedLate }

// OpenBuckets reports the number of in-flight buckets currently held in memory.
func (a *Aggregator) OpenBuckets() int {
	n := 0
	for _, bySeries := range a.buckets {
		n += len(bySeries)
	}
	return n
}

func sortRollups(r []Rollup) {
	sort.Slice(r, func(i, j int) bool {
		if r[i].SeriesKey != r[j].SeriesKey {
			return r[i].SeriesKey < r[j].SeriesKey
		}
		return r[i].BucketStart.Before(r[j].BucketStart)
	})
}

func cloneLabels(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
