package aggregator

import (
	"math"
	"testing"
	"time"
)

// fakeClock is a controllable clock for deterministic tests.
type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) advance(d time.Duration) { c.now = c.now.Add(d) }

func mustParse(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatalf("parse time %q: %v", s, err)
	}
	return ts.UTC()
}

func newTestAgg(now time.Time, window, lateness time.Duration) (*Aggregator, *fakeClock) {
	clk := &fakeClock{now: now}
	return New(Config{Window: window, Lateness: lateness}, clk), clk
}

func TestBucketAssignmentTruncatesToWindow(t *testing.T) {
	// now sits inside the 12:01 window so both the 12:00 and 12:01 buckets are
	// at or after the watermark and are retained.
	now := mustParse(t, "2026-06-13T12:01:30Z")
	agg, _ := newTestAgg(now, time.Minute, time.Minute)

	// Two samples in the same minute must share one bucket.
	agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:10Z")})
	agg.Add(Sample{Name: "m", Value: 2, Timestamp: mustParse(t, "2026-06-13T12:00:59Z")})
	// A sample in the next minute lands in a different bucket.
	agg.Add(Sample{Name: "m", Value: 3, Timestamp: mustParse(t, "2026-06-13T12:01:00Z")})

	if got := agg.OpenBuckets(); got != 2 {
		t.Fatalf("OpenBuckets = %d, want 2", got)
	}
}

func TestAggregateStatistics(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, clk := newTestAgg(now, time.Minute, 0)

	bucketTS := mustParse(t, "2026-06-13T12:00:00Z")
	values := []float64{5, 1, 9, 3, 7}
	for _, v := range values {
		agg.Add(Sample{Name: "lat", Value: v, Timestamp: bucketTS})
	}

	// Close the bucket before flushing.
	clk.advance(90 * time.Second)
	rollups := agg.Flush()
	if len(rollups) != 1 {
		t.Fatalf("got %d rollups, want 1", len(rollups))
	}
	r := rollups[0]
	if r.Count != 5 {
		t.Errorf("Count = %d, want 5", r.Count)
	}
	if r.Sum != 25 {
		t.Errorf("Sum = %v, want 25", r.Sum)
	}
	if r.Min != 1 {
		t.Errorf("Min = %v, want 1", r.Min)
	}
	if r.Max != 9 {
		t.Errorf("Max = %v, want 9", r.Max)
	}
	if !r.BucketStart.Equal(bucketTS) {
		t.Errorf("BucketStart = %v, want %v", r.BucketStart, bucketTS)
	}
}

func TestFlushOnlyReleasesClosedBuckets(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, clk := newTestAgg(now, time.Minute, 0)

	// Current minute bucket: still open (watermark = now - window = 11:59:30).
	agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:15Z")})
	if got := agg.Flush(); len(got) != 0 {
		t.Fatalf("flush released open bucket: %d rollups", len(got))
	}

	// Advance time past the window end so the bucket closes.
	clk.advance(90 * time.Second) // now = 12:02:00, watermark = 12:01:00
	got := agg.Flush()
	if len(got) != 1 {
		t.Fatalf("flush did not release closed bucket: %d rollups", len(got))
	}
	if agg.OpenBuckets() != 0 {
		t.Fatalf("bucket not removed after flush: %d open", agg.OpenBuckets())
	}
}

func TestLatenessKeepsBucketOpen(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:01:30Z")
	// 1m window, 30s lateness: watermark = now - 90s = 12:00:00.
	agg, _ := newTestAgg(now, time.Minute, 30*time.Second)

	// Bucket 12:00:00 has start == watermark, which is not Before(watermark),
	// so it stays open to absorb late samples.
	agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:45Z")})
	if got := agg.Flush(); len(got) != 0 {
		t.Fatalf("lateness grace not honoured: %d rollups", len(got))
	}
	if agg.OpenBuckets() != 1 {
		t.Fatalf("expected bucket retained, got %d", agg.OpenBuckets())
	}
}

func TestLateSampleAcceptedWithinGrace(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:01:20Z")
	agg, _ := newTestAgg(now, time.Minute, 30*time.Second)

	// Out-of-order arrival for the 12:00 bucket, which is still within grace.
	ok := agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:05Z")})
	if !ok {
		t.Fatalf("late-but-in-grace sample was dropped")
	}
}

func TestTooLateSampleDropped(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:05:00Z")
	agg, _ := newTestAgg(now, time.Minute, 30*time.Second)

	// watermark = 12:03:30; a sample in the 12:00 bucket is far too late.
	ok := agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:30Z")})
	if ok {
		t.Fatalf("expected too-late sample to be dropped")
	}
	if agg.DroppedLate() != 1 {
		t.Fatalf("DroppedLate = %d, want 1", agg.DroppedLate())
	}
	if agg.OpenBuckets() != 0 {
		t.Fatalf("dropped sample created a bucket")
	}
}

func TestSeriesIdentityIsLabelOrderIndependent(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, clk := newTestAgg(now, time.Minute, 0)

	ts := mustParse(t, "2026-06-13T12:00:00Z")
	agg.Add(Sample{Name: "m", Labels: map[string]string{"a": "1", "b": "2"}, Value: 1, Timestamp: ts})
	agg.Add(Sample{Name: "m", Labels: map[string]string{"b": "2", "a": "1"}, Value: 3, Timestamp: ts})

	if got := agg.OpenBuckets(); got != 1 {
		t.Fatalf("label ordering produced %d series, want 1", got)
	}
	clk.advance(90 * time.Second)
	rollups := agg.Flush()
	if len(rollups) != 1 || rollups[0].Count != 2 {
		t.Fatalf("expected single rollup with count 2, got %+v", rollups)
	}
}

func TestDifferentLabelsAreDistinctSeries(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, _ := newTestAgg(now, time.Minute, 0)
	ts := mustParse(t, "2026-06-13T12:00:00Z")

	agg.Add(Sample{Name: "m", Labels: map[string]string{"host": "a"}, Value: 1, Timestamp: ts})
	agg.Add(Sample{Name: "m", Labels: map[string]string{"host": "b"}, Value: 1, Timestamp: ts})

	if got := agg.OpenBuckets(); got != 2 {
		t.Fatalf("distinct labels produced %d buckets, want 2", got)
	}
}

// TestReprocessingIsDeterministic checks that aggregating an identical batch of
// samples twice yields byte-for-byte identical rollups. Because the sink is keyed
// on (series, bucket) and overwrites, identical recomputation means a replay
// cannot change stored totals: this is the foundation of end-to-end idempotency.
func TestReprocessingIsDeterministic(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	ts := mustParse(t, "2026-06-13T12:00:00Z")
	values := []float64{2, 8, 4, 6, 1, 9, 3, 7, 5, 10}

	build := func() Rollup {
		agg, clk := newTestAgg(now, time.Minute, 0)
		for _, v := range values {
			agg.Add(Sample{Name: "m", Value: v, Timestamp: ts})
		}
		clk.advance(90 * time.Second)
		r := agg.Flush()
		if len(r) != 1 {
			t.Fatalf("want 1 rollup, got %d", len(r))
		}
		return r[0]
	}

	a, b := build(), build()
	if a.Count != b.Count || a.Sum != b.Sum || a.Min != b.Min || a.Max != b.Max ||
		a.P95 != b.P95 || a.P99 != b.P99 {
		t.Fatalf("reprocessing not deterministic:\n a=%+v\n b=%+v", a, b)
	}
}

func TestFlushAllReleasesOpenBuckets(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, _ := newTestAgg(now, time.Minute, 0)
	agg.Add(Sample{Name: "m", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:10Z")})

	if got := agg.Flush(); len(got) != 0 {
		t.Fatalf("bucket should be open, flush returned %d", len(got))
	}
	all := agg.FlushAll()
	if len(all) != 1 {
		t.Fatalf("FlushAll returned %d, want 1", len(all))
	}
	if agg.OpenBuckets() != 0 {
		t.Fatalf("FlushAll left %d buckets", agg.OpenBuckets())
	}
}

func TestFlushOutputIsSorted(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:01:00Z")
	agg, clk := newTestAgg(now, time.Minute, 0)

	// Add several series and buckets in arbitrary order.
	agg.Add(Sample{Name: "z", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:01:00Z")})
	agg.Add(Sample{Name: "a", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:00:00Z")})
	agg.Add(Sample{Name: "a", Value: 1, Timestamp: mustParse(t, "2026-06-13T12:01:00Z")})

	clk.advance(2 * time.Minute)
	got := agg.Flush()
	if len(got) != 3 {
		t.Fatalf("want 3 rollups, got %d", len(got))
	}
	for i := 1; i < len(got); i++ {
		prev, cur := got[i-1], got[i]
		if prev.SeriesKey > cur.SeriesKey ||
			(prev.SeriesKey == cur.SeriesKey && cur.BucketStart.Before(prev.BucketStart)) {
			t.Fatalf("rollups not sorted at %d: %+v then %+v", i, prev, cur)
		}
	}
}

func TestSingleSampleQuantileEqualsValue(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, clk := newTestAgg(now, time.Minute, 0)
	agg.Add(Sample{Name: "m", Value: 42, Timestamp: mustParse(t, "2026-06-13T12:00:00Z")})

	clk.advance(90 * time.Second)
	r := agg.Flush()
	if len(r) != 1 {
		t.Fatalf("want 1 rollup")
	}
	if r[0].P95 != 42 || r[0].P99 != 42 {
		t.Fatalf("single-value quantiles = p95 %v p99 %v, want 42", r[0].P95, r[0].P99)
	}
}

func TestEmptyFlush(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:10:00Z")
	agg, _ := newTestAgg(now, time.Minute, 0)
	if got := agg.Flush(); got != nil {
		t.Fatalf("empty flush returned %v", got)
	}
}

func TestMinMaxWithNegativeValues(t *testing.T) {
	now := mustParse(t, "2026-06-13T12:00:30Z")
	agg, clk := newTestAgg(now, time.Minute, 0)
	ts := mustParse(t, "2026-06-13T12:00:00Z")
	for _, v := range []float64{-3, -10, -1, -7} {
		agg.Add(Sample{Name: "m", Value: v, Timestamp: ts})
	}
	clk.advance(90 * time.Second)
	r := agg.Flush()
	if r[0].Min != -10 || r[0].Max != -1 {
		t.Fatalf("min/max wrong with negatives: %v / %v", r[0].Min, r[0].Max)
	}
	if math.Abs(r[0].Sum-(-21)) > 1e-9 {
		t.Fatalf("sum wrong with negatives: %v", r[0].Sum)
	}
}
