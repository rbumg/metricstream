package pipeline

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/rbumg/metricstream/internal/aggregator"
	"github.com/rbumg/metricstream/internal/metrics"
	"github.com/rbumg/metricstream/internal/sink"
	"github.com/rbumg/metricstream/internal/source"
	"log/slog"
)

// fakeClock is a thread-safe controllable clock for the pipeline test. The
// pipeline reads it from its own goroutine while the test advances it.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// waitFor polls cond until it returns true or the timeout elapses.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

// testutilCounter reads the current value of a prometheus counter.
func testutilCounter(c prometheus.Counter) float64 {
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		return -1
	}
	return m.GetCounter().GetValue()
}

// TestPipelineEndToEnd runs the full Source -> Aggregator -> Sink path using the
// in-memory source and sink, with no external services. It verifies that closed
// buckets are flushed and that the aggregated statistics are correct.
func TestPipelineEndToEnd(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 6, 13, 12, 0, 30, 0, time.UTC)}
	src := source.NewMemory(64)
	snk := sink.NewMemory()
	m := metrics.New(prometheus.NewRegistry())

	p := New(Config{
		Window:        time.Minute,
		Lateness:      0,
		FlushInterval: time.Hour, // disable periodic flush; rely on final flush
	}, src, snk, m, discardLogger(), WithClock(clk))

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	// Feed samples into the 12:00 bucket.
	bucketTS := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	for _, v := range []float64{1, 2, 3, 4} {
		if !src.Offer(ctx, aggregator.Sample{Name: "lat", Value: v, Timestamp: bucketTS}) {
			t.Fatal("offer failed")
		}
	}
	// Signal end of input; Run will drain, hit EOF, and final-flush.
	src.CloseInput()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("pipeline returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("pipeline did not finish")
	}
	cancel()

	rollups := snk.Rollups()
	if len(rollups) != 1 {
		t.Fatalf("expected 1 rollup, got %d", len(rollups))
	}
	r := rollups[0]
	if r.Count != 4 || r.Sum != 10 || r.Min != 1 || r.Max != 4 {
		t.Fatalf("wrong aggregate: %+v", r)
	}
}

// TestPipelineReplayIsIdempotent runs the same sample stream through two
// independent pipelines that share one sink, exactly as a crash-and-replay would
// (the durable source redelivers, the service recomputes the bucket, the sink
// upserts). The stored totals must be identical to a single run.
func TestPipelineReplayIsIdempotent(t *testing.T) {
	snk := sink.NewMemory()
	bucketTS := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	values := []float64{5, 1, 9, 3, 7}

	runOnce := func() {
		clk := &fakeClock{now: time.Date(2026, 6, 13, 12, 0, 30, 0, time.UTC)}
		src := source.NewMemory(64)
		m := metrics.New(prometheus.NewRegistry())
		p := New(Config{Window: time.Minute, FlushInterval: time.Hour},
			src, snk, m, discardLogger(), WithClock(clk))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- p.Run(ctx) }()

		for _, v := range values {
			src.Offer(ctx, aggregator.Sample{Name: "lat", Value: v, Timestamp: bucketTS})
		}
		src.CloseInput()
		if err := <-done; err != nil {
			t.Fatalf("run error: %v", err)
		}
	}

	runOnce()
	first, ok := snk.Get("lat", bucketTS.UnixNano())
	if !ok {
		t.Fatal("first run produced no rollup")
	}

	runOnce() // replay
	second, _ := snk.Get("lat", bucketTS.UnixNano())

	if snk.Len() != 1 {
		t.Fatalf("replay created extra rows: %d", snk.Len())
	}
	if first.Count != second.Count || first.Sum != second.Sum ||
		first.Min != second.Min || first.Max != second.Max ||
		first.P95 != second.P95 || first.P99 != second.P99 {
		t.Fatalf("replay changed rollup:\n first=%+v\n second=%+v", first, second)
	}
}

// TestPipelinePeriodicFlush verifies that advancing the clock and firing the
// flush ticker releases closed buckets without shutting the pipeline down.
func TestPipelinePeriodicFlush(t *testing.T) {
	clk := &fakeClock{now: time.Date(2026, 6, 13, 12, 0, 30, 0, time.UTC)}
	src := source.NewMemory(64)
	snk := sink.NewMemory()
	m := metrics.New(prometheus.NewRegistry())

	p := New(Config{Window: time.Minute, FlushInterval: 20 * time.Millisecond},
		src, snk, m, discardLogger(), WithClock(clk))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	bucketTS := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	src.Offer(ctx, aggregator.Sample{Name: "m", Value: 1, Timestamp: bucketTS})

	// Wait until the sample has actually been aggregated before advancing the
	// clock. Advancing first could push the sample past the watermark and cause
	// it to be dropped, which is a test-ordering hazard, not a pipeline bug.
	waitFor(t, 3*time.Second, func() bool {
		return testutilCounter(m.SamplesProcessed) == 1
	})

	// Advance the clock so the 12:00 bucket closes (watermark passes 12:00).
	clk.set(time.Date(2026, 6, 13, 12, 2, 0, 0, time.UTC))

	waitFor(t, 3*time.Second, func() bool { return snk.Len() == 1 })

	cancel()
	<-done
}
