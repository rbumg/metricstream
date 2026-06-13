package sink

import (
	"context"
	"testing"
	"time"

	"github.com/rbumg/metricstream/internal/aggregator"
)

func TestMemorySinkUpsertIsIdempotent(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()

	bucket := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	r := aggregator.Rollup{
		SeriesKey:   "m",
		Name:        "m",
		BucketStart: bucket,
		Count:       5,
		Sum:         25,
		Min:         1,
		Max:         9,
	}

	// Write the same rollup twice: the store must hold exactly one row whose
	// values equal the last write, not the sum of writes.
	if err := s.WriteRollups(ctx, []aggregator.Rollup{r}); err != nil {
		t.Fatal(err)
	}
	if err := s.WriteRollups(ctx, []aggregator.Rollup{r}); err != nil {
		t.Fatal(err)
	}

	if s.Len() != 1 {
		t.Fatalf("expected 1 row after duplicate write, got %d", s.Len())
	}
	got, ok := s.Get("m", bucket.UnixNano())
	if !ok {
		t.Fatal("rollup not found")
	}
	if got.Count != 5 || got.Sum != 25 {
		t.Fatalf("duplicate write accumulated: count=%d sum=%v", got.Count, got.Sum)
	}
}

func TestMemorySinkOverwritesWithLaterRollup(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	bucket := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)

	if err := s.WriteRollups(ctx, []aggregator.Rollup{{
		SeriesKey: "m", BucketStart: bucket, Count: 3, Sum: 6,
	}}); err != nil {
		t.Fatal(err)
	}
	// A re-aggregation that saw more samples overwrites the earlier partial.
	if err := s.WriteRollups(ctx, []aggregator.Rollup{{
		SeriesKey: "m", BucketStart: bucket, Count: 7, Sum: 28,
	}}); err != nil {
		t.Fatal(err)
	}

	got, _ := s.Get("m", bucket.UnixNano())
	if got.Count != 7 || got.Sum != 28 {
		t.Fatalf("overwrite failed: count=%d sum=%v", got.Count, got.Sum)
	}
	if s.Len() != 1 {
		t.Fatalf("expected 1 row, got %d", s.Len())
	}
}

func TestMemorySinkDistinctBuckets(t *testing.T) {
	ctx := context.Background()
	s := NewMemory()
	b1 := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	b2 := time.Date(2026, 6, 13, 12, 1, 0, 0, time.UTC)

	_ = s.WriteRollups(ctx, []aggregator.Rollup{
		{SeriesKey: "m", BucketStart: b1, Count: 1},
		{SeriesKey: "m", BucketStart: b2, Count: 2},
	})
	if s.Len() != 2 {
		t.Fatalf("expected 2 distinct buckets, got %d", s.Len())
	}
}
