package aggregator

import (
	"math"
	"math/rand"
	"sort"
	"testing"
)

// exactQuantile computes the nearest-rank quantile of a copy of xs.
func exactQuantile(xs []float64, p float64) float64 {
	s := make([]float64, len(xs))
	copy(s, xs)
	sort.Float64s(s)
	idx := int(p * float64(len(s)-1))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}

func TestPSquareSmallSamplesExact(t *testing.T) {
	// For fewer than five observations the estimator returns an exact order
	// statistic, so it must match the nearest-rank computation.
	for _, vals := range [][]float64{
		{5},
		{5, 1},
		{5, 1, 9},
		{5, 1, 9, 3},
	} {
		ps := newPSquare(0.95)
		for _, v := range vals {
			ps.observe(v)
		}
		want := exactQuantile(vals, 0.95)
		if got := ps.value(); got != want {
			t.Errorf("p95 of %v = %v, want %v", vals, got, want)
		}
	}
}

func TestPSquareApproximatesLargeUniform(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const n = 100000
	xs := make([]float64, n)
	ps95 := newPSquare(0.95)
	ps99 := newPSquare(0.99)
	for i := range xs {
		v := rng.Float64() * 1000
		xs[i] = v
		ps95.observe(v)
		ps99.observe(v)
	}

	want95 := exactQuantile(xs, 0.95)
	want99 := exactQuantile(xs, 0.99)

	// P-Square is an approximation; require it to be within 2% of the true
	// quantile for this large, well-behaved sample.
	if rel := math.Abs(ps95.value()-want95) / want95; rel > 0.02 {
		t.Errorf("p95 estimate %v vs true %v (rel %.4f)", ps95.value(), want95, rel)
	}
	if rel := math.Abs(ps99.value()-want99) / want99; rel > 0.02 {
		t.Errorf("p99 estimate %v vs true %v (rel %.4f)", ps99.value(), want99, rel)
	}
}

func TestPSquareDeterministic(t *testing.T) {
	vals := []float64{3, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5, 8, 9, 7, 9, 3}
	run := func() float64 {
		ps := newPSquare(0.95)
		for _, v := range vals {
			ps.observe(v)
		}
		return ps.value()
	}
	if a, b := run(), run(); a != b {
		t.Fatalf("p-square not deterministic: %v vs %v", a, b)
	}
}

func TestPSquareEmpty(t *testing.T) {
	ps := newPSquare(0.95)
	if got := ps.value(); got != 0 {
		t.Fatalf("empty estimator value = %v, want 0", got)
	}
}

func TestPSquareMonotonicData(t *testing.T) {
	// Strictly increasing input; p95 should sit near the top of the range.
	ps := newPSquare(0.95)
	for i := 1; i <= 1000; i++ {
		ps.observe(float64(i))
	}
	got := ps.value()
	if got < 930 || got > 970 {
		t.Fatalf("p95 of 1..1000 = %v, expected near 950", got)
	}
}
