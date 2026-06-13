package aggregator

import (
	"sort"
	"strings"
	"time"
)

// Sample is a single observed metric value belonging to a named series.
//
// A series is identified by its Name plus the set of Labels. Two samples with
// the same Name and the same Labels (regardless of label ordering) belong to
// the same series and are aggregated together.
type Sample struct {
	// Name is the metric name, e.g. "http.request.duration".
	Name string
	// Labels are dimensional key/value pairs, e.g. {"method": "GET"}.
	Labels map[string]string
	// Value is the observed measurement.
	Value float64
	// Timestamp is the event time of the observation. Bucket assignment is
	// based on this time, not on processing time, so replayed or delayed
	// samples land in the bucket they belong to.
	Timestamp time.Time
}

// SeriesKey is a stable, comparable identity for a series. It is derived
// deterministically from a sample's Name and Labels and is safe to use as a
// map key and as part of a database unique constraint.
type SeriesKey string

// seriesKey builds a canonical, order-independent key for a metric name and
// its labels. Labels are sorted by key so that label map iteration order does
// not affect the resulting identity.
func seriesKey(name string, labels map[string]string) SeriesKey {
	if len(labels) == 0 {
		return SeriesKey(name)
	}

	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString(name)
	for _, k := range keys {
		b.WriteByte('\x1f') // unit separator, unlikely to appear in real data
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	return SeriesKey(b.String())
}
