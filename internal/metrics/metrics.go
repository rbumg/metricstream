// Package metrics defines the Prometheus self-observability metrics exported by
// metricstream.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics bundles the service's self-metrics. Construct with New and register
// against a prometheus.Registerer.
type Metrics struct {
	SamplesProcessed prometheus.Counter
	SamplesDropped   prometheus.Counter
	BucketsFlushed   prometheus.Counter
	SinkErrors       prometheus.Counter
	OpenBuckets      prometheus.Gauge
	FlushDuration    prometheus.Histogram
}

// New constructs and registers the metric set.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		SamplesProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "metricstream",
			Name:      "samples_processed_total",
			Help:      "Total metric samples successfully aggregated.",
		}),
		SamplesDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "metricstream",
			Name:      "samples_dropped_total",
			Help:      "Total samples dropped for being later than the lateness watermark.",
		}),
		BucketsFlushed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "metricstream",
			Name:      "buckets_flushed_total",
			Help:      "Total completed (series, bucket) rollups written to the sink.",
		}),
		SinkErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "metricstream",
			Name:      "sink_errors_total",
			Help:      "Total failed sink write attempts.",
		}),
		OpenBuckets: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "metricstream",
			Name:      "open_buckets",
			Help:      "Number of in-flight buckets currently held in memory.",
		}),
		FlushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "metricstream",
			Name:      "flush_duration_seconds",
			Help:      "Wall time spent writing a flush batch to the sink.",
			Buckets:   prometheus.DefBuckets,
		}),
	}

	reg.MustRegister(
		m.SamplesProcessed,
		m.SamplesDropped,
		m.BucketsFlushed,
		m.SinkErrors,
		m.OpenBuckets,
		m.FlushDuration,
	)
	return m
}
