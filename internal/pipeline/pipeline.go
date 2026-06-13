// Package pipeline wires a Source into the Aggregator and flushes completed
// rollups to a Sink. It owns the single goroutine that mutates the Aggregator,
// keeping the core free of locking, and implements periodic and shutdown
// flushing.
package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/rbumg/metricstream/internal/aggregator"
	"github.com/rbumg/metricstream/internal/metrics"
	"github.com/rbumg/metricstream/internal/sink"
	"github.com/rbumg/metricstream/internal/source"
)

// Config controls the pipeline runtime behaviour.
type Config struct {
	// Window and Lateness configure the Aggregator.
	Window   time.Duration
	Lateness time.Duration
	// FlushInterval is how often closed buckets are flushed to the sink.
	FlushInterval time.Duration
}

func (c Config) withDefaults() Config {
	if c.Window <= 0 {
		c.Window = time.Minute
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = 10 * time.Second
	}
	return c
}

// Pipeline coordinates Source, Aggregator and Sink.
type Pipeline struct {
	cfg     Config
	src     source.Source
	snk     sink.Sink
	agg     *aggregator.Aggregator
	metrics *metrics.Metrics
	log     *slog.Logger
	clock   aggregator.Clock
}

// Option customises a Pipeline.
type Option func(*Pipeline)

// WithClock overrides the clock used by the Aggregator. Production uses the
// system clock; tests inject a controllable one.
func WithClock(c aggregator.Clock) Option {
	return func(p *Pipeline) { p.clock = c }
}

// New constructs a Pipeline.
func New(cfg Config, src source.Source, snk sink.Sink, m *metrics.Metrics, log *slog.Logger, opts ...Option) *Pipeline {
	cfg = cfg.withDefaults()
	p := &Pipeline{
		cfg:     cfg,
		src:     src,
		snk:     snk,
		metrics: m,
		log:     log,
		clock:   systemClock{},
	}
	for _, opt := range opts {
		opt(p)
	}
	p.agg = aggregator.New(aggregator.Config{
		Window:   cfg.Window,
		Lateness: cfg.Lateness,
	}, p.clock)
	return p
}

// Run drives the pipeline until ctx is cancelled or the source ends. On exit it
// performs a final flush of all in-flight buckets so partial windows are not
// lost. Run returns nil for a clean shutdown (context cancelled or source EOF)
// and a non-nil error for an unexpected source or sink failure.
func (p *Pipeline) Run(ctx context.Context) error {
	ticker := time.NewTicker(p.cfg.FlushInterval)
	defer ticker.Stop()

	// samples carries decoded samples from the receive goroutine to the single
	// goroutine that owns the Aggregator, preserving the lock-free core.
	type received struct {
		sample aggregator.Sample
		ack    source.Ack
	}
	samples := make(chan received)
	recvErr := make(chan error, 1)

	recvCtx, cancelRecv := context.WithCancel(ctx)
	defer cancelRecv()

	go func() {
		defer close(samples)
		for {
			s, ack, err := p.src.Receive(recvCtx)
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case samples <- received{sample: s, ack: ack}:
			case <-recvCtx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			p.finalFlush()
			return nil

		case <-ticker.C:
			p.flush(ctx)

		case err := <-recvErr:
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				p.finalFlush()
				return nil
			}
			p.log.Error("source receive failed", "error", err)
			p.finalFlush()
			return err

		case r, ok := <-samples:
			if !ok {
				continue
			}
			if p.agg.Add(r.sample) {
				p.metrics.SamplesProcessed.Inc()
			} else {
				p.metrics.SamplesDropped.Inc()
			}
			if r.ack != nil {
				if err := r.ack(); err != nil {
					p.log.Warn("ack failed", "error", err)
				}
			}
			p.metrics.OpenBuckets.Set(float64(p.agg.OpenBuckets()))
		}
	}
}

// flush writes all currently-closed buckets to the sink.
func (p *Pipeline) flush(ctx context.Context) {
	rollups := p.agg.Flush()
	p.writeRollups(ctx, rollups)
	p.metrics.OpenBuckets.Set(float64(p.agg.OpenBuckets()))
}

// finalFlush drains every in-flight bucket during shutdown. It uses a fresh,
// bounded context because the parent context is typically already cancelled.
func (p *Pipeline) finalFlush() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rollups := p.agg.FlushAll()
	p.writeRollups(ctx, rollups)
	p.metrics.OpenBuckets.Set(float64(p.agg.OpenBuckets()))
	p.log.Info("final flush complete", "rollups", len(rollups))
}

func (p *Pipeline) writeRollups(ctx context.Context, rollups []aggregator.Rollup) {
	if len(rollups) == 0 {
		return
	}
	start := time.Now()
	if err := p.snk.WriteRollups(ctx, rollups); err != nil {
		p.metrics.SinkErrors.Inc()
		p.log.Error("sink write failed", "error", err, "rollups", len(rollups))
		return
	}
	p.metrics.FlushDuration.Observe(time.Since(start).Seconds())
	p.metrics.BucketsFlushed.Add(float64(len(rollups)))
	p.log.Debug("flushed rollups", "count", len(rollups))
}
