// Package source defines the Source abstraction that feeds metric samples into
// the pipeline, plus concrete implementations (in-memory for tests, NATS
// JetStream for production).
package source

import (
	"context"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// Source yields a stream of metric samples. Implementations are responsible for
// decoding their wire format into aggregator.Sample values.
//
// Receive blocks until a sample is available, the context is cancelled, or the
// stream ends. On ctx cancellation it returns ctx.Err(). On a clean end of
// stream it returns io.EOF. The returned Ack must be called once the sample has
// been durably handled (aggregated); this lets durable sources advance their
// consumer position so a restart resumes from the right place.
type Source interface {
	Receive(ctx context.Context) (aggregator.Sample, Ack, error)
	Close() error
}

// Ack acknowledges that a sample has been processed. For at-least-once sources
// it advances the durable cursor. Calling Ack more than once must be safe.
type Ack func() error

// noopAck is a convenience Ack for sources without durable cursors.
func noopAck() error { return nil }
