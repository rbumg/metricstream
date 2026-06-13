package source

import (
	"context"
	"io"
	"sync"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// Memory is an in-memory Source backed by a channel. It is used in tests and
// for local pipelines without a broker. Samples are delivered in the order they
// are offered.
type Memory struct {
	ch     chan aggregator.Sample
	closed chan struct{}
	once   sync.Once
}

// NewMemory creates an in-memory source with the given channel buffer size.
func NewMemory(buffer int) *Memory {
	return &Memory{
		ch:     make(chan aggregator.Sample, buffer),
		closed: make(chan struct{}),
	}
}

// Offer enqueues a sample for delivery. It returns false if the source has been
// closed.
func (m *Memory) Offer(ctx context.Context, s aggregator.Sample) bool {
	select {
	case <-m.closed:
		return false
	case <-ctx.Done():
		return false
	case m.ch <- s:
		return true
	}
}

// CloseInput signals that no more samples will be offered. Receive drains any
// buffered samples and then returns io.EOF. This is distinct from Close, which
// tears the source down immediately.
func (m *Memory) CloseInput() {
	m.once.Do(func() { close(m.ch) })
}

// Receive implements Source.
func (m *Memory) Receive(ctx context.Context) (aggregator.Sample, Ack, error) {
	select {
	case <-ctx.Done():
		return aggregator.Sample{}, nil, ctx.Err()
	case s, ok := <-m.ch:
		if !ok {
			return aggregator.Sample{}, nil, io.EOF
		}
		return s, noopAck, nil
	}
}

// Close implements Source. It is safe to call multiple times.
func (m *Memory) Close() error {
	select {
	case <-m.closed:
	default:
		close(m.closed)
	}
	return nil
}
