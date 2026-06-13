package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// NATSConfig configures the JetStream source.
type NATSConfig struct {
	// URL is the NATS server URL, e.g. "nats://localhost:4222".
	URL string
	// Stream is the JetStream stream name that retains sample messages.
	Stream string
	// Subject is the subject samples are published on, e.g. "metrics.samples".
	Subject string
	// Durable is the durable consumer name. Using a durable consumer lets the
	// service resume from its last acknowledged position after a restart, which
	// is what makes replay-after-crash safe to combine with idempotent sink
	// writes.
	Durable string
	// FetchTimeout bounds how long a single Receive waits for a message before
	// returning so the caller can re-check context. Defaults to 5s.
	FetchTimeout time.Duration
}

func (c NATSConfig) withDefaults() NATSConfig {
	if c.FetchTimeout <= 0 {
		c.FetchTimeout = 5 * time.Second
	}
	return c
}

// NATS is a Source backed by NATS JetStream using a durable pull consumer.
// Messages are acknowledged only after the sample has been aggregated, giving
// at-least-once delivery. Combined with the sink's idempotent UPSERT, redelivery
// after a crash does not double-count.
type NATS struct {
	conn     *nats.Conn
	consumer jetstream.Consumer
	cfg      NATSConfig
	log      *slog.Logger
}

// NewNATS connects to NATS, ensures the stream and a durable pull consumer
// exist, and returns a ready Source.
func NewNATS(ctx context.Context, cfg NATSConfig, log *slog.Logger) (*NATS, error) {
	cfg = cfg.withDefaults()
	if cfg.URL == "" || cfg.Stream == "" || cfg.Subject == "" || cfg.Durable == "" {
		return nil, errors.New("nats source: URL, Stream, Subject and Durable are required")
	}

	conn, err := nats.Connect(cfg.URL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("jetstream init: %w", err)
	}

	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      cfg.Stream,
		Subjects:  []string{cfg.Subject},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
	}); err != nil {
		conn.Close()
		return nil, fmt.Errorf("ensure stream: %w", err)
	}

	consumer, err := js.CreateOrUpdateConsumer(ctx, cfg.Stream, jetstream.ConsumerConfig{
		Durable:       cfg.Durable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: cfg.Subject,
		MaxAckPending: 1024,
	})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("ensure consumer: %w", err)
	}

	return &NATS{conn: conn, consumer: consumer, cfg: cfg, log: log}, nil
}

// Receive implements Source. It pulls a single message, decodes it, and returns
// an Ack bound to that message.
func (n *NATS) Receive(ctx context.Context) (aggregator.Sample, Ack, error) {
	for {
		if err := ctx.Err(); err != nil {
			return aggregator.Sample{}, nil, err
		}

		batch, err := n.consumer.Fetch(1, jetstream.FetchMaxWait(n.cfg.FetchTimeout))
		if err != nil {
			return aggregator.Sample{}, nil, fmt.Errorf("jetstream fetch: %w", err)
		}

		var msg jetstream.Msg
		for m := range batch.Messages() {
			msg = m
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) {
			return aggregator.Sample{}, nil, fmt.Errorf("jetstream batch: %w", err)
		}
		if msg == nil {
			// Fetch timed out with no message; loop to re-check context.
			continue
		}

		sample, err := DecodeSample(msg.Data())
		if err != nil {
			// A malformed message can never succeed on redelivery, so terminate
			// it rather than poisoning the consumer.
			if termErr := msg.Term(); termErr != nil {
				n.log.Warn("terminate malformed message", "error", termErr)
			}
			n.log.Warn("dropping malformed sample", "error", err)
			continue
		}

		ack := Ack(func() error { return msg.Ack() })
		return sample, ack, nil
	}
}

// Close drains and closes the underlying connection.
func (n *NATS) Close() error {
	n.conn.Close()
	return nil
}
