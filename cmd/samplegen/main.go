// Command samplegen publishes synthetic metric samples to NATS JetStream so a
// local metricstream instance has something to aggregate. It is a small
// operational helper, not part of the service itself.
//
// Usage:
//
//	samplegen -url nats://localhost:4222 -subject metrics.samples -rate 200 -duration 30s
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/rbumg/metricstream/internal/aggregator"
	"github.com/rbumg/metricstream/internal/source"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	var (
		url      = flag.String("url", "nats://localhost:4222", "NATS server URL")
		subject  = flag.String("subject", "metrics.samples", "subject to publish on")
		rate     = flag.Int("rate", 200, "samples per second")
		duration = flag.Duration("duration", 30*time.Second, "how long to run")
		name     = flag.String("name", "http.request.duration", "metric name")
	)
	flag.Parse()

	if *rate <= 0 {
		return fmt.Errorf("rate must be positive")
	}

	conn, err := nats.Connect(*url)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()

	methods := []string{"GET", "POST", "PUT"}
	statuses := []string{"200", "200", "200", "500"} // weighted toward 200

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	interval := time.Second / time.Duration(*rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	sent := 0

	for {
		select {
		case <-ctx.Done():
			log.Printf("published %d samples", sent)
			return nil
		case <-ticker.C:
			s := aggregator.Sample{
				Name: *name,
				Labels: map[string]string{
					"method": methods[rng.Intn(len(methods))],
					"status": statuses[rng.Intn(len(statuses))],
				},
				// Log-normal-ish latency in milliseconds.
				Value:     rng.ExpFloat64() * 25,
				Timestamp: time.Now().UTC(),
			}
			payload, err := source.EncodeSample(s)
			if err != nil {
				return fmt.Errorf("encode: %w", err)
			}
			if err := conn.Publish(*subject, payload); err != nil {
				return fmt.Errorf("publish: %w", err)
			}
			sent++
		}
	}
}
