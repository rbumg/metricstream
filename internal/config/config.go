// Package config loads runtime configuration from environment variables with
// sensible defaults, suitable for container deployment.
package config

import (
	"fmt"
	"os"
	"time"
)

// Config is the full service configuration.
type Config struct {
	// NATS source.
	NATSURL     string
	NATSStream  string
	NATSSubject string
	NATSDurable string

	// Postgres/TimescaleDB sink.
	PostgresDSN   string
	PostgresTable string

	// Windowing.
	Window        time.Duration
	Lateness      time.Duration
	FlushInterval time.Duration

	// Observability / serving.
	MetricsAddr string
	LogLevel    string
}

// Load reads configuration from the environment, applying defaults.
func Load() (Config, error) {
	c := Config{
		NATSURL:       env("METRICSTREAM_NATS_URL", "nats://localhost:4222"),
		NATSStream:    env("METRICSTREAM_NATS_STREAM", "METRICS"),
		NATSSubject:   env("METRICSTREAM_NATS_SUBJECT", "metrics.samples"),
		NATSDurable:   env("METRICSTREAM_NATS_DURABLE", "metricstream"),
		PostgresDSN:   env("METRICSTREAM_POSTGRES_DSN", ""),
		PostgresTable: env("METRICSTREAM_POSTGRES_TABLE", "metric_rollups"),
		MetricsAddr:   env("METRICSTREAM_METRICS_ADDR", ":9090"),
		LogLevel:      env("METRICSTREAM_LOG_LEVEL", "info"),
	}

	var err error
	if c.Window, err = envDuration("METRICSTREAM_WINDOW", time.Minute); err != nil {
		return Config{}, err
	}
	if c.Lateness, err = envDuration("METRICSTREAM_LATENESS", 30*time.Second); err != nil {
		return Config{}, err
	}
	if c.FlushInterval, err = envDuration("METRICSTREAM_FLUSH_INTERVAL", 10*time.Second); err != nil {
		return Config{}, err
	}

	if c.PostgresDSN == "" {
		return Config{}, fmt.Errorf("METRICSTREAM_POSTGRES_DSN is required")
	}
	return c, nil
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}
