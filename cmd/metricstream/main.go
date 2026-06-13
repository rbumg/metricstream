// Command metricstream consumes a stream of metric samples from NATS JetStream,
// aggregates them into fixed time-bucketed rollups, and writes those rollups
// idempotently to a TimescaleDB hypertable.
//
// Configuration is read from the environment; see internal/config. The process
// exposes Prometheus self-metrics and a health endpoint, and shuts down
// gracefully on SIGINT/SIGTERM, flushing all in-flight buckets before exit.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/rbumg/metricstream/internal/config"
	"github.com/rbumg/metricstream/internal/metrics"
	"github.com/rbumg/metricstream/internal/pipeline"
	"github.com/rbumg/metricstream/internal/sink"
	"github.com/rbumg/metricstream/internal/source"
)

func main() {
	if err := run(); err != nil {
		slog.Error("metricstream exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	log := newLogger(cfg.LogLevel)
	slog.SetDefault(log)
	log.Info("starting metricstream",
		"window", cfg.Window,
		"lateness", cfg.Lateness,
		"flush_interval", cfg.FlushInterval,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	m := metrics.New(reg)

	metricsSrv := startMetricsServer(cfg.MetricsAddr, reg, log)

	src, err := source.NewNATS(ctx, source.NATSConfig{
		URL:     cfg.NATSURL,
		Stream:  cfg.NATSStream,
		Subject: cfg.NATSSubject,
		Durable: cfg.NATSDurable,
	}, log)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	snk, err := sink.NewPostgres(ctx, sink.PostgresConfig{
		DSN:   cfg.PostgresDSN,
		Table: cfg.PostgresTable,
	})
	if err != nil {
		return err
	}
	defer func() { _ = snk.Close() }()

	p := pipeline.New(pipeline.Config{
		Window:        cfg.Window,
		Lateness:      cfg.Lateness,
		FlushInterval: cfg.FlushInterval,
	}, src, snk, m, log)

	log.Info("pipeline running")
	runErr := p.Run(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		log.Warn("metrics server shutdown", "error", err)
	}

	log.Info("metricstream stopped")
	return runErr
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}

func startMetricsServer(addr string, reg *prometheus.Registry, log *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("metrics server listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server failed", "error", err)
		}
	}()
	return srv
}
