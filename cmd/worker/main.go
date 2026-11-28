// Command worker consumes jobs from RabbitMQ and executes them.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/antonio-jesuz/goflow/internal/cache/rediscache"
	"github.com/antonio-jesuz/goflow/internal/config"
	"github.com/antonio-jesuz/goflow/internal/jobs"
	"github.com/antonio-jesuz/goflow/internal/logging"
	"github.com/antonio-jesuz/goflow/internal/queue/rabbitmq"
	"github.com/antonio-jesuz/goflow/internal/repository/postgres"
	"github.com/antonio-jesuz/goflow/internal/service"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := logging.New(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}
	// Idempotent and guarded by an advisory lock, so it is safe if the API boots concurrently.
	if err := postgres.Migrate(ctx, pool); err != nil {
		return err
	}

	cache := rediscache.New(cfg.RedisAddr)
	defer cache.Close()

	mq, err := rabbitmq.Dial(cfg.RabbitMQURL, log)
	if err != nil {
		return err
	}
	defer mq.Close()

	repo := postgres.NewJobRepository(pool, cfg.JobTimeout+30*time.Second)
	svc := service.New(repo, mq, cache, jobs.NewRegistry(), log,
		service.Options{CacheTTL: cfg.CacheTTL, JobTimeout: cfg.JobTimeout})

	// Workers have no public API, only metrics and a liveness endpoint.
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	metricsSrv := &http.Server{Addr: cfg.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server failed", "error", err)
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(shutdownCtx)
	}()

	log.Info("worker started", "concurrency", cfg.WorkerConcurrency, "metrics_addr", cfg.MetricsAddr)
	if err := mq.Consume(ctx, cfg.WorkerConcurrency, svc.Process); err != nil {
		return err
	}
	log.Info("worker stopped")
	return nil
}
