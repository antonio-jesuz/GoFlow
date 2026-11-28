// Command api runs the GoFlow REST API.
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

	"github.com/antonio-jesuz/goflow/internal/cache/rediscache"
	"github.com/antonio-jesuz/goflow/internal/config"
	"github.com/antonio-jesuz/goflow/internal/httpapi"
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

	ready := func(ctx context.Context) error {
		for name, ping := range map[string]func(context.Context) error{
			"postgres": repo.Ping, "redis": cache.Ping, "rabbitmq": mq.Ping,
		} {
			if err := ping(ctx); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		return nil
	}

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpapi.NewRouter(httpapi.Deps{Jobs: svc, Ready: ready, Log: log}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("api listening", "addr", cfg.HTTPAddr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Info("shutting down api")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	return nil
}
