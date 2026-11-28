// Package config loads runtime configuration from environment variables
// (twelve-factor style). Every setting has a sane default for local development.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config is the complete runtime configuration for the API and worker binaries.
type Config struct {
	HTTPAddr          string        // API listen address
	MetricsAddr       string        // worker metrics/health listen address
	DatabaseURL       string        // PostgreSQL connection string
	RedisAddr         string        // Redis host:port
	RabbitMQURL       string        // AMQP URL
	LogLevel          string        // debug | info | warn | error
	WorkerConcurrency int           // jobs processed in parallel per worker
	JobTimeout        time.Duration // max duration of a single job execution
	CacheTTL          time.Duration // TTL of cached job reads
}

// Load reads configuration from the environment.
func Load() (Config, error) {
	c := Config{
		HTTPAddr:    getenv("HTTP_ADDR", ":8080"),
		MetricsAddr: getenv("WORKER_METRICS_ADDR", ":9091"),
		DatabaseURL: getenv("DATABASE_URL", "postgres://goflow:goflow@localhost:5432/goflow?sslmode=disable"),
		RedisAddr:   getenv("REDIS_ADDR", "localhost:6379"),
		RabbitMQURL: getenv("RABBITMQ_URL", "amqp://goflow:goflow@localhost:5672/"),
		LogLevel:    getenv("LOG_LEVEL", "info"),
	}

	var err error
	if c.WorkerConcurrency, err = getenvInt("WORKER_CONCURRENCY", 4); err != nil {
		return Config{}, err
	}
	if c.JobTimeout, err = getenvDuration("JOB_TIMEOUT", 30*time.Second); err != nil {
		return Config{}, err
	}
	if c.CacheTTL, err = getenvDuration("CACHE_TTL", 10*time.Second); err != nil {
		return Config{}, err
	}

	if c.WorkerConcurrency < 1 {
		return Config{}, fmt.Errorf("WORKER_CONCURRENCY must be >= 1, got %d", c.WorkerConcurrency)
	}
	if c.JobTimeout <= 0 {
		return Config{}, fmt.Errorf("JOB_TIMEOUT must be > 0, got %s", c.JobTimeout)
	}
	return c, nil
}

func getenv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) (int, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid integer %q", key, v)
	}
	return n, nil
}

func getenvDuration(key string, def time.Duration) (time.Duration, error) {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid duration %q", key, v)
	}
	return d, nil
}
