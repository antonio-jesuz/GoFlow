package config_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/antonio-jesuz/goflow/internal/config"
)

func TestLoad_Defaults(t *testing.T) {
	cfg, err := config.Load()

	require.NoError(t, err)
	assert.Equal(t, ":8080", cfg.HTTPAddr)
	assert.Equal(t, 4, cfg.WorkerConcurrency)
	assert.Equal(t, 30*time.Second, cfg.JobTimeout)
	assert.Equal(t, 10*time.Second, cfg.CacheTTL)
}

func TestLoad_Overrides(t *testing.T) {
	t.Setenv("HTTP_ADDR", ":9000")
	t.Setenv("WORKER_CONCURRENCY", "16")
	t.Setenv("JOB_TIMEOUT", "2m")

	cfg, err := config.Load()

	require.NoError(t, err)
	assert.Equal(t, ":9000", cfg.HTTPAddr)
	assert.Equal(t, 16, cfg.WorkerConcurrency)
	assert.Equal(t, 2*time.Minute, cfg.JobTimeout)
}

func TestLoad_InvalidValues(t *testing.T) {
	tests := map[string]string{
		"WORKER_CONCURRENCY": "0",
		"JOB_TIMEOUT":        "banana",
		"CACHE_TTL":          "-",
	}
	for key, value := range tests {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			_, err := config.Load()
			assert.Error(t, err)
		})
	}
}
