// Package service contains GoFlow's business logic. It depends only on small
// interfaces (Repository, Publisher, Cache), which keeps it fully unit-testable.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/antonio-jesuz/goflow/internal/domain"
	"github.com/antonio-jesuz/goflow/internal/jobs"
	"github.com/antonio-jesuz/goflow/internal/metrics"
)

var (
	// ErrUnknownType is returned when no handler exists for the requested job type.
	ErrUnknownType = errors.New("unknown job type")
	// ErrInvalidInput is returned for requests that fail validation.
	ErrInvalidInput = errors.New("invalid input")
	// ErrIdempotencyInFlight is returned when a request with the same
	// Idempotency-Key is still being processed.
	ErrIdempotencyInFlight = errors.New("a request with this Idempotency-Key is still being processed")
)

const (
	defaultMaxAttempts = 3
	maxAttemptsLimit   = 10
	idempotencyTTL     = 24 * time.Hour
	defaultListLimit   = 20
	maxListLimit       = 100
)

// Repository persists jobs.
type Repository interface {
	Create(ctx context.Context, job *domain.Job) error
	Get(ctx context.Context, id uuid.UUID) (*domain.Job, error)
	List(ctx context.Context, f domain.ListFilter) ([]domain.Job, error)
	// MarkRunning atomically claims a job for execution and increments its attempts.
	// It returns domain.ErrNotFound, domain.ErrNotClaimable or domain.ErrBusy when
	// the job cannot be claimed.
	MarkRunning(ctx context.Context, id uuid.UUID) (*domain.Job, error)
	MarkSucceeded(ctx context.Context, id uuid.UUID, result json.RawMessage) error
	// MarkFailed records a failed attempt. When final is true the job becomes
	// terminally failed; otherwise it returns to pending so it can be retried.
	MarkFailed(ctx context.Context, id uuid.UUID, reason string, final bool) error
}

// Publisher enqueues job ids on the message broker.
type Publisher interface {
	Publish(ctx context.Context, id uuid.UUID) error      // main queue
	PublishRetry(ctx context.Context, id uuid.UUID) error // delayed retry queue
	PublishDead(ctx context.Context, id uuid.UUID) error  // dead-letter queue
}

// Cache is a minimal key/value cache. Get must return domain.ErrCacheMiss on a miss.
type Cache interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	SetNX(ctx context.Context, key string, val []byte, ttl time.Duration) (bool, error)
}

// Options tunes the service.
type Options struct {
	CacheTTL   time.Duration // TTL for cached job reads
	JobTimeout time.Duration // max duration of one handler execution
}

// Service implements job creation, lookup and processing.
type Service struct {
	repo  Repository
	pub   Publisher
	cache Cache
	reg   *jobs.Registry
	log   *slog.Logger
	opt   Options
}

// New builds a Service.
func New(repo Repository, pub Publisher, cache Cache, reg *jobs.Registry, log *slog.Logger, opt Options) *Service {
	return &Service{repo: repo, pub: pub, cache: cache, reg: reg, log: log, opt: opt}
}

// CreateInput describes a new job.
type CreateInput struct {
	Type           string
	Payload        json.RawMessage
	MaxAttempts    int    // 0 means default (3)
	IdempotencyKey string // optional; replays return the original job
}

func jobKey(id uuid.UUID) string { return "job:" + id.String() }
func idemKey(k string) string    { return "idem:" + k }

// Create validates the input, persists a pending job and publishes it.
// The boolean result is false when an idempotent replay returned an existing job.
func (s *Service) Create(ctx context.Context, in CreateInput) (*domain.Job, bool, error) {
	if !s.reg.Has(in.Type) {
		return nil, false, fmt.Errorf("%w: %q (available: %v)", ErrUnknownType, in.Type, s.reg.Types())
	}
	if in.MaxAttempts == 0 {
		in.MaxAttempts = defaultMaxAttempts
	}
	if in.MaxAttempts < 1 || in.MaxAttempts > maxAttemptsLimit {
		return nil, false, fmt.Errorf("%w: max_attempts must be between 1 and %d", ErrInvalidInput, maxAttemptsLimit)
	}
	if len(in.Payload) == 0 {
		in.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(in.Payload) {
		return nil, false, fmt.Errorf("%w: payload must be valid JSON", ErrInvalidInput)
	}

	id := uuid.New()
	if in.IdempotencyKey != "" {
		acquired, err := s.cache.SetNX(ctx, idemKey(in.IdempotencyKey), []byte(id.String()), idempotencyTTL)
		switch {
		case err != nil:
			// Redis is an optimisation, not a hard dependency: degrade gracefully.
			s.log.Warn("idempotency store unavailable, continuing without it", "error", err)
		case !acquired:
			existing, err := s.replay(ctx, in.IdempotencyKey)
			if err != nil {
				return nil, false, err
			}
			return existing, false, nil
		}
	}

	now := time.Now().UTC()
	job := &domain.Job{
		ID: id, Type: in.Type, Payload: in.Payload, Status: domain.StatusPending,
		MaxAttempts: in.MaxAttempts, CreatedAt: now, UpdatedAt: now,
	}
	if err := s.repo.Create(ctx, job); err != nil {
		s.releaseIdempotency(ctx, in.IdempotencyKey)
		return nil, false, fmt.Errorf("persist job: %w", err)
	}
	if err := s.pub.Publish(ctx, id); err != nil {
		// Known trade-off (see docs/ARCHITECTURE.md): without a transactional
		// outbox the DB write and the publish are not atomic. We fail the job
		// explicitly so it never stays pending forever.
		if mErr := s.repo.MarkFailed(ctx, id, "enqueue failed: "+err.Error(), true); mErr != nil {
			s.log.Error("could not mark job as failed after enqueue error", "job_id", id, "error", mErr)
		}
		s.releaseIdempotency(ctx, in.IdempotencyKey)
		return nil, false, fmt.Errorf("enqueue job: %w", err)
	}

	metrics.JobsCreated.WithLabelValues(job.Type).Inc()
	s.log.Info("job created", "job_id", id, "type", job.Type)
	return job, true, nil
}

// Get returns a job, reading through the cache.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	raw, err := s.cache.Get(ctx, jobKey(id))
	switch {
	case err == nil:
		var cached domain.Job
		if json.Unmarshal(raw, &cached) == nil {
			return &cached, nil
		}
	case !errors.Is(err, domain.ErrCacheMiss):
		s.log.Warn("cache read failed", "error", err)
	}

	job, err := s.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if b, mErr := json.Marshal(job); mErr == nil {
		if cErr := s.cache.Set(ctx, jobKey(id), b, s.opt.CacheTTL); cErr != nil {
			s.log.Warn("cache write failed", "error", cErr)
		}
	}
	return job, nil
}

// List returns jobs matching the filter, newest first.
func (s *Service) List(ctx context.Context, f domain.ListFilter) ([]domain.Job, error) {
	if f.Limit <= 0 {
		f.Limit = defaultListLimit
	}
	if f.Limit > maxListLimit {
		f.Limit = maxListLimit
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	return s.repo.List(ctx, f)
}

func (s *Service) replay(ctx context.Context, key string) (*domain.Job, error) {
	raw, err := s.cache.Get(ctx, idemKey(key))
	if err != nil {
		return nil, ErrIdempotencyInFlight
	}
	id, err := uuid.Parse(string(raw))
	if err != nil {
		return nil, ErrIdempotencyInFlight
	}
	job, err := s.Get(ctx, id)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, ErrIdempotencyInFlight // original request has not persisted yet
	}
	return job, err
}

func (s *Service) releaseIdempotency(ctx context.Context, key string) {
	if key == "" {
		return
	}
	if err := s.cache.Delete(ctx, idemKey(key)); err != nil {
		s.log.Warn("could not release idempotency key", "error", err)
	}
}
