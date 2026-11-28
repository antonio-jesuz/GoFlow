package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/antonio-jesuz/goflow/internal/domain"
	"github.com/antonio-jesuz/goflow/internal/metrics"
)

// Process executes one delivery of a job. It is called by the worker for every
// message received from the queue.
//
// Return value semantics (the worker maps them to broker acknowledgements):
//   - nil: the message is fully handled (success, scheduled retry, dead-lettered
//     or intentionally dropped) and must be acked.
//   - error: an infrastructure problem occurred; the message must be requeued.
func (s *Service) Process(ctx context.Context, id uuid.UUID) error {
	job, err := s.repo.MarkRunning(ctx, id)
	switch {
	case errors.Is(err, domain.ErrNotFound), errors.Is(err, domain.ErrNotClaimable):
		// Duplicate or stale delivery: nothing to do.
		s.log.Info("dropping message for non-claimable job", "job_id", id, "reason", err.Error())
		return nil
	case err != nil:
		// Includes domain.ErrBusy: another worker owns the job, retry the delivery later.
		return fmt.Errorf("claim job: %w", err)
	}
	s.invalidate(ctx, id)
	defer s.invalidate(ctx, id)

	log := s.log.With("job_id", id, "type", job.Type, "attempt", job.Attempts)

	metrics.JobsInFlight.Inc()
	start := time.Now()
	result, runErr := s.execute(ctx, job)
	metrics.JobsInFlight.Dec()
	metrics.JobDuration.WithLabelValues(job.Type).Observe(time.Since(start).Seconds())

	if runErr == nil {
		if err := s.repo.MarkSucceeded(ctx, id, result); err != nil {
			return fmt.Errorf("mark succeeded: %w", err)
		}
		metrics.JobsProcessed.WithLabelValues(job.Type, "succeeded").Inc()
		log.Info("job succeeded")
		return nil
	}

	final := job.Attempts >= job.MaxAttempts
	if err := s.repo.MarkFailed(ctx, id, runErr.Error(), final); err != nil {
		return fmt.Errorf("mark failed: %w", err)
	}
	if final {
		metrics.JobsProcessed.WithLabelValues(job.Type, "failed").Inc()
		log.Error("job failed permanently, sending to dead-letter queue", "error", runErr)
		if err := s.pub.PublishDead(ctx, id); err != nil {
			return fmt.Errorf("publish to dead-letter queue: %w", err)
		}
		return nil
	}

	metrics.JobsProcessed.WithLabelValues(job.Type, "retried").Inc()
	log.Warn("job failed, scheduling retry", "error", runErr)
	if err := s.pub.PublishRetry(ctx, id); err != nil {
		return fmt.Errorf("publish retry: %w", err)
	}
	return nil
}

// execute runs the job handler with a timeout and converts panics into errors.
func (s *Service) execute(ctx context.Context, job *domain.Job) (result json.RawMessage, err error) {
	h, ok := s.reg.Get(job.Type)
	if !ok {
		return nil, fmt.Errorf("no handler registered for job type %q", job.Type)
	}
	ctx, cancel := context.WithTimeout(ctx, s.opt.JobTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, job.Payload)
}

func (s *Service) invalidate(ctx context.Context, id uuid.UUID) {
	if err := s.cache.Delete(ctx, jobKey(id)); err != nil {
		s.log.Warn("cache invalidation failed", "job_id", id, "error", err)
	}
}
