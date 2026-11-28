// Package postgres implements service.Repository on top of PostgreSQL (pgx).
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/antonio-jesuz/goflow/internal/domain"
)

const columns = `id, type, payload, status, attempts, max_attempts, result, error, created_at, updated_at, started_at, finished_at`

// JobRepository stores jobs in the "jobs" table.
type JobRepository struct {
	pool       *pgxpool.Pool
	staleAfter time.Duration
}

// NewJobRepository returns a repository. A job stuck in "running" for longer
// than staleAfter (e.g. its worker crashed) may be claimed again.
func NewJobRepository(pool *pgxpool.Pool, staleAfter time.Duration) *JobRepository {
	return &JobRepository{pool: pool, staleAfter: staleAfter}
}

func scanJob(row pgx.Row) (*domain.Job, error) {
	var (
		j               domain.Job
		status          string
		payload, result []byte
	)
	if err := row.Scan(&j.ID, &j.Type, &payload, &status, &j.Attempts, &j.MaxAttempts,
		&result, &j.Error, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt); err != nil {
		return nil, err
	}
	j.Status = domain.Status(status)
	j.Payload = payload
	j.Result = result
	return &j, nil
}

// Create inserts a new job.
func (r *JobRepository) Create(ctx context.Context, j *domain.Job) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO jobs (id, type, payload, status, attempts, max_attempts, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		j.ID, j.Type, []byte(j.Payload), string(j.Status), j.Attempts, j.MaxAttempts, j.CreatedAt, j.UpdatedAt)
	return err
}

// Get returns a job by id.
func (r *JobRepository) Get(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	j, err := scanJob(r.pool.QueryRow(ctx, `SELECT `+columns+` FROM jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return j, err
}

// List returns jobs ordered by creation time, newest first.
func (r *JobRepository) List(ctx context.Context, f domain.ListFilter) ([]domain.Job, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT `+columns+` FROM jobs
		 WHERE ($1 = '' OR status = $1)
		 ORDER BY created_at DESC
		 LIMIT $2 OFFSET $3`,
		string(f.Status), f.Limit, f.Offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]domain.Job, 0, f.Limit)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// MarkRunning claims a job with a single atomic UPDATE, so two workers can never
// run the same attempt concurrently. A "running" job is only re-claimable once it
// is stale (its worker most likely died).
func (r *JobRepository) MarkRunning(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	j, err := scanJob(r.pool.QueryRow(ctx,
		`UPDATE jobs
		    SET status = 'running', attempts = attempts + 1, error = '',
		        started_at = now(), updated_at = now()
		  WHERE id = $1
		    AND (status = 'pending'
		         OR (status = 'running' AND started_at < now() - make_interval(secs => $2)))
		  RETURNING `+columns,
		id, r.staleAfter.Seconds()))
	if err == nil {
		return j, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	// Nothing was updated: find out why.
	current, gErr := r.Get(ctx, id)
	if gErr != nil {
		return nil, gErr // includes domain.ErrNotFound
	}
	if current.Status == domain.StatusRunning {
		return nil, domain.ErrBusy
	}
	return nil, domain.ErrNotClaimable
}

// MarkSucceeded stores the result and finishes the job.
func (r *JobRepository) MarkSucceeded(ctx context.Context, id uuid.UUID, result json.RawMessage) error {
	var res any
	if len(result) > 0 {
		res = []byte(result)
	}
	return r.exec(ctx, id,
		`UPDATE jobs SET status = 'succeeded', result = $2, error = '',
		        finished_at = now(), updated_at = now()
		  WHERE id = $1`, res)
}

// MarkFailed records a failed attempt (see service.Repository).
func (r *JobRepository) MarkFailed(ctx context.Context, id uuid.UUID, reason string, final bool) error {
	status := domain.StatusPending
	if final {
		status = domain.StatusFailed
	}
	return r.exec(ctx, id,
		`UPDATE jobs SET status = $2, error = $3,
		        finished_at = CASE WHEN $2 = 'failed' THEN now() ELSE NULL END,
		        updated_at = now()
		  WHERE id = $1`, string(status), reason)
}

func (r *JobRepository) exec(ctx context.Context, id uuid.UUID, sql string, args ...any) error {
	tag, err := r.pool.Exec(ctx, sql, append([]any{id}, args...)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update job %s: %w", id, domain.ErrNotFound)
	}
	return nil
}

// Ping checks database connectivity.
func (r *JobRepository) Ping(ctx context.Context) error { return r.pool.Ping(ctx) }
