// Package domain holds GoFlow's core types. It has no dependencies on
// infrastructure (database, broker, HTTP) so it can be imported anywhere.
package domain

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of a Job.
type Status string

const (
	StatusPending   Status = "pending"   // stored, waiting for (or between) executions
	StatusRunning   Status = "running"   // claimed by a worker
	StatusSucceeded Status = "succeeded" // finished successfully (terminal)
	StatusFailed    Status = "failed"    // exhausted all attempts (terminal)
)

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusRunning, StatusSucceeded, StatusFailed:
		return true
	}
	return false
}

var (
	// ErrNotFound is returned when a job does not exist.
	ErrNotFound = errors.New("job not found")
	// ErrNotClaimable is returned when a job is already finished and must not run again.
	ErrNotClaimable = errors.New("job is not claimable")
	// ErrBusy is returned when a job is currently being run by another worker.
	ErrBusy = errors.New("job is being processed by another worker")
	// ErrCacheMiss is returned by cache implementations when a key does not exist.
	ErrCacheMiss = errors.New("cache miss")
)

// Job is a unit of asynchronous work.
type Job struct {
	ID          uuid.UUID       `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
}

// ListFilter narrows and paginates job listings.
type ListFilter struct {
	Status Status // empty means "any"
	Limit  int
	Offset int
}
