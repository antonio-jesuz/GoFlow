// Package jobs contains the job handler registry and the built-in handlers.
//
// To add a new job type, write a Handler and register it in NewRegistry (or
// call Register from your own wiring code). Handlers must be idempotent:
// GoFlow guarantees at-least-once execution, so a job may run more than once.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

// Handler executes a job. It receives the job payload and returns an optional
// JSON result. A non-nil error marks the attempt as failed (and triggers a retry
// while attempts remain). The context is cancelled when the job times out.
type Handler func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

// Registry maps job type names to handlers.
type Registry struct {
	handlers map[string]Handler
}

// NewRegistry returns a registry preloaded with the built-in handlers:
// echo, sleep and fail.
func NewRegistry() *Registry {
	r := &Registry{handlers: make(map[string]Handler)}
	r.Register("echo", echo)
	r.Register("sleep", sleep)
	r.Register("fail", fail)
	return r
}

// Register adds (or replaces) the handler for a job type.
func (r *Registry) Register(name string, h Handler) { r.handlers[name] = h }

// Get returns the handler for a job type.
func (r *Registry) Get(name string) (Handler, bool) {
	h, ok := r.handlers[name]
	return h, ok
}

// Has reports whether a handler is registered for the job type.
func (r *Registry) Has(name string) bool {
	_, ok := r.handlers[name]
	return ok
}

// Types returns the registered job types in alphabetical order.
func (r *Registry) Types() []string {
	out := make([]string, 0, len(r.handlers))
	for k := range r.handlers {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// echo returns its payload unchanged.
func echo(_ context.Context, payload json.RawMessage) (json.RawMessage, error) {
	if len(payload) == 0 {
		return json.RawMessage(`{}`), nil
	}
	return payload, nil
}

// sleep waits for payload.seconds (0-30) and honours context cancellation.
func sleep(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p struct {
		Seconds float64 `json:"seconds"`
	}
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}
	if p.Seconds < 0 || p.Seconds > 30 {
		return nil, errors.New("seconds must be between 0 and 30")
	}
	t := time.NewTimer(time.Duration(p.Seconds * float64(time.Second)))
	defer t.Stop()
	select {
	case <-t.C:
		return json.Marshal(map[string]float64{"slept_seconds": p.Seconds})
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// fail always fails. It exists to demonstrate and test retries and the dead-letter queue.
func fail(_ context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal(payload, &p)
	if p.Message == "" {
		p.Message = "forced failure"
	}
	return nil, errors.New(p.Message)
}
