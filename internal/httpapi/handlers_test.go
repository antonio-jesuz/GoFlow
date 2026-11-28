package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/antonio-jesuz/goflow/internal/domain"
	"github.com/antonio-jesuz/goflow/internal/httpapi"
	"github.com/antonio-jesuz/goflow/internal/service"
)

type fakeJobs struct {
	create func(context.Context, service.CreateInput) (*domain.Job, bool, error)
	get    func(context.Context, uuid.UUID) (*domain.Job, error)
	list   func(context.Context, domain.ListFilter) ([]domain.Job, error)
}

func (f *fakeJobs) Create(ctx context.Context, in service.CreateInput) (*domain.Job, bool, error) {
	return f.create(ctx, in)
}
func (f *fakeJobs) Get(ctx context.Context, id uuid.UUID) (*domain.Job, error) { return f.get(ctx, id) }
func (f *fakeJobs) List(ctx context.Context, fl domain.ListFilter) ([]domain.Job, error) {
	return f.list(ctx, fl)
}

func newRouter(f *fakeJobs, ready func(context.Context) error) http.Handler {
	return httpapi.NewRouter(httpapi.Deps{
		Jobs: f, Ready: ready, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func do(h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCreateJob_Accepted(t *testing.T) {
	id := uuid.New()
	var got service.CreateInput
	h := newRouter(&fakeJobs{create: func(_ context.Context, in service.CreateInput) (*domain.Job, bool, error) {
		got = in
		return &domain.Job{ID: id, Type: in.Type, Status: domain.StatusPending}, true, nil
	}}, nil)

	rec := do(h, http.MethodPost, "/api/v1/jobs",
		`{"type":"echo","payload":{"x":1},"max_attempts":5}`,
		map[string]string{"Idempotency-Key": "abc"})

	require.Equal(t, http.StatusAccepted, rec.Code)
	assert.Equal(t, "/api/v1/jobs/"+id.String(), rec.Header().Get("Location"))
	assert.Equal(t, "echo", got.Type)
	assert.Equal(t, 5, got.MaxAttempts)
	assert.Equal(t, "abc", got.IdempotencyKey)

	var job domain.Job
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &job))
	assert.Equal(t, id, job.ID)
}

func TestCreateJob_IdempotentReplayReturns200(t *testing.T) {
	h := newRouter(&fakeJobs{create: func(context.Context, service.CreateInput) (*domain.Job, bool, error) {
		return &domain.Job{ID: uuid.New()}, false, nil
	}}, nil)

	rec := do(h, http.MethodPost, "/api/v1/jobs", `{"type":"echo"}`, nil)

	assert.Equal(t, http.StatusOK, rec.Code)
}

func TestCreateJob_Errors(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		err     error
		want    int
		wantMsg string
	}{
		{"malformed json", `{`, nil, http.StatusBadRequest, "invalid JSON"},
		{"unknown field", `{"type":"echo","nope":1}`, nil, http.StatusBadRequest, "invalid JSON"},
		{"unknown job type", `{"type":"x"}`, fmt.Errorf("%w: x", service.ErrUnknownType), http.StatusUnprocessableEntity, "unknown job type"},
		{"invalid input", `{"type":"echo"}`, service.ErrInvalidInput, http.StatusUnprocessableEntity, "invalid input"},
		{"idempotency in flight", `{"type":"echo"}`, service.ErrIdempotencyInFlight, http.StatusConflict, "Idempotency-Key"},
		{"internal error hides details", `{"type":"echo"}`, errors.New("db password leaked"), http.StatusInternalServerError, "internal error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newRouter(&fakeJobs{create: func(context.Context, service.CreateInput) (*domain.Job, bool, error) {
				return nil, false, tc.err
			}}, nil)

			rec := do(h, http.MethodPost, "/api/v1/jobs", tc.body, nil)

			assert.Equal(t, tc.want, rec.Code)
			assert.Contains(t, rec.Body.String(), tc.wantMsg)
			assert.NotContains(t, rec.Body.String(), "password")
		})
	}
}

func TestGetJob(t *testing.T) {
	id := uuid.New()
	h := newRouter(&fakeJobs{get: func(_ context.Context, got uuid.UUID) (*domain.Job, error) {
		if got != id {
			return nil, domain.ErrNotFound
		}
		return &domain.Job{ID: id, Status: domain.StatusSucceeded}, nil
	}}, nil)

	assert.Equal(t, http.StatusOK, do(h, http.MethodGet, "/api/v1/jobs/"+id.String(), "", nil).Code)
	assert.Equal(t, http.StatusNotFound, do(h, http.MethodGet, "/api/v1/jobs/"+uuid.NewString(), "", nil).Code)
	assert.Equal(t, http.StatusBadRequest, do(h, http.MethodGet, "/api/v1/jobs/not-a-uuid", "", nil).Code)
}

func TestListJobs(t *testing.T) {
	var got domain.ListFilter
	h := newRouter(&fakeJobs{list: func(_ context.Context, f domain.ListFilter) ([]domain.Job, error) {
		got = f
		return []domain.Job{{ID: uuid.New()}}, nil
	}}, nil)

	rec := do(h, http.MethodGet, "/api/v1/jobs?status=failed&limit=10&offset=20", "", nil)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, domain.ListFilter{Status: domain.StatusFailed, Limit: 10, Offset: 20}, got)

	assert.Equal(t, http.StatusBadRequest, do(h, http.MethodGet, "/api/v1/jobs?status=bogus", "", nil).Code)
	assert.Equal(t, http.StatusBadRequest, do(h, http.MethodGet, "/api/v1/jobs?limit=abc", "", nil).Code)
}

func TestHealthAndReadiness(t *testing.T) {
	healthy := newRouter(&fakeJobs{}, func(context.Context) error { return nil })
	assert.Equal(t, http.StatusOK, do(healthy, http.MethodGet, "/healthz", "", nil).Code)
	assert.Equal(t, http.StatusOK, do(healthy, http.MethodGet, "/readyz", "", nil).Code)

	broken := newRouter(&fakeJobs{}, func(context.Context) error { return errors.New("redis down") })
	assert.Equal(t, http.StatusOK, do(broken, http.MethodGet, "/healthz", "", nil).Code, "liveness ignores dependencies")
	assert.Equal(t, http.StatusServiceUnavailable, do(broken, http.MethodGet, "/readyz", "", nil).Code)
}

func TestMetricsEndpointExposesGoFlowMetrics(t *testing.T) {
	h := newRouter(&fakeJobs{}, nil)
	do(h, http.MethodGet, "/healthz", "", nil) // generate at least one observation

	rec := do(h, http.MethodGet, "/metrics", "", nil)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "goflow_http_requests_total")
}
