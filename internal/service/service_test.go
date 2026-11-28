package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/antonio-jesuz/goflow/internal/domain"
	"github.com/antonio-jesuz/goflow/internal/jobs"
	"github.com/antonio-jesuz/goflow/internal/service"
)

// ---- mocks (testify/mock) ----

type mockRepo struct{ mock.Mock }

func (m *mockRepo) Create(ctx context.Context, j *domain.Job) error { return m.Called(ctx, j).Error(0) }
func (m *mockRepo) Get(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	a := m.Called(ctx, id)
	j, _ := a.Get(0).(*domain.Job)
	return j, a.Error(1)
}
func (m *mockRepo) List(ctx context.Context, f domain.ListFilter) ([]domain.Job, error) {
	a := m.Called(ctx, f)
	l, _ := a.Get(0).([]domain.Job)
	return l, a.Error(1)
}
func (m *mockRepo) MarkRunning(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	a := m.Called(ctx, id)
	j, _ := a.Get(0).(*domain.Job)
	return j, a.Error(1)
}
func (m *mockRepo) MarkSucceeded(ctx context.Context, id uuid.UUID, r json.RawMessage) error {
	return m.Called(ctx, id, r).Error(0)
}
func (m *mockRepo) MarkFailed(ctx context.Context, id uuid.UUID, reason string, final bool) error {
	return m.Called(ctx, id, reason, final).Error(0)
}

type mockPub struct{ mock.Mock }

func (m *mockPub) Publish(ctx context.Context, id uuid.UUID) error      { return m.Called(ctx, id).Error(0) }
func (m *mockPub) PublishRetry(ctx context.Context, id uuid.UUID) error { return m.Called(ctx, id).Error(0) }
func (m *mockPub) PublishDead(ctx context.Context, id uuid.UUID) error  { return m.Called(ctx, id).Error(0) }

type mockCache struct{ mock.Mock }

func (m *mockCache) Get(ctx context.Context, key string) ([]byte, error) {
	a := m.Called(ctx, key)
	b, _ := a.Get(0).([]byte)
	return b, a.Error(1)
}
func (m *mockCache) Set(ctx context.Context, key string, v []byte, ttl time.Duration) error {
	return m.Called(ctx, key, v, ttl).Error(0)
}
func (m *mockCache) Delete(ctx context.Context, key string) error { return m.Called(ctx, key).Error(0) }
func (m *mockCache) SetNX(ctx context.Context, key string, v []byte, ttl time.Duration) (bool, error) {
	a := m.Called(ctx, key, v, ttl)
	return a.Bool(0), a.Error(1)
}

// ---- helpers ----

func newSvc() (*service.Service, *mockRepo, *mockPub, *mockCache) {
	repo, pub, cache := &mockRepo{}, &mockPub{}, &mockCache{}
	reg := jobs.NewRegistry()
	reg.Register("boom", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return nil, errors.New("boom")
	})
	reg.Register("panic", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		panic("kaboom")
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := service.New(repo, pub, cache, reg, log, service.Options{CacheTTL: time.Second, JobTimeout: time.Second})
	return svc, repo, pub, cache
}

func claimed(id uuid.UUID, typ string, attempts, max int) *domain.Job {
	return &domain.Job{
		ID: id, Type: typ, Payload: json.RawMessage(`{"hello":"world"}`),
		Status: domain.StatusRunning, Attempts: attempts, MaxAttempts: max,
	}
}

// ---- Create ----

func TestCreate_Success(t *testing.T) {
	svc, repo, pub, _ := newSvc()
	repo.On("Create", mock.Anything, mock.AnythingOfType("*domain.Job")).Return(nil)
	pub.On("Publish", mock.Anything, mock.AnythingOfType("uuid.UUID")).Return(nil)

	job, created, err := svc.Create(context.Background(), service.CreateInput{
		Type: "echo", Payload: json.RawMessage(`{"a":1}`),
	})

	require.NoError(t, err)
	assert.True(t, created)
	assert.Equal(t, domain.StatusPending, job.Status)
	assert.Equal(t, 3, job.MaxAttempts, "default max attempts")
	repo.AssertExpectations(t)
	pub.AssertExpectations(t)
}

func TestCreate_Validation(t *testing.T) {
	svc, repo, _, _ := newSvc()

	_, _, err := svc.Create(context.Background(), service.CreateInput{Type: "nope"})
	assert.ErrorIs(t, err, service.ErrUnknownType)

	_, _, err = svc.Create(context.Background(), service.CreateInput{Type: "echo", MaxAttempts: 99})
	assert.ErrorIs(t, err, service.ErrInvalidInput)

	_, _, err = svc.Create(context.Background(), service.CreateInput{Type: "echo", Payload: json.RawMessage(`{bad`)})
	assert.ErrorIs(t, err, service.ErrInvalidInput)

	repo.AssertNotCalled(t, "Create", mock.Anything, mock.Anything)
}

func TestCreate_EnqueueFailureMarksJobFailed(t *testing.T) {
	svc, repo, pub, _ := newSvc()
	repo.On("Create", mock.Anything, mock.Anything).Return(nil)
	pub.On("Publish", mock.Anything, mock.Anything).Return(errors.New("broker down"))
	repo.On("MarkFailed", mock.Anything, mock.Anything, mock.Anything, true).Return(nil)

	_, _, err := svc.Create(context.Background(), service.CreateInput{Type: "echo"})

	require.Error(t, err)
	repo.AssertCalled(t, "MarkFailed", mock.Anything, mock.Anything, mock.Anything, true)
}

func TestCreate_IdempotentReplayReturnsExistingJob(t *testing.T) {
	svc, repo, _, cache := newSvc()
	existing := uuid.New()
	cache.On("SetNX", mock.Anything, "idem:k1", mock.Anything, mock.Anything).Return(false, nil)
	cache.On("Get", mock.Anything, "idem:k1").Return([]byte(existing.String()), nil)
	cache.On("Get", mock.Anything, "job:"+existing.String()).Return(nil, domain.ErrCacheMiss)
	cache.On("Set", mock.Anything, "job:"+existing.String(), mock.Anything, mock.Anything).Return(nil)
	repo.On("Get", mock.Anything, existing).Return(&domain.Job{ID: existing, Type: "echo"}, nil)

	job, created, err := svc.Create(context.Background(), service.CreateInput{Type: "echo", IdempotencyKey: "k1"})

	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, existing, job.ID)
	repo.AssertNotCalled(t, "Create", mock.Anything, mock.Anything)
}

func TestCreate_IdempotencyInFlight(t *testing.T) {
	svc, repo, _, cache := newSvc()
	existing := uuid.New()
	cache.On("SetNX", mock.Anything, "idem:k1", mock.Anything, mock.Anything).Return(false, nil)
	cache.On("Get", mock.Anything, "idem:k1").Return([]byte(existing.String()), nil)
	cache.On("Get", mock.Anything, "job:"+existing.String()).Return(nil, domain.ErrCacheMiss)
	repo.On("Get", mock.Anything, existing).Return(nil, domain.ErrNotFound)

	_, _, err := svc.Create(context.Background(), service.CreateInput{Type: "echo", IdempotencyKey: "k1"})

	assert.ErrorIs(t, err, service.ErrIdempotencyInFlight)
}

// ---- Get ----

func TestGet_CacheHitSkipsDatabase(t *testing.T) {
	svc, repo, _, cache := newSvc()
	id := uuid.New()
	raw, _ := json.Marshal(&domain.Job{ID: id, Type: "echo"})
	cache.On("Get", mock.Anything, "job:"+id.String()).Return(raw, nil)

	job, err := svc.Get(context.Background(), id)

	require.NoError(t, err)
	assert.Equal(t, id, job.ID)
	repo.AssertNotCalled(t, "Get", mock.Anything, mock.Anything)
}

func TestGet_CacheMissPopulatesCache(t *testing.T) {
	svc, repo, _, cache := newSvc()
	id := uuid.New()
	cache.On("Get", mock.Anything, "job:"+id.String()).Return(nil, domain.ErrCacheMiss)
	cache.On("Set", mock.Anything, "job:"+id.String(), mock.Anything, time.Second).Return(nil)
	repo.On("Get", mock.Anything, id).Return(&domain.Job{ID: id}, nil)

	_, err := svc.Get(context.Background(), id)

	require.NoError(t, err)
	cache.AssertExpectations(t)
}

func TestGet_NotFound(t *testing.T) {
	svc, repo, _, cache := newSvc()
	id := uuid.New()
	cache.On("Get", mock.Anything, mock.Anything).Return(nil, domain.ErrCacheMiss)
	repo.On("Get", mock.Anything, id).Return(nil, domain.ErrNotFound)

	_, err := svc.Get(context.Background(), id)

	assert.ErrorIs(t, err, domain.ErrNotFound)
}

func TestList_ClampsLimit(t *testing.T) {
	svc, repo, _, _ := newSvc()
	repo.On("List", mock.Anything, domain.ListFilter{Limit: 100}).Return([]domain.Job{}, nil)

	_, err := svc.List(context.Background(), domain.ListFilter{Limit: 5000})

	require.NoError(t, err)
	repo.AssertExpectations(t)
}

// ---- Process ----

func TestProcess_Success(t *testing.T) {
	svc, repo, _, cache := newSvc()
	id := uuid.New()
	cache.On("Delete", mock.Anything, mock.Anything).Return(nil)
	repo.On("MarkRunning", mock.Anything, id).Return(claimed(id, "echo", 1, 3), nil)
	repo.On("MarkSucceeded", mock.Anything, id, mock.Anything).Return(nil)

	require.NoError(t, svc.Process(context.Background(), id))

	repo.AssertExpectations(t)
}

func TestProcess_FailureSchedulesRetry(t *testing.T) {
	svc, repo, pub, cache := newSvc()
	id := uuid.New()
	cache.On("Delete", mock.Anything, mock.Anything).Return(nil)
	repo.On("MarkRunning", mock.Anything, id).Return(claimed(id, "boom", 1, 3), nil)
	repo.On("MarkFailed", mock.Anything, id, "boom", false).Return(nil)
	pub.On("PublishRetry", mock.Anything, id).Return(nil)

	require.NoError(t, svc.Process(context.Background(), id))

	repo.AssertExpectations(t)
	pub.AssertExpectations(t)
	pub.AssertNotCalled(t, "PublishDead", mock.Anything, mock.Anything)
}

func TestProcess_LastAttemptGoesToDeadLetter(t *testing.T) {
	svc, repo, pub, cache := newSvc()
	id := uuid.New()
	cache.On("Delete", mock.Anything, mock.Anything).Return(nil)
	repo.On("MarkRunning", mock.Anything, id).Return(claimed(id, "boom", 3, 3), nil)
	repo.On("MarkFailed", mock.Anything, id, "boom", true).Return(nil)
	pub.On("PublishDead", mock.Anything, id).Return(nil)

	require.NoError(t, svc.Process(context.Background(), id))

	pub.AssertExpectations(t)
	pub.AssertNotCalled(t, "PublishRetry", mock.Anything, mock.Anything)
}

func TestProcess_HandlerPanicIsTreatedAsFailure(t *testing.T) {
	svc, repo, pub, cache := newSvc()
	id := uuid.New()
	cache.On("Delete", mock.Anything, mock.Anything).Return(nil)
	repo.On("MarkRunning", mock.Anything, id).Return(claimed(id, "panic", 1, 3), nil)
	repo.On("MarkFailed", mock.Anything, id, "handler panic: kaboom", false).Return(nil)
	pub.On("PublishRetry", mock.Anything, id).Return(nil)

	require.NoError(t, svc.Process(context.Background(), id))

	repo.AssertExpectations(t)
}

func TestProcess_DuplicateDeliveryIsDropped(t *testing.T) {
	for _, claimErr := range []error{domain.ErrNotFound, domain.ErrNotClaimable} {
		svc, repo, _, _ := newSvc()
		id := uuid.New()
		repo.On("MarkRunning", mock.Anything, id).Return(nil, claimErr)

		assert.NoError(t, svc.Process(context.Background(), id), claimErr.Error())
		repo.AssertNotCalled(t, "MarkSucceeded", mock.Anything, mock.Anything, mock.Anything)
	}
}

func TestProcess_BusyJobReturnsErrorSoMessageIsRequeued(t *testing.T) {
	svc, repo, _, _ := newSvc()
	id := uuid.New()
	repo.On("MarkRunning", mock.Anything, id).Return(nil, domain.ErrBusy)

	err := svc.Process(context.Background(), id)

	assert.ErrorIs(t, err, domain.ErrBusy)
}
