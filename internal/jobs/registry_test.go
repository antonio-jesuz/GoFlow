package jobs_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/antonio-jesuz/goflow/internal/jobs"
)

func TestRegistry_BuiltinsAreRegistered(t *testing.T) {
	r := jobs.NewRegistry()

	assert.Equal(t, []string{"echo", "fail", "sleep"}, r.Types())
	assert.True(t, r.Has("echo"))
	_, ok := r.Get("does-not-exist")
	assert.False(t, ok)
}

func TestRegistry_RegisterCustomHandler(t *testing.T) {
	r := jobs.NewRegistry()
	r.Register("custom", func(context.Context, json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`{"ok":true}`), nil
	})

	h, ok := r.Get("custom")
	require.True(t, ok)
	out, err := h(context.Background(), nil)
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":true}`, string(out))
}

func TestEcho(t *testing.T) {
	h, _ := jobs.NewRegistry().Get("echo")

	out, err := h(context.Background(), json.RawMessage(`{"a":1}`))
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":1}`, string(out))

	out, err = h(context.Background(), nil)
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(out))
}

func TestSleep(t *testing.T) {
	h, _ := jobs.NewRegistry().Get("sleep")

	out, err := h(context.Background(), json.RawMessage(`{"seconds":0}`))
	require.NoError(t, err)
	assert.JSONEq(t, `{"slept_seconds":0}`, string(out))

	_, err = h(context.Background(), json.RawMessage(`{"seconds":999}`))
	assert.Error(t, err, "out-of-range duration is rejected")

	_, err = h(context.Background(), json.RawMessage(`not json`))
	assert.Error(t, err)
}

func TestSleep_RespectsContextCancellation(t *testing.T) {
	h, _ := jobs.NewRegistry().Get("sleep")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := h(ctx, json.RawMessage(`{"seconds":10}`))

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestFail(t *testing.T) {
	h, _ := jobs.NewRegistry().Get("fail")

	_, err := h(context.Background(), json.RawMessage(`{"message":"custom reason"}`))
	assert.EqualError(t, err, "custom reason")

	_, err = h(context.Background(), nil)
	assert.EqualError(t, err, "forced failure")
}
