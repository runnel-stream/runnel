package v1alpha1_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

func newQueue(name string) *v1.Queue {
	return &v1.Queue{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
}

// TestQueueDefaults: a Queue with an empty spec reads back with every
// default of design section 4 filled in.
func TestQueueDefaults(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	q := newQueue("defaults")
	require.NoError(t, c.Create(ctx, q))

	var got v1.Queue
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(q), &got))
	s := got.Spec
	require.Nil(t, s.PipelineRef)
	require.Equal(t, ptr(int32(1)), s.MaxConcurrent)
	require.Equal(t, ptr(int32(3)), s.MaxAttempts)
	require.NotNil(t, s.RetryBackoff)
	require.Equal(t, &metav1.Duration{Duration: 10 * time.Second}, s.RetryBackoff.Min)
	require.Equal(t, &metav1.Duration{Duration: 10 * time.Minute}, s.RetryBackoff.Max)
	require.Equal(t, &metav1.Duration{}, s.ItemTimeout)
	require.Equal(t, ptr(int32(3)), s.MaxRestarts)
	require.Equal(t, &metav1.Duration{Duration: 720 * time.Hour}, s.KeepFinished)
	require.Equal(t, &metav1.Duration{Duration: 24 * time.Hour}, s.KeepRuns)
}

// TestQueueValidation: the API server refuses a Queue outside the bounds
// of design section 4, and a name that is not a DNS label.
func TestQueueValidation(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	d := func(s string) *metav1.Duration {
		v, err := time.ParseDuration(s)
		require.NoError(t, err)
		return &metav1.Duration{Duration: v}
	}
	cases := []struct {
		name   string
		mutate func(q *v1.Queue)
		ok     bool
		want   string // in the error of a refused Queue
	}{
		{"maxconcurrent-1001", func(q *v1.Queue) { q.Spec.MaxConcurrent = ptr(int32(1001)) }, false, "spec.maxConcurrent"},
		{"maxattempts-0", func(q *v1.Queue) { q.Spec.MaxAttempts = ptr(int32(0)) }, false, "spec.maxAttempts"},
		{"maxattempts-101", func(q *v1.Queue) { q.Spec.MaxAttempts = ptr(int32(101)) }, false, "spec.maxAttempts"},
		{"backoff-max-below-min", func(q *v1.Queue) {
			q.Spec.RetryBackoff = &v1.RetryBackoff{Min: d("1m"), Max: d("30s")}
		}, false, "max must not be less than min"},
		{"backoff-max-below-default-min", func(q *v1.Queue) {
			q.Spec.RetryBackoff = &v1.RetryBackoff{Max: d("5s")}
		}, false, "max must not be less than min"},
		{"negative-duration", func(q *v1.Queue) { q.Spec.ItemTimeout = d("-1h") }, false, "spec.itemTimeout"},
		{strings.Repeat("q", 64), nil, false, "DNS label"},
		{"has.dot", nil, false, "DNS label"},
		{"maxconcurrent-0", func(q *v1.Queue) { q.Spec.MaxConcurrent = ptr(int32(0)) }, true, ""},
		{"no-pipelineref", nil, true, ""},
		{"with-pipelineref", func(q *v1.Queue) {
			q.Spec.PipelineRef = &corev1.LocalObjectReference{Name: "ingest"}
			q.Spec.MaxConcurrent = ptr(int32(1000))
			q.Spec.MaxAttempts = ptr(int32(100))
			q.Spec.RetryBackoff = &v1.RetryBackoff{Min: d("1m"), Max: d("1m")}
			q.Spec.ItemTimeout = d("4h")
		}, true, ""},
		{strings.Repeat("q", 63), nil, true, ""},
	}
	for _, tc := range cases {
		q := newQueue(tc.name)
		if tc.mutate != nil {
			tc.mutate(q)
		}
		err := c.Create(ctx, q)
		if tc.ok {
			require.NoError(t, err, tc.name)
			continue
		}
		require.True(t, apierrors.IsInvalid(err), "%s: want Invalid, got %v", tc.name, err)
		require.ErrorContains(t, err, tc.want, tc.name)
	}
}

// TestRunFailedAtStartStored: the start-failure mark of a Run is kept in
// its status.
func TestRunFailedAtStartStored(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	run := newRun("failed-at-start")
	require.NoError(t, c.Create(ctx, run))
	run.Status.Phase = v1.RunFailed
	run.Status.FailedAtStart = true
	require.NoError(t, c.Status().Update(ctx, run))

	var got v1.Run
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), &got))
	require.True(t, got.Status.FailedAtStart)
}
