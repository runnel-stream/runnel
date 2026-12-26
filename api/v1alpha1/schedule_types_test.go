package v1alpha1_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

// newSchedule is a Schedule of the pipeline "ingest" every five minutes.
func newSchedule(name string) *v1.Schedule {
	return &v1.Schedule{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1.ScheduleSpec{
			PipelineRef: corev1.LocalObjectReference{Name: "ingest"},
			Cron:        "*/5 * * * *",
		},
	}
}

// requireRefused: err is the API server's Invalid answer and names want.
func requireRefused(t *testing.T, err error, want, label string) {
	t.Helper()
	require.True(t, apierrors.IsInvalid(err), "%s: want Invalid, got %v", label, err)
	require.ErrorContains(t, err, want, label)
}

// TestScheduleDefaults: a Schedule with only pipelineRef and cron reads
// back with every default of the spec filled in.
func TestScheduleDefaults(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	s := newSchedule("defaults")
	require.NoError(t, c.Create(ctx, s))

	var got v1.Schedule
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(s), &got))
	require.Equal(t, "ingest", got.Spec.PipelineRef.Name)
	require.Equal(t, "*/5 * * * *", got.Spec.Cron)
	require.Equal(t, "UTC", got.Spec.TimeZone)
	require.Equal(t, v1.OverlapSkip, got.Spec.Overlap)
	require.False(t, got.Spec.Suspend)
	require.Equal(t, &metav1.Duration{Duration: 10 * time.Minute}, got.Spec.StartingDeadline)
	require.Nil(t, got.Spec.MaxRestarts)
	require.Nil(t, got.Spec.Params)
}

// TestScheduleRequired: cron and a named pipeline are required.
func TestScheduleRequired(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	noCron := newSchedule("no-cron")
	noCron.Spec.Cron = ""
	requireRefused(t, c.Create(ctx, noCron), "spec.cron", "empty cron")

	// The typed client sends cron: "" (MinLength); without the key the
	// schema's required list refuses it.
	missing := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Schedule",
		"metadata": map[string]any{"name": "missing-cron", "namespace": ns},
		"spec":     map[string]any{"pipelineRef": map[string]any{"name": "ingest"}},
	}}
	requireRefused(t, c.Create(ctx, missing), "spec.cron", "no cron key")

	noPipeline := newSchedule("no-pipeline")
	noPipeline.Spec.PipelineRef.Name = ""
	requireRefused(t, c.Create(ctx, noPipeline), "pipelineRef.name is required", "no pipeline")
}

// TestScheduleDeadlineBounds: startingDeadline lies in 1m..24h, overlap is
// Skip or Allow, maxRestarts at most 1000.
func TestScheduleDeadlineBounds(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	d := func(s string) *metav1.Duration {
		v, err := time.ParseDuration(s)
		require.NoError(t, err)
		return &metav1.Duration{Duration: v}
	}
	cases := []struct {
		name   string
		mutate func(s *v1.Schedule)
		ok     bool
		want   string
	}{
		{"deadline-59s", func(s *v1.Schedule) { s.Spec.StartingDeadline = d("59s") }, false, "spec.startingDeadline"},
		{"deadline-24h1m", func(s *v1.Schedule) { s.Spec.StartingDeadline = d("24h1m") }, false, "spec.startingDeadline"},
		{"deadline-1m", func(s *v1.Schedule) { s.Spec.StartingDeadline = d("1m") }, true, ""},
		{"deadline-24h", func(s *v1.Schedule) { s.Spec.StartingDeadline = d("24h") }, true, ""},
		{"overlap-sometimes", func(s *v1.Schedule) { s.Spec.Overlap = "Sometimes" }, false, "spec.overlap"},
		{"overlap-allow", func(s *v1.Schedule) { s.Spec.Overlap = v1.OverlapAllow }, true, ""},
		{"maxrestarts-1001", func(s *v1.Schedule) { s.Spec.MaxRestarts = ptr(int32(1001)) }, false, "spec.maxRestarts"},
		{"maxrestarts-1000", func(s *v1.Schedule) { s.Spec.MaxRestarts = ptr(int32(1000)) }, true, ""},
	}
	for _, tc := range cases {
		s := newSchedule(tc.name)
		tc.mutate(s)
		err := c.Create(ctx, s)
		if tc.ok {
			require.NoError(t, err, tc.name)
			continue
		}
		requireRefused(t, err, tc.want, tc.name)
	}
}

// TestScheduleNameBounded: a Schedule's name is a DNS label of at most 63
// characters, so its Run names (name-<unix minutes>) stay short.
func TestScheduleNameBounded(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	require.NoError(t, c.Create(ctx, newSchedule(strings.Repeat("s", 63))))
	requireRefused(t, c.Create(ctx, newSchedule(strings.Repeat("s", 64))), "DNS label", "64 characters")
	requireRefused(t, c.Create(ctx, newSchedule("a.b")), "DNS label", "a.b")
}

// TestScheduleParamsObject: params is a JSON object, kept as written.
func TestScheduleParamsObject(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	list := newSchedule("params-list")
	list.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`[1]`)}
	requireRefused(t, c.Create(ctx, list), "spec.params", "params list")

	obj := newSchedule("params-object")
	obj.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(`{"a":{"b":1}}`)}
	require.NoError(t, c.Create(ctx, obj))
	var got v1.Schedule
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), &got))
	require.NotNil(t, got.Spec.Params)
	require.JSONEq(t, `{"a":{"b":1}}`, string(got.Spec.Params.Raw))
}
