package kube

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
)

// TestTopologyParallelBounds: status.resolved is not trusted to hold what
// the resolver wrote; a parallel block outside the resolver's bounds is a
// plain refusal naming the node and the one offending field.
func TestTopologyParallelBounds(t *testing.T) {
	valid := func() *v1.ResolvedParallel {
		return &v1.ResolvedParallel{MaxReplicas: 4, BatchBytes: 1 << 20, ScaleAtBacklog: 16 << 20,
			Process: v1.ProcessBatch, BatchTimeoutSeconds: 60, DrainSeconds: 30}
	}
	run := func(p *v1.ResolvedParallel) *v1.Run {
		return &v1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns", UID: "uid"},
			Status: v1.RunStatus{Resolved: []v1.ResolvedNode{
				{ID: "src", Mode: v1.RecoveryReplay, Outputs: []v1.ResolvedPort{{Name: "output"}}},
				{ID: "embed", Parallel: p, Outputs: []v1.ResolvedPort{{Name: "output"}},
					Input: &v1.ResolvedInput{Node: "src", Port: "output"}},
			}},
		}
	}

	// The bounds themselves are accepted.
	for _, edit := range []func(*v1.ResolvedParallel){
		func(p *v1.ResolvedParallel) { p.MaxReplicas = 1 },
		func(p *v1.ResolvedParallel) { p.MaxReplicas = 64 },
		func(p *v1.ResolvedParallel) { p.BatchBytes = 4 << 10 },
		func(p *v1.ResolvedParallel) { p.BatchBytes = 64 << 20 },
		func(p *v1.ResolvedParallel) { p.Process = v1.ProcessWorker },
		func(p *v1.ResolvedParallel) { p.BatchTimeoutSeconds = 0 },
		func(p *v1.ResolvedParallel) { p.BatchTimeoutSeconds = 86400 },
	} {
		p := valid()
		edit(p)
		_, err := topologyOf(run(p))
		require.NoError(t, err, "%+v", *p)
	}

	for _, c := range []struct {
		name, field string
		edit        func(*v1.ResolvedParallel)
	}{
		{"maxReplicas 0", "maxReplicas", func(p *v1.ResolvedParallel) { p.MaxReplicas = 0 }},
		{"maxReplicas 65", "maxReplicas", func(p *v1.ResolvedParallel) { p.MaxReplicas = 65 }},
		{"maxReplicas negative", "maxReplicas", func(p *v1.ResolvedParallel) { p.MaxReplicas = -1 }},
		{"batchBytes below", "batchBytes", func(p *v1.ResolvedParallel) { p.BatchBytes = 4<<10 - 1 }},
		{"batchBytes above", "batchBytes", func(p *v1.ResolvedParallel) { p.BatchBytes = 64<<20 + 1 }},
		{"batchBytes negative", "batchBytes", func(p *v1.ResolvedParallel) { p.BatchBytes = -1 }},
		{"process empty", "process", func(p *v1.ResolvedParallel) { p.Process = "" }},
		{"process unknown", "process", func(p *v1.ResolvedParallel) { p.Process = "stream" }},
		{"batchTimeout negative", "batchTimeoutSeconds", func(p *v1.ResolvedParallel) { p.BatchTimeoutSeconds = -1 }},
		{"batchTimeout above a day", "batchTimeoutSeconds", func(p *v1.ResolvedParallel) { p.BatchTimeoutSeconds = 86401 }},
		{"batchTimeout that would wrap", "batchTimeoutSeconds", func(p *v1.ResolvedParallel) { p.BatchTimeoutSeconds = math.MaxInt64/int64(time.Second) + 1 }},
	} {
		p := valid()
		c.edit(p)
		_, err := topologyOf(run(p))
		require.Error(t, err, c.name)
		require.NotErrorIs(t, err, coord.ErrUnavailable, c.name)
		require.ErrorContains(t, err, `node "embed"`, c.name)
		require.ErrorContains(t, err, c.field, c.name)
		for _, other := range []string{"maxReplicas", "batchBytes", "process", "batchTimeoutSeconds"} {
			if other != c.field {
				require.NotContains(t, err.Error(), other, "%s: names only the offending field", c.name)
			}
		}
	}
}

// TestTopologyMaxFailures: a parallel node's MaxFailures is the Run's
// spec.maxRestarts plus one, the CRD's default 3 when it is absent, and an
// old object above the CRD's maximum counts as that maximum; nodes that are
// not parallel have no ParallelSpec to carry it.
func TestTopologyMaxFailures(t *testing.T) {
	run := func(maxRestarts *int32) *v1.Run {
		return &v1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns", UID: "uid"},
			Spec:       v1.RunSpec{MaxRestarts: maxRestarts},
			Status: v1.RunStatus{Resolved: []v1.ResolvedNode{
				{ID: "src", Mode: v1.RecoveryReplay, Outputs: []v1.ResolvedPort{{Name: "output"}}},
				{ID: "embed", Outputs: []v1.ResolvedPort{{Name: "output"}}, Input: &v1.ResolvedInput{Node: "src", Port: "output"},
					Parallel: &v1.ResolvedParallel{MaxReplicas: 4, BatchBytes: 1 << 20, Process: v1.ProcessBatch}},
			}},
		}
	}
	for _, c := range []struct {
		maxRestarts *int32
		want        int
	}{{nil, 4}, {ptr.To[int32](0), 1}, {ptr.To[int32](2), 3}, {ptr.To[int32](10), 11},
		{ptr.To[int32](1000), 1001}, {ptr.To[int32](1001), 1001}, {ptr.To[int32](math.MaxInt32), 1001}} {
		rt, err := topologyOf(run(c.maxRestarts))
		require.NoError(t, err)
		require.Nil(t, rt.Nodes[0].Parallel)
		require.Equal(t, c.want, rt.Nodes[1].Parallel.MaxFailures, "maxRestarts %v", c.maxRestarts)
	}
}

// TestTopologyRetention: the topology says whether the frozen spec asks for
// trimming and whether the run has ended, from what TrimRun keeps.
func TestTopologyRetention(t *testing.T) {
	run := func(phase v1.RunPhase, r *v1.Retention) *v1.Run {
		run := &v1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns", UID: "uid"},
			Status: v1.RunStatus{Phase: phase, Resolved: []v1.ResolvedNode{
				{ID: "src", Mode: v1.RecoveryReplay, Outputs: []v1.ResolvedPort{{Name: "output"}}},
			}},
		}
		if r != nil {
			run.Status.PipelineSpec = &v1.PipelineSpec{Retention: r}
		}
		return run
	}
	for _, c := range []struct {
		phase       v1.RunPhase
		retention   *v1.Retention
		trim, ended bool
	}{
		{v1.RunRunning, nil, false, false},
		{v1.RunPending, &v1.Retention{TrimConsumed: true}, true, false},
		{v1.RunRunning, &v1.Retention{AfterEnd: &metav1.Duration{}}, false, false},
		{v1.RunSucceeded, nil, false, true},
		{v1.RunFailed, &v1.Retention{TrimConsumed: true}, true, true},
		{v1.RunCancelled, nil, false, true},
		{"", nil, false, false},
	} {
		rt, err := topologyOf(run(c.phase, c.retention))
		require.NoError(t, err)
		require.Equal(t, c.trim, rt.TrimConsumed, "phase %q retention %+v", c.phase, c.retention)
		require.Equal(t, c.ended, rt.Ended, "phase %q retention %+v", c.phase, c.retention)
	}

	// retention.recordBytes, with trimConsumed: 256Mi when unset, as set
	// otherwise, 0 off; without trimming it does not count (0).
	for _, c := range []struct {
		retention *v1.Retention
		want      uint64
	}{
		{nil, 0},
		{&v1.Retention{RecordBytes: ptr.To(resource.MustParse("1Gi"))}, 0},
		{&v1.Retention{TrimConsumed: true}, 256 << 20},
		{&v1.Retention{TrimConsumed: true, RecordBytes: ptr.To(resource.MustParse("1Gi"))}, 1 << 30},
		{&v1.Retention{TrimConsumed: true, RecordBytes: ptr.To(resource.MustParse("0"))}, 0},
	} {
		rt, err := topologyOf(run(v1.RunRunning, c.retention))
		require.NoError(t, err)
		require.Equal(t, c.want, rt.RecordBytes, "retention %+v", c.retention)
	}
}

// TestTrimRunRetention: the cache keeps status.phase, status.retention and
// status.pipelineSpec.retention, and nothing else of the frozen pipeline
// spec: a 200-node spec does not come back into the cache.
func TestTrimRunRetention(t *testing.T) {
	big := &v1.PipelineSpec{Retention: &v1.Retention{AfterEnd: &metav1.Duration{Duration: time.Hour}, TrimConsumed: true}}
	for i := range 200 {
		big.Nodes = append(big.Nodes, v1.Node{ID: fmt.Sprintf("node-%03d", i), Image: "registry.example/some/image:1.0",
			Args: []string{"--flag", "value"}})
		if i > 0 {
			big.Edges = append(big.Edges, v1.Edge{From: fmt.Sprintf("node-%03d", i-1), To: fmt.Sprintf("node-%03d", i)})
		}
	}
	big.Params = &apiextensionsv1.JSON{Raw: []byte(`{"type":"object"}`)}
	deleteAfter := metav1.NewTime(time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC))
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "ns", UID: "uid", ResourceVersion: "7",
			Labels: map[string]string{"a": "b"}},
		Status: v1.RunStatus{
			Phase:          v1.RunSucceeded,
			Message:        "done",
			PipelineSpec:   big,
			Params:         &apiextensionsv1.JSON{Raw: []byte(`{"secret":"value"}`)},
			Retention:      &v1.RetentionStatus{DeleteAfter: &deleteAfter},
			CompletionTime: &deleteAfter,
		},
	}
	full, err := json.Marshal(run)
	require.NoError(t, err)

	out, err := TrimRun(run)
	require.NoError(t, err)
	trimmed := out.(*v1.Run)
	require.Equal(t, v1.RunSucceeded, trimmed.Status.Phase)
	require.Equal(t, run.Status.Retention, trimmed.Status.Retention)
	require.Equal(t, &v1.PipelineSpec{Retention: big.Retention}, trimmed.Status.PipelineSpec)
	require.Empty(t, trimmed.Status.Message)
	require.Nil(t, trimmed.Status.Params)
	require.Nil(t, trimmed.Status.CompletionTime)
	require.Empty(t, trimmed.Labels)

	small, err := json.Marshal(trimmed)
	require.NoError(t, err)
	require.Greater(t, len(full), 20_000, "the untrimmed run carries the whole spec")
	require.Less(t, len(small), 600, "trimmed: %s", small)
	require.NotContains(t, string(small), "node-")

	// Without a retention block nothing of the spec is kept.
	run.Status.PipelineSpec = &v1.PipelineSpec{Nodes: big.Nodes}
	out, err = TrimRun(run)
	require.NoError(t, err)
	require.Nil(t, out.(*v1.Run).Status.PipelineSpec)
}
