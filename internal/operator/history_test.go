package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// errCoordDown is how the coordapi client fails a record when the
// coordinator answers 503.
var errCoordDown = fmt.Errorf("coordapi: POST /v1/history/runs: 503: %w", coord.ErrUnavailable)

// recordsOf are the records of the run named name among recs.
func recordsOf(recs []history.Record, name string) []history.Record {
	return slices.DeleteFunc(slices.Clone(recs), func(r history.Record) bool { return r.Name != name })
}

func nodeRecordOf(rec history.Record, id string) *history.NodeRecord {
	for i := range rec.Nodes {
		if rec.Nodes[i].ID == id {
			return &rec.Nodes[i]
		}
	}
	return nil
}

// TestRecordOnCreate: the first pass over a new Run records it pending,
// in full, with its project and environment, as it read it; the record
// that follows once its frozen spec is stored is full too and names the
// Pipeline's generation.
func TestRecordOnCreate(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	var ns corev1.Namespace
	require.NoError(t, e.c.Get(e.ctx, types.NamespacedName{Name: e.ns}, &ns))
	ns.Labels[names.LabelOwnerProject] = "acme"
	ns.Labels[names.LabelOwnerEnvironment] = "dev"
	require.NoError(t, e.c.Update(e.ctx, &ns))
	p := e.createPipeline(inlineSpec())
	e.createRun(runName, "")
	r := e.reconciler()
	e.reconcileN(r, runName, 1)

	recs := e.coord.Records()
	require.Len(t, recs, 1)
	first := recs[0]
	require.Equal(t, history.PhasePending, first.Phase)
	require.True(t, first.Full)
	require.False(t, first.Final)
	require.Equal(t, "acme", first.Project)
	require.Equal(t, "dev", first.Environment)
	require.Equal(t, pipelineName, first.Pipeline)
	run := e.getRun(runName)
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase)
	require.NotNil(t, run.Status.History)
	require.NotNil(t, run.Status.History.LastRecorded)
	require.False(t, run.Status.History.FinalRecorded)
	require.Equal(t, p.Generation, run.Status.PipelineGeneration)

	e.reconcileN(r, runName, 1)
	recs = e.coord.Records()
	require.Len(t, recs, 2)
	last := recs[len(recs)-1]
	require.Equal(t, history.PhaseRunning, last.Phase, "the change to Running is recorded")
	require.True(t, last.Full, "the first record with the frozen spec is full")
	require.NotNil(t, last.PipelineSpec)
	require.Equal(t, p.Generation, last.PipelineGeneration)
}

// TestRecordOnPhaseChange: a node's phase change is recorded, slim, by the
// pass after the one that stores it, without waiting for the heartbeat.
func TestRecordOnPhaseChange(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.passOK()
	before := len(s.coord.Records())
	s.passOK()
	require.Len(t, s.coord.Records(), before, "nothing changed, nothing due")

	s.finish(srcNode, 1, 0)
	s.passOK()
	require.Equal(t, v1alpha1.NodeSucceeded, s.node(srcNode).Phase)
	require.Len(t, s.coord.Records(), before, "the pass that stores it records the run as it read it")
	s.passOK()
	recs := s.coord.Records()
	require.Len(t, recs, before+1)
	last := recs[len(recs)-1]
	require.False(t, last.Full)
	require.Nil(t, last.PipelineSpec)
	require.Equal(t, history.PhaseRunning, last.Phase)
	require.Equal(t, history.PhaseSucceeded, nodeRecordOf(last, srcNode).Phase)
}

// TestHeartbeatEvery60s: a Running run that changes nothing is recorded
// every 60 s, slim, and asks to be woken for it.
func TestHeartbeatEvery60s(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.passOK()
	before := len(s.coord.Records())
	for range 3 {
		s.clock.Advance(30 * time.Second)
		res := s.passOK()
		require.Positive(t, res.RequeueAfter)
		require.LessOrEqual(t, res.RequeueAfter, historyHeartbeat)
		s.clock.Advance(30 * time.Second)
		s.passOK()
	}
	recs := s.coord.Records()[before:]
	require.Len(t, recs, 3, "one record a minute for 3 minutes")
	for _, r := range recs {
		require.False(t, r.Full)
		require.False(t, r.Final)
		require.Equal(t, history.PhaseRunning, r.Phase)
	}
	run := s.getRun(runName)
	require.Equal(t, s.clock.Now().UTC(), run.Status.History.LastRecorded.UTC())
}

// TestFinalRecord: the end of a run is recorded once, in full, final, with
// its summary, after its release; status.history.finalRecorded is set only
// once the coordinator acknowledged it.
func TestFinalRecord(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.coord.FailRecord(errCoordDown)
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.passOK() // stores Succeeded
	s.passOK() // releases it
	s.passOK() // records the released run: refused
	run := s.getRun(runName)
	require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
	require.True(t, run.Status.CoordinatorReleased)
	require.False(t, run.Status.History != nil && run.Status.History.FinalRecorded)
	require.Positive(t, s.coord.RecordFails())

	s.coord.FailRecord(nil)
	before := len(s.coord.Records())
	s.clock.Advance(pastBackoff)
	res := s.passOK()
	require.Positive(t, res.RequeueAfter, "woken until the final record is stored")
	recs := s.coord.Records()
	require.Len(t, recs, before+1)
	final := recs[len(recs)-1]
	require.True(t, final.Final)
	require.True(t, final.Full)
	require.NotNil(t, final.PipelineSpec)
	require.Equal(t, history.PhaseSucceeded, final.Phase)
	require.NotEmpty(t, final.Summary)
	require.NotNil(t, final.EndedAt)
	require.True(t, s.getRun(runName).Status.History.FinalRecorded)
	require.Zero(t, s.passOK().RequeueAfter, "nothing left to record")

	s.clock.Advance(time.Hour)
	s.passOK()
	require.Len(t, s.coord.Records(), before+1, "recorded once")
}

// TestRecordFailureDoesNotBlock: a coordinator that refuses every record
// delays nothing: the run starts, runs and ends; the final record is sent
// once it is back.
func TestRecordFailureDoesNotBlock(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.coord.FailRecord(errCoordDown)
	e.createPipeline(inlineSpec())
	run := e.createRun(runName, "")
	e.waitPods(run, 2)
	for _, node := range []string{srcNode, dstNode} {
		var p corev1.Pod
		require.NoError(t, e.c.Get(e.ctx, e.key(PodName(run, node, 1)), &p))
		p.Status = corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{
			Name: names.NodeContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.Now()}},
		}}}
		require.NoError(t, e.c.Status().Update(e.ctx, &p))
	}
	got := e.waitRun(runName, "released", func(r *v1alpha1.Run) bool { return r.Status.CoordinatorReleased })
	require.Equal(t, v1alpha1.RunSucceeded, got.Status.Phase)
	require.Nil(t, got.Status.History, "nothing acknowledged")
	require.Empty(t, e.coord.Records())
	require.Positive(t, e.coord.RecordFails())

	e.coord.FailRecord(nil)
	e.waitRun(runName, "final record", func(r *v1alpha1.Run) bool {
		return r.Status.History != nil && r.Status.History.FinalRecorded
	})
	recs := e.coord.Records()
	require.True(t, recs[len(recs)-1].Final)
	require.True(t, recs[len(recs)-1].Full)
}

// TestBackfillAtStart: Runs already there when the operator starts and
// never recorded get a full record (a finished one final at once); a Run
// already recorded gets none.
func TestBackfillAtStart(t *testing.T) {
	t.Parallel()
	e, cancel := newTestEnv(t)
	e.createPipeline(inlineSpec())
	ended := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	finished := func(name string, phase v1alpha1.RunPhase, h *v1alpha1.HistoryStatus) {
		e.createRun(name, "")
		run := e.getRun(name)
		spec := inlineSpec()
		run.Status = v1alpha1.RunStatus{Phase: phase, StartTime: &ended, CompletionTime: &ended,
			CoordinatorReleased: true, PipelineSpec: &spec, History: h}
		require.NoError(t, e.c.Status().Update(e.ctx, run))
	}
	finished("old-ok", v1alpha1.RunSucceeded, nil)
	finished("old-failed", v1alpha1.RunFailed, nil)
	finished("old-recorded", v1alpha1.RunSucceeded, &v1alpha1.HistoryStatus{FinalRecorded: true, LastRecorded: &ended})
	e.startOn(cancel, nil)

	for _, name := range []string{"old-ok", "old-failed"} {
		e.waitRun(name, "backfilled", func(r *v1alpha1.Run) bool {
			return r.Status.History != nil && r.Status.History.FinalRecorded
		})
		recs := recordsOf(e.coord.Records(), name)
		require.Len(t, recs, 1, name)
		require.True(t, recs[0].Full, name)
		require.True(t, recs[0].Final, name)
		require.NotNil(t, recs[0].PipelineSpec, name)
	}
	time.Sleep(300 * time.Millisecond)
	require.Empty(t, recordsOf(e.coord.Records(), "old-recorded"))
}

// TestNodeMetricsInRecord: the program metrics the coordinator reports
// with a run's progress go into nodes[].metrics of its records.
func TestNodeMetricsInRecord(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.coord.SetStatus(s.ns, string(s.run.UID), coordapi.RunStatus{
		Nodes: map[string]coord.NodeStatus{srcNode: {Attempt: 1, Connected: true,
			Ports: []coord.PortStatus{{Name: "output", Released: 100}}}},
		NodeMetrics: map[string]map[string]float64{srcNode: {"rows": 20812}},
	})
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Positive(t, s.runStatusCalls())
	s.clock.Advance(historyHeartbeat)
	s.passOK()
	recs := s.coord.Records()
	last := recs[len(recs)-1]
	require.Equal(t, map[string]float64{"rows": 20812}, nodeRecordOf(last, srcNode).Metrics)
	require.Nil(t, nodeRecordOf(last, dstNode).Metrics)
}

// TestHangingRecordDelaysNothing: a coordinator that never answers a
// record holds no pass: the run starts, runs and ends; the final record is
// sent once it answers again.
func TestHangingRecordDelaysNothing(t *testing.T) {
	t.Parallel()
	e := startOperator(t)
	e.coord.HangRecord(true)
	e.createPipeline(inlineSpec())
	run := e.createRun(runName, "")
	start := time.Now()
	e.waitPods(run, 2)
	require.Less(t, time.Since(start), historyTimeout, "the start does not wait for a record")
	for _, node := range []string{srcNode, dstNode} {
		var p corev1.Pod
		require.NoError(t, e.c.Get(e.ctx, e.key(PodName(run, node, 1)), &p))
		p.Status = corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{
			Name: names.NodeContainer, Image: "busybox:1.36",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.Now()}},
		}}}
		require.NoError(t, e.c.Status().Update(e.ctx, &p))
	}
	got := e.waitRun(runName, "released", func(r *v1alpha1.Run) bool { return r.Status.CoordinatorReleased })
	require.Less(t, time.Since(start), historyTimeout, "the run ended while every record hung")
	require.Equal(t, v1alpha1.RunSucceeded, got.Status.Phase)
	require.Empty(t, e.coord.Records())

	e.coord.HangRecord(false)
	e.waitRun(runName, "final record", func(r *v1alpha1.Run) bool {
		return r.Status.History != nil && r.Status.History.FinalRecorded
	})
	recs := e.coord.Records()
	require.True(t, recs[len(recs)-1].Final)
}

// conflictOnRunning fails, once, the status write that would store the
// run Running (the end of the start sequence) with a conflict.
type conflictOnRunning struct {
	client.Client
	n *atomic.Int32
}

func (c conflictOnRunning) Status() client.SubResourceWriter {
	return conflictOnRunningWriter{c.Client.Status(), c.n}
}

type conflictOnRunningWriter struct {
	client.SubResourceWriter
	n *atomic.Int32
}

func (w conflictOnRunningWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if run, ok := obj.(*v1alpha1.Run); ok && run.Status.Phase == v1alpha1.RunRunning && w.n.Add(1) == 1 {
		return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "runs"},
			obj.GetName(), errors.New("injected"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// TestNoRecordOfUnstoredStatus: a pass whose status write fails records
// nothing it changed in memory (the frozen spec, Running); the transition
// is recorded once it is stored.
func TestNoRecordOfUnstoredStatus(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	e.createPipeline(inlineSpec())
	e.createRun(runName, "")
	r := e.reconciler()
	conflicts := &atomic.Int32{}
	r.Client = conflictOnRunning{Client: e.c, n: conflicts}

	_, err := r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key(runName)})
	waitHistory(t, r)
	require.True(t, apierrors.IsConflict(err), "%v", err)
	require.Equal(t, v1alpha1.RunPending, e.getRun(runName).Status.Phase)
	for _, rec := range e.coord.Records() {
		require.Equal(t, history.PhasePending, rec.Phase)
		require.Nil(t, rec.PipelineSpec, "the spec was never stored")
		require.Empty(t, rec.Resolved)
	}

	e.reconcileN(r, runName, 2)
	require.Equal(t, v1alpha1.RunRunning, e.getRun(runName).Status.Phase)
	recs := e.coord.Records()
	last := recs[len(recs)-1]
	require.Equal(t, history.PhaseRunning, last.Phase)
	require.True(t, last.Full)
	require.NotNil(t, last.PipelineSpec)
}

// TestPendingRecordMasksParams: the record of a Run whose spec is not
// frozen yet is masked with its Pipeline's params schema; when the
// Pipeline cannot be read it carries no params and masks every value.
func TestPendingRecordMasksParams(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	spec := inlineSpec()
	spec.Params = jsonValue(`{"type":"object","properties":{"token":{"type":"string","x-sensitive":true},"n":{"type":"integer"}}}`)
	e.createPipeline(spec)
	e.createRun(runName, `{"token":"hunter22","n":3}`)
	r := e.reconciler()
	r.historyPass(e.ctx, e.getRun(runName), ctrl.Result{})
	waitHistory(t, r)
	recs := e.coord.Records()
	require.Len(t, recs, 1)
	require.JSONEq(t, `{"token":"***","n":3}`, string(recs[0].Params))

	orphan := e.createRun("orphan", `{"token":"hunter22"}`, func(run *v1alpha1.Run) {
		run.Spec.PipelineRef.Name = "missing"
		run.Labels = map[string]string{"t": "hunter22"}
	})
	r.historyPass(e.ctx, e.getRun(orphan.Name), ctrl.Result{})
	waitHistory(t, r)
	got := recordsOf(e.coord.Records(), orphan.Name)
	require.Len(t, got, 1)
	require.Nil(t, got[0].Params, "no schema: no params")
	require.Equal(t, "***", got[0].Labels["t"])
}

// TestKeepMetricsMerges: a read of the run's status that lacks a node or a
// name (empty, nil, or partial, as after a coordinator restart) keeps the
// value stored before; a new value replaces the old one.
func TestKeepMetricsMerges(t *testing.T) {
	t.Parallel()
	var m historyMemo
	key := types.NamespacedName{Namespace: "ns", Name: "r"}
	const uid = types.UID("u1")
	m.keepMetrics(key, uid, map[string]map[string]float64{"n": {"a": 5}})
	m.keepMetrics(key, uid, map[string]map[string]float64{})
	require.Equal(t, map[string]map[string]float64{"n": {"a": 5}}, m.get(key, uid).metrics)
	m.keepMetrics(key, uid, nil)
	require.Equal(t, map[string]map[string]float64{"n": {"a": 5}}, m.get(key, uid).metrics)
	m.keepMetrics(key, uid, map[string]map[string]float64{"n": {}})
	require.Equal(t, map[string]map[string]float64{"n": {"a": 5}}, m.get(key, uid).metrics)
	read := map[string]map[string]float64{"n": {"b": 1}, "o": {"c": 2}}
	m.keepMetrics(key, uid, read)
	m.keepMetrics(key, uid, map[string]map[string]float64{"n": {"a": 7}})
	require.Equal(t, map[string]map[string]float64{"n": {"a": 7, "b": 1}, "o": {"c": 2}}, m.get(key, uid).metrics)
	require.Equal(t, map[string]map[string]float64{"n": {"b": 1}, "o": {"c": 2}}, read, "the read is not changed")
}
