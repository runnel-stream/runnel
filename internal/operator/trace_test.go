package operator

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/tracing"
	"runnel.stream/runnel/test/progs/otlpsink/sink"
)

// chainSpec is three nodes in a line: src, mid, dst.
func chainSpec() v1alpha1.PipelineSpec {
	spec := inlineSpec()
	mid := spec.Nodes[1]
	mid.ID = "mid"
	spec.Nodes = append(spec.Nodes[:1], mid, spec.Nodes[1])
	spec.Edges = []v1alpha1.Edge{{From: srcNode, Port: "output", To: "mid"}, {From: "mid", Port: "output", To: dstNode}}
	return spec
}

// TestTraceOfARunWithOneKill: a three-node run whose middle pod is
// deleted once yields one span of the run and one per node attempt, all in
// the trace of the Run's UID; the killed attempt did not count. Passes
// after the end emit nothing again.
func TestTraceOfARunWithOneKill(t *testing.T) {
	t.Parallel()
	s := sink.New()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	p, err := telemetry.Setup(context.Background(), telemetry.Options{Service: names.OperatorService, TraceRatio: 1,
		Getenv: func(k string) string {
			if k == telemetry.EnvOTLPEndpoint {
				return srv.URL
			}
			return ""
		}})
	require.NoError(t, err)

	sup := newSupEnvOf(t, chainSpec(), "", func(e *testEnv) { e.cfg.Tracer = p.Tracer })
	sup.passOK() // records attempt 1 of every node and creates the pods
	require.Len(t, sup.pods(), 3)
	sup.passOK() // sees them
	sup.deletePod("mid", 1)
	sup.wakeUntil(func() bool { return sup.node("mid").Attempt == 2 && sup.pod("mid", 2) != nil })
	require.False(t, sup.node("mid").LastFailure.Counted)
	sup.passOK()
	for _, node := range []string{srcNode, dstNode} {
		sup.finish(node, 1, 0)
	}
	sup.finish("mid", 2, 0)
	sup.wakeUntil(func() bool { return sup.getRun(runName).Status.CoordinatorReleased })
	run := sup.getRun(runName)
	require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase)
	for range 3 {
		sup.passOK()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.Shutdown(ctx))

	uid := string(run.UID)
	tid, ok := tracing.RunTraceID(uid)
	require.True(t, ok)
	byName := map[string][]sink.Span{}
	for _, sp := range s.Spans() {
		require.Equal(t, tid.String(), sp.TraceID, "%s: the trace of the Run's UID", sp.Name)
		require.Equal(t, names.OperatorService, sp.Service)
		require.Equal(t, sup.ns, sp.Attributes[names.TraceAttrNamespace])
		require.Equal(t, runName, sp.Attributes[names.TraceAttrRun])
		require.Equal(t, run.Spec.PipelineRef.Name, sp.Attributes[names.TraceAttrPipeline])
		byName[sp.Name] = append(byName[sp.Name], sp)
	}
	require.Len(t, byName[names.SpanRun], 1)
	r := byName[names.SpanRun][0]
	require.Equal(t, tracing.RunSpanID(uid).String(), r.SpanID)
	require.Empty(t, r.ParentID)
	require.Equal(t, string(v1alpha1.RunSucceeded), r.Attributes[names.TraceAttrPhase])
	require.True(t, run.Status.StartTime.Time.Equal(r.Start))
	require.True(t, run.Status.CompletionTime.Time.Equal(r.End))

	attempts := byName[names.SpanNodeAttempt]
	require.Len(t, attempts, 4)
	got := map[string]sink.Span{}
	for _, sp := range attempts {
		node := sp.Attributes[names.TraceAttrNode].(string)
		attempt := int(sp.Attributes[names.TraceAttrAttempt].(int64))
		require.Equal(t, int64(-1), sp.Attributes[names.TraceAttrSlot])
		require.Equal(t, tracing.AttemptSpanID(uid, node, -1, attempt).String(), sp.SpanID)
		require.Equal(t, tracing.RunSpanID(uid).String(), sp.ParentID, "under the run's span")
		require.False(t, sp.End.Before(sp.Start), "%s#%d", node, attempt)
		got[node+"#"+string(rune('0'+attempt))] = sp
	}
	require.ElementsMatch(t, []string{"src#1", "mid#1", "mid#2", "dst#1"}, keysOf(got))
	killed := got["mid#1"]
	require.Equal(t, false, killed.Attributes[names.TraceAttrCounted])
	require.Equal(t, ReasonPodGone, killed.Attributes[names.TraceAttrReason])
	require.True(t, killed.Failed)
	for _, k := range []string{"src#1", "mid#2", "dst#1"} {
		require.False(t, got[k].Failed, k)
		require.Equal(t, int64(0), got[k].Attributes[names.TraceAttrExitCode], k)
	}
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestEndingRecorded: when status holds the ending of an attempt.
func TestEndingRecorded(t *testing.T) {
	fail := &v1alpha1.NodeFailure{Attempt: 2}
	st := v1alpha1.RunStatus{Phase: v1alpha1.RunRunning, Nodes: []v1alpha1.NodeStatus{
		{ID: "a", Phase: v1alpha1.NodeRunning, Attempt: 3, LastFailure: fail},
		{ID: "b", Phase: v1alpha1.NodeSucceeded, Attempt: 1},
		{ID: "p", Phase: v1alpha1.NodeRunning, Slots: []v1alpha1.SlotStatus{
			{Slot: 0, Attempt: 2, LastFailure: &v1alpha1.NodeFailure{Attempt: 2}},
			{Slot: 1, Attempt: 1},
		}},
	}}
	for _, c := range []struct {
		k        attemptKey
		recorded bool
		fail     bool
	}{
		{attemptKey{"a", -1, 1}, true, false}, // a newer attempt exists
		{attemptKey{"a", -1, 2}, true, true},
		{attemptKey{"a", -1, 3}, false, false}, // the live one
		{attemptKey{"b", -1, 1}, true, false},  // the node succeeded
		{attemptKey{"p", 0, 1}, true, false},
		{attemptKey{"p", 0, 2}, true, true},
		{attemptKey{"p", 1, 1}, false, false},
		{attemptKey{"p", 5, 1}, false, false}, // no such slot
		{attemptKey{"x", -1, 1}, false, false},
	} {
		f, recorded := endingOf(st, c.k)
		require.Equal(t, c.recorded, recorded, "%+v", c.k)
		require.Equal(t, c.fail, f != nil, "%+v", c.k)
	}
	st.Phase = v1alpha1.RunCancelled
	_, recorded := endingOf(st, attemptKey{"a", -1, 3})
	require.True(t, recorded, "a terminal run records every ending")
}

// TestTraceMemoryFollowsThePods: the memory of a run that never ends keeps
// an attempt only while its span is to be emitted or its pod is listed:
// a slot replaced many times leaves no trail of attempts behind.
func TestTraceMemoryFollowsThePods(t *testing.T) {
	r := &RunReconciler{Cfg: Config{Tracer: noop.NewTracerProvider().Tracer("t"), Now: func() time.Time { return sNow }}}
	run := parallelRun("a")
	run.UID = "4f0c2c8e-6d2b-4c7e-9a51-2a7c1d3e5f60"
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}
	for attempt := int32(1); attempt <= 50; attempt++ {
		slotsRunning(run, 2, attempt, 1)
		// The listing holds the slot's current pod and slot 1's.
		r.traceRun(run, podsOf(uReplica("a", 0, int(attempt)), uReplica("a", 1, 1)))
		rt := r.traces.runs[key]
		require.LessOrEqual(t, len(rt.seen), 2, "attempt %d: the pods listed", attempt)
		require.LessOrEqual(t, len(rt.emitted), len(rt.seen))
	}
	// A pass that read no pods forgets nothing it may still need.
	r.traceRun(run, nil)
	require.Len(t, r.traces.runs[key].seen, 2)
}

// emittedSpan runs emit with a tracer of a span recorder and returns the
// attributes of the one span it emitted, and its status.
func emittedSpan(t *testing.T, emit func(tr trace.Tracer)) (map[string]any, sdktrace.Status) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	emit(tp.Tracer("test"))
	require.NoError(t, tp.Shutdown(context.Background()))
	ended := rec.Ended()
	require.Len(t, ended, 1)
	a := map[string]any{}
	for _, kv := range ended[0].Attributes() {
		a[string(kv.Key)] = kv.Value.AsInterface()
	}
	return a, ended[0].Status()
}

const traceTestUID = "0f8b1b9e-6f0e-4c4b-9b8e-1d2c3b4a5f60"

// TestTraceRunSpanError: the span of a failed run carries the run's
// failure class (history.FailureClass) as error.type and its message as
// error.message; a cancelled run's span has neither and no status.
func TestTraceRunSpanError(t *testing.T) {
	tid, ok := tracing.RunTraceID(traceTestUID)
	require.True(t, ok)
	at := metav1.NewTime(time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC))
	oom := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{UID: traceTestUID}, Status: v1alpha1.RunStatus{
		Phase: v1alpha1.RunFailed, Message: "node mid failed",
		Nodes: []v1alpha1.NodeStatus{{ID: "mid", Phase: v1alpha1.NodeFailed,
			LastFailure: &v1alpha1.NodeFailure{Attempt: 1, Reason: reasonOOMKilled, Time: at}}},
	}}
	start := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{UID: traceTestUID}, Status: v1alpha1.RunStatus{
		Phase: v1alpha1.RunFailed, Message: "image not found", FailedAtStart: true,
	}}
	for _, run := range []*v1alpha1.Run{oom, start} {
		class, _ := history.FailureClass(run)
		require.NotEmpty(t, class)
		a, st := emittedSpan(t, func(tr trace.Tracer) { emitRun(tr, tid, run, nil, at.Time) })
		require.Equal(t, class, a[names.TraceAttrErrorType], run.Status.Message)
		require.Equal(t, run.Status.Message, a[names.TraceAttrErrorMessage])
		require.Equal(t, codes.Error, st.Code)
		require.Equal(t, run.Status.Message, st.Description)
	}
	require.Equal(t, history.FailureOOM, func() string { c, _ := history.FailureClass(oom); return c }())

	cancelled := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{UID: traceTestUID,
		Annotations: map[string]string{names.AnnotationQueueTimeout: "1h"}},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunCancelled, Message: "timed out in the queue"}}
	a, st := emittedSpan(t, func(tr trace.Tracer) { emitRun(tr, tid, cancelled, nil, at.Time) })
	require.NotContains(t, a, names.TraceAttrErrorType)
	require.NotContains(t, a, names.TraceAttrErrorMessage)
	require.Equal(t, codes.Unset, st.Code)
}

// TestTraceAttemptSpanError: a failed attempt's span carries oom when its
// reason is OOMKilled, else error, and the failure's message (else its
// reason) as error.message.
func TestTraceAttemptSpanError(t *testing.T) {
	tid, ok := tracing.RunTraceID(traceTestUID)
	require.True(t, ok)
	at := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{UID: traceTestUID}}
	k := attemptKey{node: "mid", slot: -1, attempt: 1}
	seen := podSeen{created: at, finished: at.Add(time.Second)}
	for _, tc := range []struct {
		fail         v1alpha1.NodeFailure
		typ, message string
	}{
		{v1alpha1.NodeFailure{Attempt: 1, ExitCode: 137, Reason: reasonOOMKilled, Message: "out of memory"}, "oom", "out of memory"},
		{v1alpha1.NodeFailure{Attempt: 1, ExitCode: 1, Reason: "Error", Message: "exit 1"}, "error", "exit 1"},
		{v1alpha1.NodeFailure{Attempt: 1, ExitCode: 1, Reason: "Error"}, "error", "Error"},
	} {
		fail := tc.fail
		a, st := emittedSpan(t, func(tr trace.Tracer) {
			emitAttempt(tr, tid, run, nil, k, seen, nil, &fail, at)
		})
		require.Equal(t, tc.typ, a[names.TraceAttrErrorType], tc.fail.Reason)
		require.Equal(t, tc.message, a[names.TraceAttrErrorMessage])
		require.Equal(t, codes.Error, st.Code)
	}
}

// traceRecorder is a RunReconciler whose tracer records its ended spans,
// with the clock *now.
func traceRecorder(t *testing.T, now *time.Time) (*RunReconciler, *tracetest.SpanRecorder) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return &RunReconciler{Cfg: Config{Tracer: tp.Tracer("t"), Now: func() time.Time { return *now }}}, rec
}

// endedRun is a one-node run that succeeded at done, and the pod of its
// one attempt.
func endedRun(done time.Time) (*v1alpha1.Run, map[string][]attemptPod) {
	run := runningRun("a")
	run.UID = traceTestUID
	run.Status.Phase = v1alpha1.RunSucceeded
	run.Status.StartTime = &metav1.Time{Time: done.Add(-time.Minute)}
	run.Status.CompletionTime = &metav1.Time{Time: done}
	run.Status.Nodes[0].Phase, run.Status.Nodes[0].Attempt = v1alpha1.NodeSucceeded, 1
	return run, podsOf(uExited("a", 1, 0, done))
}

// TestTraceOldRunAfterRestart: a terminal Run first seen by this process
// that completed more than traceRestartAge ago emits no span, then or on
// later passes.
func TestTraceOldRunAfterRestart(t *testing.T) {
	now := sNow
	r, rec := traceRecorder(t, &now)
	run, pods := endedRun(sNow.Add(-traceRestartAge - time.Second))
	r.traceRun(run, pods)
	now = now.Add(time.Minute)
	r.traceRun(run, pods)
	r.traceRun(run, nil)
	require.Empty(t, rec.Ended())
	require.Equal(t, 15*time.Minute, traceRestartAge)
}

// TestTraceRecentRunAfterRestart: a terminal Run first seen by this
// process that completed 5 minutes ago still emits its spans.
func TestTraceRecentRunAfterRestart(t *testing.T) {
	now := sNow
	r, rec := traceRecorder(t, &now)
	run, pods := endedRun(sNow.Add(-5 * time.Minute))
	r.traceRun(run, pods)
	r.traceRun(run, pods)
	got := map[string]int{}
	for _, sp := range rec.Ended() {
		got[sp.Name()]++
	}
	require.Equal(t, map[string]int{names.SpanRun: 1, names.SpanNodeAttempt: 1}, got)
}

// TestTraceRunEndingNow: a Run that this process sees running and then
// ended emits its spans, however long the passes take afterwards.
func TestTraceRunEndingNow(t *testing.T) {
	now := sNow
	r, rec := traceRecorder(t, &now)
	run, pods := endedRun(sNow)
	running := run.DeepCopy()
	running.Status.Phase, running.Status.CompletionTime = v1alpha1.RunRunning, nil
	running.Status.Nodes[0].Phase = v1alpha1.NodeRunning
	r.traceRun(running, podsOf(uPod("a", 1)))
	now = now.Add(time.Hour) // a pass long after the end
	r.traceRun(run, pods)
	got := map[string]int{}
	for _, sp := range rec.Ended() {
		got[sp.Name()]++
	}
	require.Equal(t, map[string]int{names.SpanRun: 1, names.SpanNodeAttempt: 1}, got)
}

// startedPod is the pod of node's attempt, created at created, whose shim
// install (the init container) finished at installed and whose node
// container is running.
func startedPod(node string, attempt int, created, installed time.Time) *corev1.Pod {
	p := uPod(node, attempt)
	p.CreationTimestamp = metav1.NewTime(created)
	p.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed", FinishedAt: metav1.NewTime(installed)}}}}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: names.NodeContainer, State: corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(installed.Add(time.Second))}}}}
	return p
}

// deleting is pod with its deletion requested at requested, with a grace
// period of 30 s.
func deleting(pod *corev1.Pod, requested time.Time) *corev1.Pod {
	p := pod.DeepCopy()
	grace := int64(30)
	p.DeletionGracePeriodSeconds = &grace
	dt := metav1.NewTime(requested.Add(30 * time.Second))
	p.DeletionTimestamp = &dt
	return p
}

// stopped is pod whose node container was stopped (the shim's exit 91) at
// at, its phase Failed.
func stopped(pod *corev1.Pod, at time.Time) *corev1.Pod {
	p := pod.DeepCopy()
	p.Status.Phase = corev1.PodFailed
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: names.NodeContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: names.ExitTerminated, Reason: "Error", FinishedAt: metav1.NewTime(at)}}}}
	return p
}

// attemptSpans are the ended node attempt spans of rec by "node#attempt".
func attemptSpans(t *testing.T, rec *tracetest.SpanRecorder) map[string]sdktrace.ReadOnlySpan {
	t.Helper()
	out := map[string]sdktrace.ReadOnlySpan{}
	for _, sp := range rec.Ended() {
		if sp.Name() != names.SpanNodeAttempt {
			continue
		}
		a := map[string]any{}
		for _, kv := range sp.Attributes() {
			a[string(kv.Key)] = kv.Value.AsInterface()
		}
		k := fmt.Sprintf("%s#%d", a[names.TraceAttrNode], a[names.TraceAttrAttempt])
		require.NotContains(t, out, k, "one span per attempt")
		out[k] = sp
	}
	return out
}

func spanAttrs(sp sdktrace.ReadOnlySpan) map[string]any {
	a := map[string]any{}
	for _, kv := range sp.Attributes() {
		a[string(kv.Key)] = kv.Value.AsInterface()
	}
	return a
}

// genDropRun is the run of the kind run: gen, a source that fails, and
// drop, a sink, both at attempt 1 and running since t0.
func genDropRun(t0 time.Time) *v1alpha1.Run {
	run := runningRun("gen", "drop")
	run.UID = traceTestUID
	run.Status.StartTime = &metav1.Time{Time: t0}
	for i := range run.Status.Nodes {
		ns := &run.Status.Nodes[i]
		ns.Phase, ns.Attempt, ns.StartTime = v1alpha1.NodeRunning, 1, &metav1.Time{Time: t0}
	}
	return run
}

// TestTraceSinkCancelledWithAFailedRun: the kind run "fail". gen fails and
// is retried while drop, a sink, runs on; the run then fails and drop's pod
// is deleted with it. drop's attempt has no span while it runs (gen's
// restart and its shim install having finished notwithstanding), nor while
// its pod is being deleted; once its node container has stopped it has one
// span, ending then, with no error: it did not fail, it was cancelled.
func TestTraceSinkCancelledWithAFailedRun(t *testing.T) {
	t0 := sNow
	now := t0.Add(14 * time.Second)
	r, rec := traceRecorder(t, &now)
	run := genDropRun(t0)
	installed := t0.Add(13 * time.Second)
	gen1, drop1 := startedPod("gen", 1, t0, installed), startedPod("drop", 1, t0, installed)
	r.traceRun(run, podsOf(gen1, drop1))
	require.Empty(t, rec.Ended(), "both running")

	// gen's attempt 1 fails and attempt 2 starts; drop runs on.
	now = t0.Add(16 * time.Second)
	run.Status.Nodes[0].Attempt = 2
	run.Status.Nodes[0].LastFailure = &v1alpha1.NodeFailure{Attempt: 1, ExitCode: 3, Reason: "Error", Message: "exit 3",
		Counted: true, Time: metav1.NewTime(t0.Add(15 * time.Second))}
	gen1Exited := uExited("gen", 1, 3, t0.Add(15*time.Second))
	gen1Exited.CreationTimestamp = gen1.CreationTimestamp
	gen2 := startedPod("gen", 2, now, now.Add(time.Second))
	r.traceRun(run, podsOf(gen1Exited, gen2, drop1))
	// A pass that read no pods says nothing of drop's.
	r.traceRun(run, nil)
	got := attemptSpans(t, rec)
	require.Contains(t, got, "gen#1")
	require.Equal(t, codes.Error, got["gen#1"].Status().Code)
	require.NotContains(t, got, "drop#1", "drop is still running")

	// The run fails: its concluding pass read drop's pod running.
	end := t0.Add(54 * time.Second)
	now = end
	failed := run.DeepCopy()
	failed.Status.Phase, failed.Status.Message = v1alpha1.RunFailed, `node "gen" failed at attempt 2: exit 3`
	failed.Status.CompletionTime = &metav1.Time{Time: end}
	gen := &failed.Status.Nodes[0]
	gen.Phase, gen.CompletionTime = v1alpha1.NodeFailed, &metav1.Time{Time: end}
	gen.LastFailure = &v1alpha1.NodeFailure{Attempt: 2, ExitCode: 3, Reason: "Error", Message: "exit 3",
		Counted: true, Time: metav1.NewTime(end)}
	failed.Status.Nodes[1].CompletionTime = &metav1.Time{Time: end}
	gen2Exited := uExited("gen", 2, 3, end)
	gen2Exited.CreationTimestamp = gen2.CreationTimestamp
	r.traceRun(failed, podsOf(gen1Exited, gen2Exited, drop1))
	require.NotContains(t, attemptSpans(t, rec), "drop#1", "the run's last pass read drop running")
	r.traceRun(failed, nil)
	require.NotContains(t, attemptSpans(t, rec), "drop#1", "a pass that read no pods does not end drop's")

	// Its pod is being deleted, its node container still running.
	now = end.Add(500 * time.Millisecond)
	r.traceRun(failed, podsOf(gen1Exited, gen2Exited, deleting(drop1, end)))
	require.NotContains(t, attemptSpans(t, rec), "drop#1", "drop's pod has not stopped")

	// Its node container stopped.
	stoppedAt := end.Add(900 * time.Millisecond)
	now = end.Add(2 * time.Second)
	r.traceRun(failed, podsOf(gen1Exited, gen2Exited, stopped(deleting(drop1, end), stoppedAt)))
	r.traceRun(failed, podsOf(gen1Exited, gen2Exited))
	got = attemptSpans(t, rec)
	require.Len(t, got, 3)
	drop := got["drop#1"]
	require.NotNil(t, drop)
	a := spanAttrs(drop)
	require.Equal(t, codes.Unset, drop.Status().Code, "a cancelled attempt did not fail")
	require.NotContains(t, a, names.TraceAttrErrorType)
	require.NotContains(t, a, names.TraceAttrErrorMessage)
	require.Equal(t, names.PhaseCancelled, a[names.TraceAttrReason])
	require.Equal(t, false, a[names.TraceAttrCounted])
	require.True(t, drop.StartTime().Equal(t0))
	require.True(t, drop.EndTime().Equal(stoppedAt), "ends when its pod stopped: %s", drop.EndTime())
	for _, k := range []string{"gen#1", "gen#2"} {
		require.Equal(t, codes.Error, got[k].Status().Code, k)
		require.Equal(t, history.FailureError, spanAttrs(got[k])[names.TraceAttrErrorType], k)
	}
}

// TestTraceSinkGoneWithTheRun: a sink's pod deleted with its run and gone
// before a pass saw its node container stop yields one span, without error,
// ending at the run's completion.
func TestTraceSinkGoneWithTheRun(t *testing.T) {
	t0 := sNow
	now := t0.Add(14 * time.Second)
	r, rec := traceRecorder(t, &now)
	run := genDropRun(t0)
	drop1 := startedPod("drop", 1, t0, t0.Add(13*time.Second))
	gen1 := startedPod("gen", 1, t0, t0.Add(13*time.Second))
	r.traceRun(run, podsOf(gen1, drop1))

	end := t0.Add(54 * time.Second)
	now = end.Add(3 * time.Second)
	failed := run.DeepCopy()
	failed.Status.Phase = v1alpha1.RunFailed
	failed.Status.CompletionTime = &metav1.Time{Time: end}
	gen := &failed.Status.Nodes[0]
	gen.Phase = v1alpha1.NodeFailed
	gen.LastFailure = &v1alpha1.NodeFailure{Attempt: 1, ExitCode: 3, Reason: "Error", Time: metav1.NewTime(end)}
	genExited := uExited("gen", 1, 3, end)
	genExited.CreationTimestamp = gen1.CreationTimestamp
	r.traceRun(failed, podsOf(genExited, deleting(drop1, end)))
	r.traceRun(failed, podsOf(genExited))
	drop := attemptSpans(t, rec)["drop#1"]
	require.NotNil(t, drop)
	require.Equal(t, codes.Unset, drop.Status().Code)
	require.NotContains(t, spanAttrs(drop), names.TraceAttrErrorType)
	require.Equal(t, names.PhaseCancelled, spanAttrs(drop)[names.TraceAttrReason])
	require.False(t, drop.EndTime().Before(end.Add(-time.Second)), "not before the run's end: %s", drop.EndTime())
	require.False(t, drop.EndTime().After(now))
}

// TestTraceAttemptSpanClassified: an attempt without a recorded failure is
// an error only when its pod failed: one that succeeded, or that was
// stopped as its run ended, is not.
func TestTraceAttemptSpanClassified(t *testing.T) {
	tid, ok := tracing.RunTraceID(traceTestUID)
	require.True(t, ok)
	at := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	k := attemptKey{node: "mid", slot: -1, attempt: 1}
	seen := podSeen{created: at, finished: at.Add(time.Second)}
	running := runningRun("mid")
	running.UID = traceTestUID
	running.Status.Nodes[0].Phase, running.Status.Nodes[0].Attempt = v1alpha1.NodeRunning, 2
	ended := running.DeepCopy()
	ended.Status.Phase = v1alpha1.RunCancelled
	ended.Status.Nodes[0].Attempt = 1
	for _, tc := range []struct {
		name   string
		run    *v1alpha1.Run
		pod    *corev1.Pod
		failed bool
	}{
		{"succeeded", ended, uExited("mid", 1, 0, at), false},
		{"own exit, retried", running, uExited("mid", 1, 1, at), true},
		{"fatal", running, uExited("mid", 1, names.ExitFatal, at), true},
		{"stopped with the run", ended, stopped(deleting(uPod("mid", 1), at), at.Add(time.Second)), false},
		{"deleting with the run", ended, deleting(uPod("mid", 1), at), false},
		{"gone with the run", ended, nil, false},
	} {
		a, st := emittedSpan(t, func(tr trace.Tracer) {
			emitAttempt(tr, tid, tc.run, nil, k, seen, tc.pod, nil, at.Add(2*time.Second))
		})
		if tc.failed {
			require.Equal(t, codes.Error, st.Code, tc.name)
			require.Equal(t, history.FailureError, a[names.TraceAttrErrorType], tc.name)
			continue
		}
		require.Equal(t, codes.Unset, st.Code, tc.name)
		require.NotContains(t, a, names.TraceAttrErrorType, tc.name)
		require.NotContains(t, a, names.TraceAttrErrorMessage, tc.name)
	}
}
