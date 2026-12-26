package operator

import (
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/tracing"
)

// The operator's spans of a run's trace (internal/tracing): one per run,
// from status.startTime to status.completionTime, emitted once the run is
// terminal, and under it one per pod of a node attempt, from the pod's
// creation to the end of its node container (or, for a pod removed with
// its run, the run's completion), emitted once the pod has ended (not
// merely been asked to: a pod being deleted runs on through its grace
// period) and its ending is recorded in status. The
// coordinator's session spans hang under the attempt spans; both derive
// the ids alike, so nothing is stored or exchanged.
//
// Spans are emitted once per operator process: the memory of what was
// emitted, and of the pods seen (a pod deleted between two passes is gone
// when its ending is recorded), is lost with the process. After a restart
// a span may be emitted again, with the same ids, which is harmless; an
// attempt whose pod this process never saw has no span. A terminal Run
// first seen more than traceRestartAge after its completion emits
// nothing, so that a restart does not write again the spans of every
// retained Run. The memory of a run is held until the Run is gone: an attempt is forgotten once its span
// is emitted and its pod no longer listed, and the whole shrinks to a flag
// once the run's span and the spans of every pod seen are emitted.

// traceRestartAge is how long before this process first sees a terminal
// Run its completion may be for the Run's spans still to be emitted: an
// operator restarting does not write again the spans of every retained
// Run that ended long ago.
const traceRestartAge = 15 * time.Minute

// attemptKey names the pod of a node attempt; slot is -1 for a node that
// is not parallel.
type attemptKey struct {
	node          string
	slot, attempt int
}

// podSeen is what the passes saw of a pod: its creation and, once known,
// when it finished (its node container, else, for a pod that ended before
// its node container ran, its init container) and its deletion timestamp.
type podSeen struct {
	created, finished, deleted time.Time
}

// runTraces is the operator's memory of the spans of its runs.
type runTraces struct {
	mu   sync.Mutex
	runs map[types.NamespacedName]*runTrace
}

// runTrace is the memory of one run (of the UID uid).
type runTrace struct {
	uid     types.UID
	seen    map[attemptKey]podSeen
	emitted map[attemptKey]bool
	runDone bool // the run's span is emitted
	done    bool // runDone and every pod seen emitted: nothing more to do
}

// forget drops the memory of the run key: it is gone.
func (t *runTraces) forget(key types.NamespacedName) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.runs, key)
}

// traceRun emits the spans of run that its status now allows, from the
// pods a pass read (pods may be nil: none read). Without a tracer, or for a
// run whose UID is not a UUID, it does nothing.
func (r *RunReconciler) traceRun(run *v1alpha1.Run, pods map[string][]attemptPod) {
	tr := r.Cfg.Tracer
	if tr == nil {
		return
	}
	tid, ok := tracing.RunTraceID(string(run.UID))
	if !ok {
		return
	}
	t := &r.traces
	t.mu.Lock()
	defer t.mu.Unlock()
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}
	rt := t.runs[key]
	now := r.now()
	if rt == nil || rt.uid != run.UID {
		rt = &runTrace{uid: run.UID, seen: map[attemptKey]podSeen{}, emitted: map[attemptKey]bool{}}
		if t.runs == nil {
			t.runs = map[types.NamespacedName]*runTrace{}
		}
		t.runs[key] = rt
		if ct := run.Status.CompletionTime; terminal(run.Status.Phase) && ct != nil && now.Sub(ct.Time) > traceRestartAge {
			// First seen long after it ended: by a restarted operator,
			// whose previous life emitted its spans or could have.
			rt.runDone, rt.done, rt.seen, rt.emitted = true, true, nil, nil
		}
	}
	if rt.done {
		return
	}
	base := []attribute.KeyValue{
		attribute.String(names.TraceAttrNamespace, run.Namespace),
		attribute.String(names.TraceAttrPipeline, run.Spec.PipelineRef.Name),
		attribute.String(names.TraceAttrRun, run.Name),
	}
	present := map[attemptKey]*corev1.Pod{}
	for _, node := range sortedKeys(pods) {
		for _, p := range pods[node] {
			k, ok := keyOf(node, p)
			if !ok {
				continue
			}
			present[k] = p.pod
			rt.seen[k] = seenNow(rt.seen[k], p.pod)
		}
	}
	for k, seen := range rt.seen {
		if rt.emitted[k] || pods == nil {
			// A pass that read no pods does not know which have ended.
			continue
		}
		pod := present[k]
		if pod != nil && !podEnded(pod, now) {
			continue // still running
		}
		fail, recorded := endingOf(run.Status, k)
		if !recorded {
			continue
		}
		emitAttempt(tr, tid, run, base, k, seen, pod, fail, now)
		rt.emitted[k] = true
	}
	if pods != nil {
		// An attempt whose span is emitted and whose pod is no longer
		// listed is forgotten, so that a run that never ends holds no more
		// than its pods. Should a lagging listing show the pod again, its
		// span is emitted again with the same ids, which is harmless.
		for k := range rt.emitted {
			if present[k] == nil {
				delete(rt.emitted, k)
				delete(rt.seen, k)
			}
		}
	}
	if !rt.runDone && terminal(run.Status.Phase) {
		emitRun(tr, tid, run, base, now)
		rt.runDone = true
	}
	if rt.runDone && len(rt.emitted) == len(rt.seen) {
		rt.done, rt.seen, rt.emitted = true, nil, nil
	}
}

// keyOf is the attempt key of a node pod; false for a replica pod whose
// slot label is not canonical.
func keyOf(node string, p attemptPod) (attemptKey, bool) {
	slot, replica, ok := podSlot(p.pod)
	switch {
	case !ok:
		return attemptKey{}, false
	case !replica:
		slot = -1
	}
	return attemptKey{node: node, slot: slot, attempt: p.attempt}, true
}

// podEnded reports whether the attempt of pod has ended: the pod is
// terminal, or its node container has terminated, or it is stuck
// terminating (as Classify judges it: on a node that is gone). A pod with
// a deletion timestamp whose node container still runs has not ended.
func podEnded(pod *corev1.Pod, now time.Time) bool {
	if finished(pod) || terminated(nodeStatus(pod)) != nil {
		return true
	}
	dt := pod.DeletionTimestamp
	return dt != nil && now.Sub(dt.Time) > stuckTerminating
}

// seenNow is s updated with what pod shows now. Its finish is its node
// container's; an init container's finish is the pod's end only once the
// pod is terminal (it never reached its node container), never while the
// node container runs.
func seenNow(s podSeen, pod *corev1.Pod) podSeen {
	s.created = pod.CreationTimestamp.Time
	node := nodeStatus(pod)
	if terminated(node) != nil || finished(pod) {
		if t := finishedAt(pod, node); !t.IsZero() {
			s.finished = t
		}
	}
	if dt := pod.DeletionTimestamp; dt != nil && s.deleted.IsZero() {
		s.deleted = dt.Time
	}
	return s
}

// endingOf reports whether the ending of the attempt k is recorded in st,
// and its recorded failure, if that is the one recorded. An ending is
// recorded when status holds the attempt's failure, a newer attempt of its
// node (or slot), the node's end, or the run's.
func endingOf(st v1alpha1.RunStatus, k attemptKey) (*v1alpha1.NodeFailure, bool) {
	recorded := terminal(st.Phase)
	ns := nodeOf(st, k.node)
	if ns == nil {
		return nil, recorded
	}
	recorded = recorded || ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed
	last, newest := ns.LastFailure, int(ns.Attempt)
	if k.slot >= 0 {
		if k.slot >= len(ns.Slots) {
			return nil, recorded
		}
		s := &ns.Slots[k.slot]
		last, newest = s.LastFailure, int(s.Attempt)
	}
	if last != nil && int(last.Attempt) == k.attempt {
		return last, true
	}
	return nil, recorded || k.attempt < newest
}

// emitAttempt emits the span of the attempt k: its exit code, reason and
// whether it counted come from its recorded failure, else from its pod as
// Classify judges it, else it is a pod gone. It failed when a failure is
// recorded, or Classify's verdict is one (Permanent, or Restart for an
// ending of its own); an attempt that succeeded, still runs, was
// superseded, or was stopped because its run ended (cancelledWithRun) did
// not, and has no error status. A failed attempt's error type is oom when
// its reason is OOMKilled, else error; its error message is the failure's
// message, else its reason.
func emitAttempt(tr trace.Tracer, tid trace.TraceID, run *v1alpha1.Run, base []attribute.KeyValue, k attemptKey,
	seen podSeen, pod *corev1.Pod, fail *v1alpha1.NodeFailure, now time.Time) {
	var (
		exitCode  int32
		reason    string
		message   string
		counted   bool
		failed    bool
		cancelled bool
	)
	switch {
	case fail != nil:
		exitCode, reason, message, counted, failed = fail.ExitCode, fail.Reason, fail.Message, fail.Counted, true
	default:
		// No pull deadline: a pull given up on has its failure recorded.
		v := Classify(pod, k.attempt, k.attempt, now, time.Time{})
		exitCode, reason, message, counted = v.ExitCode, v.Reason, v.Message, v.Counted
		switch {
		case cancelledWithRun(run.Status, k, v):
			cancelled, counted, reason, message = true, false, names.PhaseCancelled, ""
		case v.Outcome == Permanent || v.Outcome == Restart:
			failed = true
		}
	}
	errType := history.FailureError
	if reason == reasonOOMKilled {
		errType = history.FailureOOM
	}
	if message == "" {
		message = reason
	}
	end := seen.finished
	switch {
	case !end.IsZero():
	case cancelled && run.Status.CompletionTime != nil:
		// Removed with its run before a pass saw it stop.
		end = run.Status.CompletionTime.Time
	case !seen.deleted.IsZero():
		end = seen.deleted
	case fail != nil:
		end = fail.Time.Time
	default:
		end = now
	}
	// The API server's clock (creation) and the operator's (a failure's
	// time) may disagree: a span never ends before it starts.
	end = maxTime(end, seen.created)
	uid := string(run.UID)
	tracing.Emit(tr, tracing.Span{
		Trace: tid, ID: tracing.AttemptSpanID(uid, k.node, k.slot, k.attempt), Parent: tracing.RunSpanID(uid),
		Name: names.SpanNodeAttempt, Start: seen.created, End: end,
		Failed: failed, ErrType: errType, ErrMessage: message,
		Attrs: append(append([]attribute.KeyValue(nil), base...),
			attribute.String(names.TraceAttrNode, k.node),
			attribute.Int(names.TraceAttrSlot, k.slot),
			attribute.Int(names.TraceAttrAttempt, k.attempt),
			attribute.Int(names.TraceAttrExitCode, int(exitCode)),
			attribute.String(names.TraceAttrReason, reason),
			attribute.Bool(names.TraceAttrCounted, counted)),
	})
}

// cancelledWithRun reports whether the attempt k, without a recorded
// failure, was stopped because its run ended: the run is terminal, k is the
// newest attempt of its node (or slot), and its pod did not end on its own
// before it was deleted: it still runs or is stuck terminating, was
// deleted, is gone, or its shim stopped on being told to (91).
func cancelledWithRun(st v1alpha1.RunStatus, k attemptKey, v Verdict) bool {
	if !terminal(st.Phase) {
		return false
	}
	ns := nodeOf(st, k.node)
	if ns == nil {
		return false
	}
	newest := int(ns.Attempt)
	if k.slot >= 0 {
		if k.slot >= len(ns.Slots) {
			return false
		}
		newest = int(ns.Slots[k.slot].Attempt)
	}
	if k.attempt < newest {
		return false
	}
	switch v.Outcome {
	case Running:
		return true
	case Restart:
		return v.Cause == RestartStop || v.Reason == ReasonPodDeleted || v.Reason == ReasonPodGone ||
			v.Reason == ReasonPodStuckTerminating
	}
	return false
}

// emitRun emits the span of the terminal run. A failed run's error type is
// its failure class (history.FailureClass), its error message the run's
// message; a cancelled run did not fail.
func emitRun(tr trace.Tracer, tid trace.TraceID, run *v1alpha1.Run, base []attribute.KeyValue, now time.Time) {
	st := run.Status
	start, end := run.CreationTimestamp.Time, now
	if st.StartTime != nil {
		start = st.StartTime.Time
	}
	if st.CompletionTime != nil {
		end = st.CompletionTime.Time
	}
	class, _ := history.FailureClass(run)
	uid := string(run.UID)
	tracing.Emit(tr, tracing.Span{
		Trace: tid, ID: tracing.RunSpanID(uid), Name: names.SpanRun, Start: start, End: end,
		Failed: st.Phase == v1alpha1.RunFailed, ErrType: class, ErrMessage: st.Message,
		Attrs: append(append([]attribute.KeyValue(nil), base...),
			attribute.String(names.TraceAttrPhase, string(st.Phase)),
			attribute.String(names.TraceAttrMessage, st.Message)),
	})
}

func maxTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}
