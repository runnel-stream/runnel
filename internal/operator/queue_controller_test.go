package operator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

func dur(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }

func maxConcurrent(n int32) func(*v1alpha1.QueueSpec) {
	return func(s *v1alpha1.QueueSpec) { s.MaxConcurrent = ptr(n) }
}

func maxAttempts(n int32) func(*v1alpha1.QueueSpec) {
	return func(s *v1alpha1.QueueSpec) { s.MaxAttempts = ptr(n) }
}

func retryBackoff(lo, hi time.Duration) func(*v1alpha1.QueueSpec) {
	return func(s *v1alpha1.QueueSpec) { s.RetryBackoff = &v1alpha1.RetryBackoff{Min: dur(lo), Max: dur(hi)} }
}

// settled waits n poll intervals, for tests that check that nothing
// happens.
func settled(n int) { time.Sleep(time.Duration(n) * queuePoll) }

// updateQueue changes the Queue's spec with retries on conflict and
// returns its new generation.
func (e *queueEnv) updateQueue(name string, change func(*v1alpha1.QueueSpec)) int64 {
	e.t.Helper()
	var gen int64
	require.Eventually(e.t, func() bool {
		q := e.getQueue(name)
		change(&q.Spec)
		if err := e.c.Update(e.ctx, q); err != nil {
			return false
		}
		gen = q.Generation
		return true
	}, waitTimeout, waitTick)
	return gen
}

// waitObserved waits until the dispatcher has written the Ready condition
// for generation gen: the dispatcher's cache holds that spec.
func (e *queueEnv) waitObserved(name string, gen int64) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		c := meta.FindStatusCondition(e.getQueue(name).Status.Conditions, v1alpha1.ConditionReady)
		return c != nil && c.ObservedGeneration >= gen
	}, waitTimeout, waitTick)
}

// waitReleased waits until the Run no longer carries the dispatcher's
// finalizer.
func (e *queueEnv) waitReleased(name string) *v1alpha1.Run {
	e.t.Helper()
	return e.waitRun(name, "the finalizer removed", func(r *v1alpha1.Run) bool {
		return !controllerutil.ContainsFinalizer(r, names.QueueFinalizer)
	})
}

// eventsWith returns the Events that contain every one of parts.
func (e *queueEnv) eventsWith(parts ...string) []string {
	var out []string
	for _, ev := range e.events.List() {
		all := true
		for _, p := range parts {
			all = all && strings.Contains(ev, p)
		}
		if all {
			out = append(out, ev)
		}
	}
	return out
}

func endedEvents(v queue.View) int {
	n := 0
	for _, ev := range v.Events {
		if ev.Kind == queue.EventEnded {
			n++
		}
	}
	return n
}

func TestQueueStartsARunPerItem(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("videos", maxConcurrent(2), func(s *v1alpha1.QueueSpec) { s.MaxRestarts = ptr(int32(5)) })
	params := []string{`{"link":"https://a","start":30}`, `{"link":"https://b"}`, `{}`}
	ids := e.push(q, item("a", params[0]), item("b", params[1]), item("c", params[2]))
	byID := map[string]string{}
	for i, id := range ids {
		byID[id] = params[i]
	}

	runs := e.waitRunCount(q, 2)
	settled(10)
	require.Len(t, e.queueRuns(q), 2, "never more than maxConcurrent")
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
	for _, run := range runs {
		id := run.Labels[names.LabelQueueItem]
		v := e.view(q, id)
		require.Equal(t, queue.StateRunning, v.State)
		require.Equal(t, queue.RunName(q.Name, id, 1), run.Name)
		require.Equal(t, map[string]string{names.LabelQueue: q.Name, names.LabelQueueUID: string(q.UID), names.LabelQueueItem: id,
			names.StartedViaLabel: names.StartedViaQueue}, run.Labels)
		require.Equal(t, "1", run.Annotations[names.AnnotationQueueAttempt])
		require.Equal(t, "1", run.Annotations[names.AnnotationQueueTry])
		require.Equal(t, v.Item.Life, run.Annotations[names.AnnotationQueueLife])
		owner := metav1.GetControllerOf(&run)
		require.NotNil(t, owner)
		require.Equal(t, "Queue", owner.Kind)
		require.Equal(t, q.UID, owner.UID)
		require.Equal(t, []string{names.QueueFinalizer}, run.Finalizers)
		require.Equal(t, pipelineName, run.Spec.PipelineRef.Name)
		require.Equal(t, int32(5), *run.Spec.MaxRestarts)
		require.NotNil(t, run.Spec.Params)
		require.JSONEq(t, byID[id], string(run.Spec.Params.Raw))
	}
	require.Contains(t, e.getQueue(q.Name).Finalizers, names.QueueFinalizer)

	e.endRun(runs[0].Name, v1alpha1.RunSucceeded, "", false)
	all := e.waitRunCount(q, 3)
	started := map[string]bool{}
	for _, run := range all {
		started[run.Labels[names.LabelQueueItem]] = true
	}
	require.Len(t, started, 3, "the third item got its run")
}

func TestRunSucceededMakesItemDone(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("k", `{"x":1}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)

	e.endRun(name, v1alpha1.RunSucceeded, "all good", false)
	v := e.waitItem(q, id, queue.StateDone)
	require.Equal(t, "all good", v.Message)
	released := e.waitReleased(name)
	require.Equal(t, string(queue.StateDone), released.Annotations[names.AnnotationQueueItemState], "the final mark")
	fs := e.queues.Finishes()
	require.Len(t, fs, 1)
	require.Equal(t, queue.Finish{ID: id, Life: v.Item.Life, Attempt: 1, Outcome: queue.OutcomeSucceeded, Message: "all good",
		Final: true, Keep: 720 * time.Hour}, fs[0])
}

func TestRunFailedIsRetriedAfterBackoff(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(time.Second, 10*time.Second))
	id := e.push(q, item("k", `{}`))[0]
	first := queue.RunName(q.Name, id, 1)
	e.waitExists(first)

	ended := time.Now()
	e.endRun(first, v1alpha1.RunFailed, "node a failed: exit status 1", false)
	v := e.waitItem(q, id, queue.StateRetrying)
	require.Equal(t, "node a failed: exit status 1", v.Message)
	retried := e.waitReleased(first)
	require.NotContains(t, retried.Annotations, names.AnnotationQueueItemState, "a retried attempt has no final mark")
	fs := e.queues.Finishes()
	require.Len(t, fs, 1)
	require.False(t, fs[0].Final)
	require.Equal(t, time.Second, fs[0].RetryAfter)

	second := e.waitExists(queue.RunName(q.Name, id, 2))
	require.GreaterOrEqual(t, time.Since(ended), time.Second, "attempt 2 started before the backoff")
	require.Equal(t, "2", second.Annotations[names.AnnotationQueueAttempt])
	require.Equal(t, "2", second.Annotations[names.AnnotationQueueTry])
	require.Equal(t, v.Item.Life, second.Annotations[names.AnnotationQueueLife])
	require.Equal(t, queue.StateRunning, e.view(q, id).State)
}

func TestAttemptsUsedUpSetsItemAside(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxAttempts(2), retryBackoff(100*time.Millisecond, 100*time.Millisecond))
	id := e.push(q, item("k", `{}`))[0]

	e.waitExists(queue.RunName(q.Name, id, 1))
	e.endRun(queue.RunName(q.Name, id, 1), v1alpha1.RunFailed, "first", false)
	e.waitExists(queue.RunName(q.Name, id, 2))
	e.endRun(queue.RunName(q.Name, id, 2), v1alpha1.RunFailed, "node a failed: no face found", false)

	v := e.waitItem(q, id, queue.StateFailed)
	require.Equal(t, "node a failed: no face found", v.Message)
	last := e.waitReleased(queue.RunName(q.Name, id, 2))
	require.Equal(t, string(queue.StateFailed), last.Annotations[names.AnnotationQueueItemState], "the final mark")
	require.NotContains(t, e.getRun(queue.RunName(q.Name, id, 1)).Annotations, names.AnnotationQueueItemState)
	settled(10)
	require.Len(t, e.queueRuns(q), 2, "no third attempt")
}

func TestStartFailureIsNotRetried(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	id := e.push(q, item("k", `{"bad":true}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)

	e.endRun(name, v1alpha1.RunFailed, "params: unknown parameter bad", true)
	v := e.waitItem(q, id, queue.StateFailed)
	require.Equal(t, "params: unknown parameter bad", v.Message)
	released := e.waitReleased(name)
	require.Equal(t, string(queue.StateFailed), released.Annotations[names.AnnotationQueueItemState], "the final mark")
	settled(10)
	require.Len(t, e.queueRuns(q), 1)
	fs := e.queues.Finishes()
	require.Len(t, fs, 1)
	require.Equal(t, queue.OutcomeStartFailed, fs[0].Outcome)
	require.True(t, fs[0].Final)
}

func TestPersonCancelSetsAside(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)

	e.endRun(name, v1alpha1.RunCancelled, "cancelled", false)
	v := e.waitItem(q, id, queue.StateFailed)
	require.Equal(t, msgRunCancelled, v.Message)
	settled(10)
	require.Len(t, e.queueRuns(q), 1)
	require.Equal(t, queue.OutcomeCancelled, e.queues.Finishes()[0].Outcome)
}

func TestRunDeletedByAPersonSetsAside(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	run := e.waitExists(name)

	require.NoError(t, e.c.Delete(e.ctx, run))
	e.waitGone(name)
	v := e.waitItem(q, id, queue.StateFailed)
	require.Equal(t, msgRunDeleted, v.Message)
	require.Equal(t, queue.OutcomeDeleted, e.queues.Finishes()[0].Outcome)
	settled(10)
	require.Empty(t, e.queueRuns(q))
}

func TestQueueWithoutPipelineWaits(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonNoPipeline)
	require.Contains(t, c.Message, "pipeline p not found")
	settled(5)
	require.Zero(t, e.queues.Calls(callLease))
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)

	e.createPipeline(inlineSpec())
	e.waitExists(queue.RunName(q.Name, id, 1))
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

func TestInvalidPipelineStopsDispatch(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	p := e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	e.push(q, item("a", `{}`), item("b", `{}`))
	runs := e.waitRunCount(q, 1)

	// An edge to a node that does not exist.
	require.Eventually(t, func() bool {
		var cur v1alpha1.Pipeline
		require.NoError(t, e.c.Get(e.ctx, client.ObjectKeyFromObject(p), &cur))
		cur.Spec.Edges = append(cur.Spec.Edges, v1alpha1.Edge{From: "src", Port: "output", To: "nowhere"})
		return e.c.Update(e.ctx, &cur) == nil
	}, waitTimeout, waitTick)
	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonPipelineInvalid)
	require.Contains(t, c.Message, "pipeline p is invalid")

	// The running attempt is still reported; no other starts.
	e.endRun(runs[0].Name, v1alpha1.RunSucceeded, "", false)
	e.waitItem(q, runs[0].Labels[names.LabelQueueItem], queue.StateDone)
	leases := e.queues.Calls(callLease)
	settled(10)
	require.Len(t, e.queueRuns(q), 1)
	require.Equal(t, leases, e.queues.Calls(callLease))

	require.Eventually(t, func() bool {
		var cur v1alpha1.Pipeline
		require.NoError(t, e.c.Get(e.ctx, client.ObjectKeyFromObject(p), &cur))
		cur.Spec = inlineSpec()
		return e.c.Update(e.ctx, &cur) == nil
	}, waitTimeout, waitTick)
	e.waitRunCount(q, 2)
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

func TestUnenrolledNamespaceNotReady(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, false, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	e.push(q, item("k", `{}`))

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonNotEnrolled)
	require.Contains(t, c.Message, "is not enrolled")
	settled(5)
	require.Zero(t, e.queues.Calls(callLease))
	require.Empty(t, e.queueRuns(q))
}

func TestNoRightToCreateRunsSaysSo(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, func(c client.Client) client.Client {
		return &runCreateFailer{Client: c, err: forbidRuns, n: -1}
	})
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	e.push(q, item("k", `{}`))

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonNoAccess)
	require.Equal(t, "the operator may not create Runs in namespace "+e.ns+": apply deploy/project again"+consoleHint, c.Message)
	require.Empty(t, e.queueRuns(q))
}

func TestCoordinatorDownNotReadyNothingFails(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	e.queues.FailNext(callLease, 1<<30)
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	e.waitReady(q.Name, metav1.ConditionFalse, reasonCoordinatorUnavailable)
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= 3 }, waitTimeout, waitTick, "the lease is retried at the poll interval")
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)
	require.Empty(t, e.queueRuns(q))

	e.queues.FailNext(callLease, -(1 << 30))
	e.waitExists(queue.RunName(q.Name, id, 1))
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

func TestMaxConcurrentZeroPauses(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(0))
	id := e.push(q, item("k", `{}`))[0]

	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
	settled(10)
	require.Zero(t, e.queues.Calls(callLease))
	require.Empty(t, e.queueRuns(q))
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)

	e.updateQueue(q.Name, func(s *v1alpha1.QueueSpec) { s.MaxConcurrent = ptr(int32(1)) })
	e.waitExists(queue.RunName(q.Name, id, 1))
}

func TestSpecChangeAppliesToNextAttempt(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxAttempts(1), retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	id := e.push(q, item("k", `{}`))[0]
	first := e.waitExists(queue.RunName(q.Name, id, 1))
	require.Equal(t, int32(3), *first.Spec.MaxRestarts)

	gen := e.updateQueue(q.Name, func(s *v1alpha1.QueueSpec) {
		s.MaxAttempts = ptr(int32(2))
		s.MaxRestarts = ptr(int32(7))
	})
	e.waitObserved(q.Name, gen)
	e.endRun(first.Name, v1alpha1.RunFailed, "boom", false)

	second := e.waitExists(queue.RunName(q.Name, id, 2))
	require.Equal(t, int32(7), *second.Spec.MaxRestarts)
	require.Equal(t, int32(3), *e.getRun(first.Name).Spec.MaxRestarts, "a Run keeps what it was created with")
}

func TestQueueDeletionRemovesRunsAndFinalizers(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(2))
	e.push(q, item("a", `{}`), item("b", `{}`))
	runs := e.waitRunCount(q, 2)
	e.endRun(runs[0].Name, v1alpha1.RunSucceeded, "", false)
	e.waitReleased(runs[0].Name)
	require.Contains(t, e.getQueue(q.Name).Finalizers, names.QueueFinalizer)

	require.NoError(t, e.c.Delete(e.ctx, e.getQueue(q.Name)))
	require.Eventually(t, func() bool {
		var cur v1alpha1.Queue
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(q.Name), &cur))
	}, waitTimeout, waitTick, "the Queue is gone")
	for _, run := range runs {
		e.waitGone(run.Name)
	}
	require.Len(t, e.queues.Finishes(), 1, "the running attempt is not reported")
}

func TestFinishRepeatedAfterCrash(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)

	// Five reports reach the store and lose their answers; the sixth is
	// answered.
	e.queues.DropAnswer(callFinish, 5)
	e.endRun(name, v1alpha1.RunSucceeded, "", false)
	e.waitItem(q, id, queue.StateDone)
	require.Contains(t, e.getRun(name).Finalizers, names.QueueFinalizer, "an unanswered report keeps the finalizer")

	e.waitReleased(name)
	require.Equal(t, 6, e.queues.Calls(callFinish))
	require.Equal(t, 1, endedEvents(e.view(q, id)), "the item ended once")
	settled(5)
	require.Len(t, e.queueRuns(q), 1)
}

// handMadeRun creates a Run of q by hand: the queue's labels for item id,
// owned by q, with the given annotations and finalizers, ended with phase.
func (e *queueEnv) handMadeRun(q *v1alpha1.Queue, name, id string, annotations map[string]string, finalizers []string, phase v1alpha1.RunPhase) {
	e.t.Helper()
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns,
			Labels:          map[string]string{names.LabelQueue: q.Name, names.LabelQueueUID: string(q.UID), names.LabelQueueItem: id},
			Annotations:     annotations,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(q, v1alpha1.GroupVersion.WithKind("Queue"))},
			Finalizers:      finalizers,
		},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}},
	}
	require.NoError(e.t, e.c.Create(e.ctx, run))
	if phase != "" {
		e.endRun(name, phase, "leftover", false)
	}
}

func TestLeftoverRunOfAnotherLifeIsReplaced(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(0))
	id := e.push(q, item("k", `{"n":2}`))[0]
	life := e.view(q, id).Item.Life
	old := "0123456789abcdef"
	require.NotEqual(t, life, old)

	// The Run of attempt 1 of an earlier life of the same key, kept
	// longer than the item's record.
	name := queue.RunName(q.Name, id, 1)
	e.handMadeRun(q, name, id, map[string]string{names.AnnotationQueueAttempt: "1", names.AnnotationQueueTry: "1",
		names.AnnotationQueueLife: old}, []string{names.QueueFinalizer}, v1alpha1.RunSucceeded)
	e.waitReleased(name)
	require.NotEmpty(t, e.eventsWith("Warning", eventNothingToReport, name))
	require.Empty(t, e.queues.Finishes(), "nothing recorded for the other life")

	e.updateQueue(q.Name, func(s *v1alpha1.QueueSpec) { s.MaxConcurrent = ptr(int32(1)) })
	run := e.waitRun(name, "the run of the new life", func(r *v1alpha1.Run) bool {
		return r.Annotations[names.AnnotationQueueLife] == life
	})
	require.Empty(t, run.Status.Phase)
	require.Contains(t, run.Finalizers, names.QueueFinalizer)
	require.JSONEq(t, `{"n":2}`, string(run.Spec.Params.Raw))

	e.endRun(name, v1alpha1.RunSucceeded, "", false)
	e.waitItem(q, id, queue.StateDone)
}

func TestFinishAnsweredNoItemReleasesRun(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := queue.RandomID()
	name := queue.RunName(q.Name, id, 1)
	e.handMadeRun(q, name, id, map[string]string{names.AnnotationQueueAttempt: "1", names.AnnotationQueueTry: "1",
		names.AnnotationQueueLife: queue.RandomLife()}, []string{names.QueueFinalizer}, v1alpha1.RunFailed)

	run := e.waitReleased(name)
	require.Len(t, e.eventsWith("Warning", eventNothingToReport, name), 1)
	require.Empty(t, e.queues.Finishes())
	require.Eventually(t, func() bool { return !e.r.warnedAbout(run.UID) }, waitTimeout, waitTick,
		"nothing is remembered about a Run released for good")
	settled(5)
	e.getRun(name) // released, not deleted
	require.Len(t, e.eventsWith("Warning", eventNothingToReport, name), 1)
}

func TestRunWithoutLifeIsNeverReported(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := queue.RandomID()
	noLife := map[string]string{names.AnnotationQueueAttempt: "1", names.AnnotationQueueTry: "1"}
	held := queue.RunName(q.Name, id, 1)
	free := queue.RunName(q.Name, id, 2)
	e.handMadeRun(q, held, id, noLife, []string{names.QueueFinalizer}, v1alpha1.RunSucceeded)
	e.handMadeRun(q, free, id, map[string]string{names.AnnotationQueueAttempt: "2", names.AnnotationQueueTry: "2",
		names.AnnotationQueueLife: "NOT-A-LIFE"}, nil, v1alpha1.RunSucceeded)

	e.waitReleased(held)
	require.Eventually(t, func() bool { return len(e.eventsWith("Warning", eventRunNotReported, free)) == 1 }, waitTimeout, waitTick)
	settled(10)
	require.Len(t, e.eventsWith("Warning", eventRunNotReported, held), 1, "warned once")
	require.Len(t, e.eventsWith("Warning", eventRunNotReported, free), 1, "warned once")
	require.Zero(t, e.queues.Calls(callFinish))
	e.getRun(held)
	gone := e.getRun(free)
	require.True(t, e.r.warnedAbout(gone.UID), "a hand-made Run is remembered while it exists")

	// Once it is gone, nothing is remembered about it.
	require.NoError(t, e.c.Delete(e.ctx, gone))
	e.waitGone(free)
	require.Eventually(t, func() bool { return !e.r.warnedAbout(gone.UID) }, waitTimeout, waitTick)
}

// A leased attempt whose Run create fails stays in flight in the store
// with no Run, and the next lease does not return it again; recovery (the
// failed create makes the next pass read the attempts in flight) creates
// its Run, for the same attempt.
func TestCreateFailureAfterLeaseIsRecovered(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, func(c client.Client) client.Client {
		return &runCreateFailer{Client: c, err: func() error { return apierrors.NewInternalError(errAnswerLost) }, n: 1}
	})
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	run := e.waitExists(queue.RunName(q.Name, id, 1))
	require.Equal(t, "1", run.Annotations[names.AnnotationQueueAttempt])
	require.Len(t, e.queues.Leased(), 1, "the attempt is not leased again")
	v := e.view(q, id)
	require.Equal(t, queue.StateRunning, v.State)
	require.Equal(t, 1, v.Attempt)
	require.Equal(t, v.Item.Life, run.Annotations[names.AnnotationQueueLife])
	require.GreaterOrEqual(t, e.queues.Calls(callRunning), 2, "the first pass and the one after the failure")
}

// A report answered ErrQueueChanged releases and deletes the Run only when
// an uncached read confirms that its Queue is gone; while the coordinator
// merely lags behind a Queue it has not seen, the Run keeps its finalizer.
func TestFinishQueueChangedDeletesRunOfGoneQueue(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	qe := &queueEnv{testEnv: e, queues: newFakeQueues(t)}
	r := &QueueReconciler{Client: &runDeleteFailer{Client: e.c, n: 1}, Queues: qe.queues, Recorder: e.events}
	q1 := qe.createQueue("q")
	id := qe.push(q1, item("k", `{}`))[0]
	ans, err := qe.queues.Lease(e.ctx, e.ns, q1.Name, string(q1.UID), 1, 1)
	require.NoError(t, err)
	require.Len(t, ans.Leased, 1)
	run := queueRun(q1, ans.Leased[0])
	require.NoError(t, e.c.Create(e.ctx, run))
	qe.endRun(run.Name, v1alpha1.RunSucceeded, "", false)

	// The coordinator sees another UID, but the Queue is the same: its
	// view lags. Nothing is released.
	qe.queues.See(e.ns, q1.Name, "another-uid")
	still, err := r.settle(e.ctx, q1, settingsOf(q1), e.getRun(run.Name))
	require.Error(t, err)
	require.True(t, still)
	require.Contains(t, e.getRun(run.Name).Finalizers, names.QueueFinalizer)

	// The Queue is deleted and made again under the same name (no garbage
	// collector runs here, so the old Run stays).
	require.NoError(t, e.c.Delete(e.ctx, q1))
	require.Eventually(t, func() bool {
		var cur v1alpha1.Queue
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(q1.Name), &cur))
	}, waitTimeout, waitTick)
	q2 := qe.createQueue("q")
	qe.queues.See(e.ns, q2.Name, string(q2.UID))
	// The first delete fails: the Run keeps its finalizer, and the report
	// is repeated.
	still, err = r.settle(e.ctx, q1, settingsOf(q1), e.getRun(run.Name))
	require.Error(t, err)
	require.True(t, still)
	require.Contains(t, e.getRun(run.Name).Finalizers, names.QueueFinalizer)
	require.Nil(t, e.getRun(run.Name).DeletionTimestamp)
	still, err = r.settle(e.ctx, q1, settingsOf(q1), e.getRun(run.Name))
	require.NoError(t, err)
	require.False(t, still)
	qe.waitGone(run.Name)
	require.Equal(t, queue.StateRunning, qe.view(q1, id).State, "nothing was recorded for the old Queue")
}

// A Run whose name is not the name of the attempt its annotations claim
// (here: the attempt annotation was changed) is never reported.
func TestTamperedRunIsNeverReported(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)
	require.Eventually(t, func() bool {
		run := e.getRun(name)
		run.Annotations[names.AnnotationQueueAttempt] = "5"
		return e.c.Update(e.ctx, run) == nil
	}, waitTimeout, waitTick)
	e.endRun(name, v1alpha1.RunSucceeded, "", false)

	e.waitReleased(name)
	require.Eventually(t, func() bool { return len(e.eventsWith("Warning", eventRunNotReported, name)) == 1 }, waitTimeout, waitTick)
	settled(10)
	require.Len(t, e.eventsWith("Warning", eventRunNotReported, name), 1)
	require.Zero(t, e.queues.Calls(callFinish))
	require.Equal(t, queue.StateRunning, e.view(q, id).State)
	e.getRun(name)
}

func TestLeaseAnsweredNoQueueWaits(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	e.queues.Unknown(e.ns, "q", true)
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonCoordinatorUnavailable)
	require.Contains(t, c.Message, "does not know this queue yet")
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= 3 }, waitTimeout, waitTick)
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)
	require.Empty(t, e.queueRuns(q))

	e.queues.Unknown(e.ns, "q", false)
	e.waitExists(queue.RunName(q.Name, id, 1))
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

// A coordinator older than queues answers the dispatch routes with a plain
// 404: the Queue's Ready message says to upgrade it, and nothing fails.
func TestLeaseNotServedSaysUpgrade(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	e.queues.NotServed(true)
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonCoordinatorUnavailable)
	require.Equal(t, "the coordinator does not serve queues: upgrade it", c.Message)
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)
	require.Empty(t, e.queueRuns(q))

	e.queues.NotServed(false)
	e.waitExists(queue.RunName(q.Name, id, 1))
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

func TestLeaseAnsweredQueueChangedWaits(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	e.queues.See(e.ns, "q", "an-older-uid")
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	c := e.waitReady(q.Name, metav1.ConditionFalse, reasonCoordinatorUnavailable)
	require.Contains(t, c.Message, "sees another Queue")
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= 3 }, waitTimeout, waitTick)
	require.Equal(t, queue.StateWaiting, e.view(q, id).State)
	require.Empty(t, e.queueRuns(q))

	e.queues.See(e.ns, "q", string(q.UID))
	e.waitExists(queue.RunName(q.Name, id, 1))
	e.waitReady(q.Name, metav1.ConditionTrue, reasonQueueReady)
}

// The leftover Run of another life still holds the finalizer when the
// lease names its attempt: it ends between step 4 (which saw it running)
// and the lease. The create meets it; it is reported (nothing to report),
// released, deleted and replaced in the same pass.
func TestLeftoverEndingAtLeaseIsReportedAndReplaced(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(0))
	id := e.push(q, item("k", `{}`))[0]
	life := e.view(q, id).Item.Life
	name := queue.RunName(q.Name, id, 1)
	e.handMadeRun(q, name, id, map[string]string{names.AnnotationQueueAttempt: "1", names.AnnotationQueueTry: "1",
		names.AnnotationQueueLife: "0123456789abcdef"}, []string{names.QueueFinalizer}, "")

	var once sync.Once
	hookErr := make(chan error, 1)
	e.queues.OnLease(func() {
		once.Do(func() {
			var err error
			for range 100 {
				var run v1alpha1.Run
				if err = e.c.Get(e.ctx, e.key(name), &run); err != nil {
					break
				}
				now := metav1.Now()
				run.Status.Phase, run.Status.CompletionTime = v1alpha1.RunSucceeded, &now
				if err = e.c.Status().Update(e.ctx, &run); !apierrors.IsConflict(err) {
					break
				}
			}
			hookErr <- err
		})
	})
	// Two slots: the leftover, running, holds one at step 4.
	e.updateQueue(q.Name, func(s *v1alpha1.QueueSpec) { s.MaxConcurrent = ptr(int32(2)) })

	require.NoError(t, <-hookErr)
	run := e.waitRun(name, "the run of the new life", func(r *v1alpha1.Run) bool {
		return r.Annotations[names.AnnotationQueueLife] == life
	})
	require.Empty(t, run.Status.Phase)
	require.Len(t, e.eventsWith("Warning", eventNothingToReport, name), 1)
	require.Equal(t, 1, e.queues.Calls(callFinish), "the leftover was reported once")
	require.Empty(t, e.queues.Finishes(), "and nothing was recorded")
}

// A Queue deleted with its finalizer forced off and made again under the
// same name: the old UID's Runs are released and deleted; the new UID's are
// untouched; a hand-made Run with the finalizer and the name label but no
// UID label is released, warned about once, and kept.
func TestStrayRunsOfAGoneQueue(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q1 := e.createQueue("q", maxConcurrent(2))
	e.push(q1, item("a", `{}`), item("b", `{}`))
	old := e.waitRunCount(q1, 2)

	// The precondition makes sure the Queue is deleted without the
	// finalizer the dispatcher adds back.
	require.Eventually(t, func() bool {
		cur := &v1alpha1.Queue{}
		if err := e.c.Get(e.ctx, e.key("q"), cur); err != nil {
			return apierrors.IsNotFound(err)
		}
		cur.Finalizers = nil
		if e.c.Update(e.ctx, cur) != nil {
			return false
		}
		err := e.c.Delete(e.ctx, cur, client.Preconditions{ResourceVersion: &cur.ResourceVersion})
		return err == nil || apierrors.IsNotFound(err)
	}, waitTimeout, waitTick)
	require.Eventually(t, func() bool {
		var cur v1alpha1.Queue
		return apierrors.IsNotFound(e.c.Get(e.ctx, e.key("q"), &cur))
	}, waitTimeout, waitTick)

	hand := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "q-by-hand", Namespace: e.ns,
			Labels: map[string]string{names.LabelQueue: "q"}, Finalizers: []string{names.QueueFinalizer}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}},
	}
	require.NoError(t, e.c.Create(e.ctx, hand))
	// The old Queue's UID, but a controller reference naming another queue:
	// hand-made, never deleted.
	misnamed := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "q-misnamed", Namespace: e.ns,
			Labels:     map[string]string{names.LabelQueue: "q", names.LabelQueueUID: string(q1.UID)},
			Finalizers: []string{names.QueueFinalizer},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Queue",
				Name: "other", UID: q1.UID, Controller: ptr(true)}}},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}},
	}
	require.NoError(t, e.c.Create(e.ctx, misnamed))

	q2 := e.createQueue("q")
	id := e.push(q2, item("c", `{}`))[0]
	fresh := queue.RunName(q2.Name, id, 1)
	e.waitExists(fresh)

	for _, run := range old {
		e.waitGone(run.Name)
	}
	e.waitReleased(hand.Name)
	e.waitReleased(misnamed.Name)
	settled(10)
	require.Len(t, e.eventsWith("Warning", eventRunNotReported, hand.Name), 1)
	require.Len(t, e.eventsWith("Warning", eventRunNotReported, misnamed.Name), 1)
	e.getRun(hand.Name)
	e.getRun(misnamed.Name)
	cur := e.getRun(fresh)
	require.Contains(t, cur.Finalizers, names.QueueFinalizer)
	require.Empty(t, cur.Status.Phase)
	require.Len(t, e.queueRuns(q2), 1)
	require.Empty(t, e.queues.Finishes(), "nothing reported for the gone Queue")
}

// TestFullLeaseRepeatsAtOnce: a pass leases at most 10, and one that leased
// its full 10 with slots still free asks to be repeated at once, not after
// the poll interval: with 30 free slots and 30 due items, three passes in a
// row lease 10 each.
func TestFullLeaseRepeatsAtOnce(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnv(t)
	e := &queueEnv{testEnv: env, queues: newFakeQueues(t), clock: &queueClock{}}
	const poll = time.Hour
	r := &QueueReconciler{Client: env.c, Queues: e.queues, Recorder: env.events, Now: e.clock.Now, Poll: poll}
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(30))
	var items []queue.PushItem
	for i := range 30 {
		items = append(items, item(fmt.Sprintf("k%02d", i), `{}`))
	}
	e.push(q, items...)
	req := ctrl.Request{NamespacedName: e.key(q.Name)}

	for pass := 1; pass <= 3; pass++ {
		res, err := r.Reconcile(e.ctx, req)
		require.NoError(t, err)
		require.Len(t, e.queues.Leased(), 10*pass, "pass %d", pass)
		require.Len(t, e.queueRuns(q), 10*pass, "pass %d", pass)
		if pass < 3 {
			require.Positive(t, res.RequeueAfter, "pass %d", pass)
			require.Less(t, res.RequeueAfter, time.Second, "pass %d: repeated at once, not after the poll interval", pass)
		} else {
			require.Greater(t, res.RequeueAfter, time.Second, "no slot is free: no immediate repeat")
		}
	}
}

// runPatchFailer answers fail, once, to the first Run patch for which
// when holds, and then runs after.
type runPatchFailer struct {
	client.Client
	mu    sync.Mutex
	done  bool
	when  func(*v1alpha1.Run) bool
	fail  error
	after func()
}

func (c *runPatchFailer) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if run, ok := obj.(*v1alpha1.Run); ok {
		c.mu.Lock()
		hit := !c.done && c.when(run)
		c.done = c.done || hit
		c.mu.Unlock()
		if hit {
			if c.after != nil {
				c.after()
			}
			return c.fail
		}
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

// TestFinalMarkSurvivesAFailedRelease: the final mark stays when the
// release of the Run fails and the repeated Finish then answers that the
// item is gone: whether the patch that failed was the release (the mark
// is written first, in its own patch) or the mark itself (the decision
// made at the first Finish is kept for the repeat).
func TestFinalMarkSurvivesAFailedRelease(t *testing.T) {
	t.Parallel()
	conflict := apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("runs").GroupResource(), "r", errors.New("modified"))
	cases := map[string]func(*v1alpha1.Run) bool{
		"release conflicts": func(r *v1alpha1.Run) bool { return !controllerutil.ContainsFinalizer(r, names.QueueFinalizer) },
		"mark fails": func(r *v1alpha1.Run) bool {
			return controllerutil.ContainsFinalizer(r, names.QueueFinalizer) && r.Annotations[names.AnnotationQueueItemState] != ""
		},
	}
	for name, when := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var e *queueEnv
			failer := &runPatchFailer{when: when, fail: conflict}
			if name == "mark fails" {
				failer.fail = apierrors.NewInternalError(errors.New("etcd is away"))
			}
			failer.after = func() { e.queues.AnswerNext(callFinish, fmt.Errorf("fake: %w", queue.ErrNoItem)) }
			e = startDispatcher(t, true, func(c client.Client) client.Client { failer.Client = c; return failer })
			e.createPipeline(inlineSpec())
			q := e.createQueue("q")
			id := e.push(q, item("k", `{}`))[0]
			run := queue.RunName(q.Name, id, 1)
			e.waitExists(run)
			e.endRun(run, v1alpha1.RunFailed, "params: bad", true)
			released := e.waitReleased(run)
			failer.mu.Lock()
			require.True(t, failer.done, "the patch failed once")
			failer.mu.Unlock()
			require.Equal(t, string(queue.StateFailed), released.Annotations[names.AnnotationQueueItemState])
		})
	}
}

// TestPruneDropsFinishedOfGoneRuns: prune forgets the Finish decisions of
// a Queue's Runs that are gone, as it forgets their warnings; those of
// Runs still present, and of other Queues, stay.
func TestPruneDropsFinishedOfGoneRuns(t *testing.T) {
	r := &QueueReconciler{}
	q := types.NamespacedName{Namespace: "ns", Name: "q"}
	other := types.NamespacedName{Namespace: "ns", Name: "other"}
	r.rememberFinished(q, "gone", queue.StateFailed)
	r.rememberFinished(q, "kept", queue.StateDone)
	r.rememberFinished(other, "elsewhere", queue.StateDone)
	r.prune(q, map[types.UID]bool{"kept": true})
	_, ok := r.finishedAs("gone")
	require.False(t, ok, "a gone Run's decision is forgotten")
	final, ok := r.finishedAs("kept")
	require.True(t, ok)
	require.Equal(t, queue.StateDone, final)
	_, ok = r.finishedAs("elsewhere")
	require.True(t, ok, "another Queue's Runs are not pruned")
}
