package operator

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

func startedEvents(v queue.View) int {
	n := 0
	for _, ev := range v.Events {
		if ev.Kind == queue.EventStarted {
			n++
		}
	}
	return n
}

// A lease served by the store whose answer is lost leaves the attempt in
// flight with no Run; recovery creates that attempt's Run, and no second
// attempt is recorded.
func TestLeaseAnswerLost(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	e.queues.DropAnswer(callLease, 1)
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]

	run := e.waitExists(queue.RunName(q.Name, id, 1))
	require.Equal(t, "1", run.Annotations[names.AnnotationQueueAttempt])
	settled(10)
	require.Len(t, e.queues.Leased(), 1)
	v := e.view(q, id)
	require.Equal(t, queue.StateRunning, v.State)
	require.Equal(t, 1, v.Attempt)
	require.Equal(t, 1, startedEvents(v), "no second attempt")
	require.Len(t, e.queueRuns(q), 1)
}

// A running Run whose finalizer a person strips and that is then deleted
// (gone at once) is still in flight in the store: it is created again
// under the same name, and the item goes on (it runs again for that
// attempt).
func TestRunVanished(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	first := e.waitExists(name)

	// The precondition makes sure the Run deleted is the one stripped.
	require.Eventually(t, func() bool {
		var cur v1alpha1.Run
		if err := e.c.Get(e.ctx, e.key(name), &cur); err != nil {
			return false
		}
		if cur.UID != first.UID {
			return true
		}
		cur.Finalizers = nil
		if e.c.Update(e.ctx, &cur) != nil {
			return false
		}
		err := e.c.Delete(e.ctx, &cur, client.Preconditions{ResourceVersion: &cur.ResourceVersion})
		return err == nil || apierrors.IsNotFound(err)
	}, waitTimeout, waitTick)

	again := e.waitRun(name, "made again", func(r *v1alpha1.Run) bool { return r.UID != first.UID })
	require.Contains(t, again.Finalizers, names.QueueFinalizer)
	require.Empty(t, again.Status.Phase)
	require.Equal(t, "1", again.Annotations[names.AnnotationQueueAttempt])
	require.Equal(t, first.Annotations[names.AnnotationQueueLife], again.Annotations[names.AnnotationQueueLife])
	require.Empty(t, e.queues.Finishes(), "the vanished Run was never reported")

	e.endRun(name, v1alpha1.RunSucceeded, "", false)
	v := e.waitItem(q, id, queue.StateDone)
	require.Equal(t, 1, endedEvents(v))
	require.Len(t, e.queues.Leased(), 1)
}

// The manager is stopped with Runs running and endings unreported, and
// another starts on the same API server and store: every attempt ends
// exactly once, no item ever has two Runs holding the finalizer at once,
// and the queue drains.
func TestOperatorRestartMidQueue(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnvOn(t, server.Client, true)
	e := &queueEnv{testEnv: env, queues: newFakeQueues(t), clock: &queueClock{}}
	e.om, e.metrics = testOperatorMetrics(t)
	_, stop1 := e.restartableManager()
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(3), maxAttempts(3), retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	var items []queue.PushItem
	for i := range 8 {
		items = append(items, item(fmt.Sprintf("k%d", i), `{}`))
	}
	ids := e.push(q, items...)

	// Never two Runs holding the finalizer for one item.
	var overlaps atomic.Int64
	watch := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		for {
			select {
			case <-watch:
				return
			case <-time.After(5 * time.Millisecond):
			}
			var list v1alpha1.RunList
			if err := e.c.List(e.ctx, &list, client.InNamespace(e.ns), client.MatchingLabels{names.LabelQueueUID: string(q.UID)}); err != nil {
				continue
			}
			byItem := map[string]int{}
			for _, run := range list.Items {
				if controllerutil.ContainsFinalizer(&run, names.QueueFinalizer) {
					byItem[run.Labels[names.LabelQueueItem]]++
				}
			}
			for _, n := range byItem {
				if n > 1 {
					overlaps.Add(1)
				}
			}
		}
	}()
	defer func() { close(watch); <-watched }()

	runs := e.waitRunCount(q, 3)
	stop1()
	e.endRun(runs[0].Name, v1alpha1.RunSucceeded, "", false)
	e.endRun(runs[1].Name, v1alpha1.RunFailed, "boom", false)
	// The new operator's first lease is served and its answer lost.
	e.queues.DropAnswer(callLease, 1)
	_, _ = e.restartableManager()

	deadline := time.Now().Add(2 * waitTimeout)
	for {
		require.True(t, time.Now().Before(deadline), "the queue did not drain")
		done := 0
		for _, id := range ids {
			if e.view(q, id).State == queue.StateDone {
				done++
			}
		}
		if done == len(ids) {
			break
		}
		for _, run := range e.queueRuns(q) {
			if run.Status.Phase == "" && controllerutil.ContainsFinalizer(&run, names.QueueFinalizer) {
				e.endRun(run.Name, v1alpha1.RunSucceeded, "", false)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, id := range ids {
		v := e.view(q, id)
		ended := map[int]int{}
		for _, ev := range v.Events {
			if ev.Kind == queue.EventEnded {
				ended[ev.Attempt]++
			}
		}
		require.Len(t, ended, v.Attempt, "item %s: every attempt ended", id)
		for a, n := range ended {
			require.Equal(t, 1, n, "item %s attempt %d ended once", id, a)
		}
	}
	require.Zero(t, overlaps.Load(), "an item had two Runs holding the finalizer at once")
}

// itemPod creates a pod of the item id of q, as the Run controller labels
// them; hold gives it a finalizer, so that once deleted it stays with a
// deletion timestamp.
func (e *queueEnv) itemPod(q *v1alpha1.Queue, name, id string, hold bool) *corev1.Pod {
	e.t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns, Labels: map[string]string{
			names.LabelRunUID: "some-run", names.LabelQueueUID: string(q.UID), names.LabelQueueItem: id}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "registry.test/x:1"}}},
	}
	if hold {
		pod.Finalizers = []string{"test.runnel.stream/hold"}
		e.t.Cleanup(func() {
			var cur corev1.Pod
			if e.c.Get(e.ctx, client.ObjectKeyFromObject(pod), &cur) == nil {
				cur.Finalizers = nil
				_ = e.c.Update(e.ctx, &cur)
			}
		})
	}
	require.NoError(e.t, e.c.Create(e.ctx, pod))
	return pod
}

// Attempt 2's Run is not created while a pod of the item is alive: not
// until the pod is gone, or (with the dispatcher's clock moved on) 30 s
// past its deletion timestamp.
func TestNoRunWhilePodsOfEarlierAttemptLive(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(2), retryBackoff(10*time.Millisecond, 10*time.Millisecond))
	ids := e.push(q, item("a", `{}`), item("b", `{}`))
	a, b := ids[0], ids[1]
	e.waitExists(queue.RunName(q.Name, a, 1))
	e.waitExists(queue.RunName(q.Name, b, 1))
	podA := e.itemPod(q, "pod-a", a, true)
	podB := e.itemPod(q, "pod-b", b, false)

	e.endRun(queue.RunName(q.Name, a, 1), v1alpha1.RunFailed, "boom", false)
	e.endRun(queue.RunName(q.Name, b, 1), v1alpha1.RunFailed, "boom", false)
	// Both retries are leased: the attempts are in flight, with no Run.
	require.Eventually(t, func() bool {
		return e.view(q, a).Attempt == 2 && e.view(q, b).Attempt == 2
	}, waitTimeout, waitTick)
	time.Sleep(3 * overlapRequeue / 2)
	var run v1alpha1.Run
	for _, id := range ids {
		require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, e.key(queue.RunName(q.Name, id, 2)), &run)), "item %s", id)
	}

	// b's pod goes: its Run follows.
	require.NoError(t, e.c.Delete(e.ctx, podB))
	e.waitExists(queue.RunName(q.Name, b, 2))

	// a's pod is deleted but stays (a lost node): still no Run, until the
	// clock is 30 s past its deletion timestamp.
	require.NoError(t, e.c.Delete(e.ctx, podA))
	time.Sleep(3 * overlapRequeue / 2)
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, e.key(queue.RunName(q.Name, a, 2)), &run)))
	e.clock.Advance(stuckTerminating + time.Second)
	e.waitExists(queue.RunName(q.Name, a, 2))
	require.Len(t, e.queues.Leased(), 4, "nothing leased twice")
}

// podsOfItem counts the pods of the item that are alive.
func TestPodsOfItem(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	qe := &queueEnv{testEnv: e}
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{UID: "quid"}}
	other := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{UID: "other"}}
	qe.itemPod(q, "running", "item", false)
	held := qe.itemPod(q, "deleted", "item", true)
	done := qe.itemPod(q, "done", "item", false)
	qe.itemPod(q, "another-item", "item2", false)
	qe.itemPod(other, "another-queue", "item", false)
	done.Status.Phase = corev1.PodSucceeded
	require.NoError(t, e.c.Status().Update(e.ctx, done))
	require.NoError(t, e.c.Delete(e.ctx, held))
	var cur corev1.Pod
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKeyFromObject(held), &cur))
	require.NotNil(t, cur.DeletionTimestamp)

	now := time.Now()
	n, err := podsOfItem(e.ctx, e.c, e.ns, "quid", "item", now)
	require.NoError(t, err)
	require.Equal(t, 2, n, "the running pod and the one being deleted")
	n, err = podsOfItem(e.ctx, e.c, e.ns, "quid", "item", cur.DeletionTimestamp.Add(stuckTerminating+time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, n, "past 30 s after its deletion timestamp a pod no longer counts")
}

// Recovery reads the attempts in flight on a Queue's first pass, and not
// on the idle passes after it, with or without a Run in progress.
func TestRecoveryNotOnIdlePasses(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(2))
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= 10 }, waitTimeout, waitTick)
	require.Equal(t, 1, e.queues.Calls(callRunning))

	id := e.push(q, item("k", `{}`))[0]
	e.waitExists(queue.RunName(q.Name, id, 1))
	leases := e.queues.Calls(callLease)
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= leases+10 }, waitTimeout, waitTick)
	require.Equal(t, 1, e.queues.Calls(callRunning), "a Run in progress and the lease agree: no recovery")
}

func TestFullQueueIsNotAsked(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	ids := e.push(q, item("a", `{}`), item("b", `{}`))
	started := e.waitRunCount(q, 1)[0].Labels[names.LabelQueueItem]
	settled(4)
	leases := e.queues.Calls(callLease)
	settled(20)
	require.Equal(t, leases, e.queues.Calls(callLease), "no lease while no slot is free")
	for _, id := range ids {
		if id != started {
			require.Equal(t, queue.StateWaiting, e.view(q, id).State)
		}
	}
}

// A Run older than itemTimeout is cancelled with the timeout annotation in
// one patch; its ending counts as a timeout, which is retried.
func TestItemTimeoutCancelsAndRetries(t *testing.T) {
	t.Parallel()
	writes := &runWrites{}
	e := startDispatcher(t, true, func(c client.Client) client.Client { writes.Client = c; return writes })
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(10*time.Millisecond, 10*time.Millisecond),
		func(s *v1alpha1.QueueSpec) { s.ItemTimeout = dur(time.Second) })
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	created := e.waitExists(name)

	// The queue is full: no poll brings the pass back, the timeout does.
	run := e.waitRun(name, "cancelled for the timeout", func(r *v1alpha1.Run) bool { return r.Spec.Cancel })
	require.NotEmpty(t, run.Annotations[names.AnnotationQueueTimeout])
	require.GreaterOrEqual(t, time.Since(created.CreationTimestamp.Time), time.Second)
	// One patch: the first version of the Run with spec.cancel already
	// carries the annotation.
	cancelled := 0
	for _, v := range writes.Seen(name) {
		if v.Spec.Cancel {
			if cancelled == 0 {
				require.NotEmpty(t, v.Annotations[names.AnnotationQueueTimeout], "cancel written without the annotation")
			}
			cancelled++
		}
	}
	require.Equal(t, 1, cancelled, "one patch")
	require.NotEmpty(t, e.eventsWith(eventItemTimedOut, name))

	e.endRun(name, v1alpha1.RunCancelled, "", false)
	e.waitExists(queue.RunName(q.Name, id, 2))
	fs := e.queues.Finishes()
	require.Len(t, fs, 1)
	require.Equal(t, queue.OutcomeTimeout, fs[0].Outcome)
	require.False(t, fs[0].Final)
	require.Equal(t, msgRunTimedOut, fs[0].Message)
}

// A person's cancel is never turned into a timeout, even past itemTimeout.
func TestPersonCancelIsNotATimeout(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", retryBackoff(10*time.Millisecond, 10*time.Millisecond),
		func(s *v1alpha1.QueueSpec) { s.ItemTimeout = dur(5 * time.Second) })
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)
	require.Eventually(t, func() bool {
		run := e.getRun(name)
		run.Spec.Cancel = true
		return e.c.Update(e.ctx, run) == nil
	}, waitTimeout, waitTick)

	// The cancel must land before itemTimeout, also on a slow machine: the
	// timeout is long, and the wait goes past it.
	time.Sleep(6 * time.Second)
	require.NotContains(t, e.getRun(name).Annotations, names.AnnotationQueueTimeout)
	e.endRun(name, v1alpha1.RunCancelled, "", false)
	e.waitItem(q, id, queue.StateFailed)
	require.Equal(t, queue.OutcomeCancelled, e.queues.Finishes()[0].Outcome)
}

// A released Run in a final phase is deleted keepRuns after its
// completion; keepRuns 0 deletes it once released. A Run that still holds
// the finalizer is never deleted.
func TestOldRunsAreDeleted(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	now := e.createQueue("now", func(s *v1alpha1.QueueSpec) { s.KeepRuns = dur(0) })
	later := e.createQueue("later", func(s *v1alpha1.QueueSpec) { s.KeepRuns = dur(time.Hour) })
	idNow := e.push(now, item("k", `{}`))[0]
	idLater := e.push(later, item("k", `{}`))[0]
	nameNow, nameLater := queue.RunName(now.Name, idNow, 1), queue.RunName(later.Name, idLater, 1)
	e.waitExists(nameNow)
	e.waitExists(nameLater)

	e.endRun(nameNow, v1alpha1.RunSucceeded, "", false)
	e.waitGone(nameNow)
	e.waitItem(now, idNow, queue.StateDone)

	e.endRun(nameLater, v1alpha1.RunSucceeded, "", false)
	e.waitReleased(nameLater)
	settled(10)
	e.getRun(nameLater)
	e.clock.Advance(2 * time.Hour)
	// The next pass (poll) sees it expired.
	e.waitGone(nameLater)
}

func TestOldRunHoldingTheFinalizerIsKept(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", func(s *v1alpha1.QueueSpec) { s.KeepRuns = dur(0) })
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)
	e.queues.FailNext(callFinish, 1<<30)
	e.endRun(name, v1alpha1.RunSucceeded, "", false)
	require.Eventually(t, func() bool { return e.queues.Calls(callFinish) >= 3 }, waitTimeout, waitTick)
	e.clock.Advance(time.Hour)
	settled(10)
	run := e.getRun(name)
	require.Nil(t, run.DeletionTimestamp)
	require.Contains(t, run.Finalizers, names.QueueFinalizer)

	e.queues.FailNext(callFinish, -(1 << 30))
	e.waitGone(name)
	e.waitItem(q, id, queue.StateDone)
}

func TestQueuePollInterval(t *testing.T) {
	for _, tc := range []struct {
		queues int
		want   time.Duration
	}{{0, 2 * time.Second}, {99, 2 * time.Second}, {100, 3 * time.Second}, {250, 4 * time.Second}, {10000, time.Minute}} {
		require.Equal(t, tc.want, QueuePollInterval(2*time.Second, tc.queues), tc.queues)
	}
	require.Equal(t, time.Minute, QueuePollInterval(2*time.Minute, 0))
}

func TestQueueMetrics(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(2))
	e.push(q, item("a", `{}`), item("b", `{}`))
	e.waitRunCount(q, 2)
	settled(5)
	rm := e.metrics()
	created, ok := intValue(rm, names.QueueRunsCreatedMetric, names.MetricLabelNamespace, e.ns, names.MetricLabelQueue, q.Name)
	require.True(t, ok)
	require.Equal(t, int64(2), created)
	leases, ok := intValue(rm, names.QueueLeasesMetric, names.MetricLabelNamespace, e.ns, names.MetricLabelQueue, q.Name)
	require.True(t, ok)
	require.GreaterOrEqual(t, leases, int64(1))
	require.LessOrEqual(t, leases, int64(e.queues.Calls(callLease)))

	// A failed lease is not counted.
	e.queues.FailNext(callLease, 1<<30)
	e.endRun(e.queueRuns(q)[0].Name, v1alpha1.RunSucceeded, "", false)
	calls := e.queues.Calls(callLease)
	require.Eventually(t, func() bool { return e.queues.Calls(callLease) >= calls+3 }, waitTimeout, waitTick)
	before, _ := intValue(e.metrics(), names.QueueLeasesMetric, names.MetricLabelNamespace, e.ns, names.MetricLabelQueue, q.Name)
	settled(5)
	after, _ := intValue(e.metrics(), names.QueueLeasesMetric, names.MetricLabelNamespace, e.ns, names.MetricLabelQueue, q.Name)
	require.Equal(t, before, after)
}

// A conflict on the timeout patch does not fail the pass: it is tried
// again about a second later.
func TestTimeoutPatchConflictIsRetriedQuietly(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnv(t)
	e := &queueEnv{testEnv: env, queues: newFakeQueues(t), clock: &queueClock{}}
	writes := &runWrites{Client: env.c, conflicts: 1}
	r := &QueueReconciler{Client: writes, Queues: e.queues, Recorder: env.events, Now: e.clock.Now, Poll: queuePoll}
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", func(s *v1alpha1.QueueSpec) { s.ItemTimeout = dur(time.Minute) })
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	req := ctrl.Request{NamespacedName: e.key(q.Name)}
	_, err := r.Reconcile(e.ctx, req)
	require.NoError(t, err)
	e.getRun(name)

	e.clock.Advance(2 * time.Minute)
	res, err := r.Reconcile(e.ctx, req)
	require.NoError(t, err, "a conflict is not an error of the pass")
	require.Positive(t, res.RequeueAfter)
	require.LessOrEqual(t, res.RequeueAfter, time.Second)
	require.False(t, e.getRun(name).Spec.Cancel)

	_, err = r.Reconcile(e.ctx, req)
	require.NoError(t, err)
	run := e.getRun(name)
	require.True(t, run.Spec.Cancel)
	require.NotEmpty(t, run.Annotations[names.AnnotationQueueTimeout])
}

// A Queue gone from the API (no deletion pass) is forgotten with its hold.
func TestGoneQueueForgetsItsHold(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnv(t)
	r := &QueueReconciler{Client: env.c, Queues: newFakeQueues(t), Recorder: env.events}
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: env.ns, Name: "gone", UID: "uid-gone"}}
	r.memoOf(q)
	r.hold(q.UID, time.Minute)
	require.Positive(t, r.held(q.UID))
	_, err := r.Reconcile(env.ctx, ctrl.Request{NamespacedName: env.key("gone")})
	require.NoError(t, err)
	require.Zero(t, r.held(q.UID))
	r.mu.Lock()
	defer r.mu.Unlock()
	require.Empty(t, r.memos)
	require.Empty(t, r.holds)
}

// endlessRunning is a coordinator whose list of attempts in flight never
// ends: every page names a new next page.
type endlessRunning struct {
	*fakeQueues
	n atomic.Int64
}

func (f *endlessRunning) Running(context.Context, string, string, string, string) (coordapi.RunningAnswer, error) {
	return coordapi.RunningAnswer{Next: fmt.Sprintf("page-%d", f.n.Add(1))}, nil
}

// A recovery reads at most maxRunningPages pages.
func TestRecoveryReadsBoundedPages(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnv(t)
	f := &endlessRunning{fakeQueues: newFakeQueues(t)}
	r := &QueueReconciler{Client: env.c, Queues: f, Recorder: env.events}
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: env.ns, Name: "q", UID: "uid"}}
	res := r.recover(env.ctx, q, settingsOf(q), nil)
	require.NoError(t, res.err)
	require.Equal(t, int64(maxRunningPages), f.n.Load())
}
