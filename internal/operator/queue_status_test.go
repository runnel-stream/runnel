package operator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	ctrl "sigs.k8s.io/controller-runtime"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/queue"
)

func TestStatusCounts(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxAttempts(1))
	e.push(q, item("a", `{}`), item("b", `{}`), item("c", `{}`))
	first := e.waitRunCount(q, 1)[0]

	require.Eventually(t, func() bool {
		st := e.getQueue(q.Name).Status
		return st.Waiting == 2 && st.Running == 1 && st.Done == 0 && st.Failed == 0 && st.OldestWaitingSeconds >= 1
	}, waitTimeout, waitTick, "%+v", e.getQueue(q.Name).Status)

	e.endRun(first.Name, v1alpha1.RunSucceeded, "", false)
	second := e.waitRunCount(q, 2)
	for _, run := range second {
		if run.Name != first.Name {
			e.endRun(run.Name, v1alpha1.RunFailed, "boom", false)
		}
	}
	require.Eventually(t, func() bool {
		st := e.getQueue(q.Name).Status
		return st.Waiting == 0 && st.Running == 1 && st.Done == 1 && st.Failed == 1 && st.OldestWaitingSeconds == 0
	}, waitTimeout, waitTick)
}

// An idle queue's counts are read again and again, but its status is not
// written while nothing changed.
func TestStatusWrittenOnlyWhenChanged(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q")
	id := e.push(q, item("a", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)
	e.endRun(name, v1alpha1.RunSucceeded, "", false)
	require.Eventually(t, func() bool { return e.getQueue(q.Name).Status.Done == 1 }, waitTimeout, waitTick)

	rv := e.getQueue(q.Name).ResourceVersion
	for range 3 {
		reads := e.queues.Calls(callStats)
		e.clock.Advance(ProgressInterval(1) + time.Second)
		require.Eventually(t, func() bool { return e.queues.Calls(callStats) > reads }, waitTimeout, waitTick)
	}
	settled(5)
	require.Equal(t, rv, e.getQueue(q.Name).ResourceVersion, "no write on idle passes")
}

// A queue that is never polled (paused here) still has its counts read
// at least every 5 minutes: the pass asks to be repeated by then.
func TestStatsReadAtLeastEveryFiveMinutes(t *testing.T) {
	t.Parallel()
	env, _ := newTestEnv(t)
	e := &queueEnv{testEnv: env, queues: newFakeQueues(t), clock: &queueClock{}}
	r := &QueueReconciler{Client: env.c, Queues: e.queues, Recorder: env.events, Now: e.clock.Now, Poll: queuePoll}
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", maxConcurrent(0))
	req := ctrl.Request{NamespacedName: e.key(q.Name)}

	res, err := r.Reconcile(e.ctx, req)
	require.NoError(t, err)
	require.Equal(t, 1, e.queues.Calls(callStats))
	require.Positive(t, res.RequeueAfter)
	require.LessOrEqual(t, res.RequeueAfter, statsIdleEvery)

	// Passes within the interval do not read them again.
	_, err = r.Reconcile(e.ctx, req)
	require.NoError(t, err)
	require.Equal(t, 1, e.queues.Calls(callStats))

	e.clock.Advance(res.RequeueAfter)
	_, err = r.Reconcile(e.ctx, req)
	require.NoError(t, err)
	require.Equal(t, 2, e.queues.Calls(callStats))
	require.Equal(t, 1, e.queues.Calls(callRunning), "recovery ran on the first pass only")
}
