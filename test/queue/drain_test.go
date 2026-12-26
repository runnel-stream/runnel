package queue

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// pushBatches pushes items through cl in batches of size, from workers
// goroutines, and returns the answer of each item by index. Any error
// fails the test: these pushes meet no faults.
func pushBatches(t *testing.T, w *world, cl *queueapi.Client, items []queue.PushItem, size, workers int) []queue.PushResult {
	t.Helper()
	out := make([]queue.PushResult, len(items))
	batches := make(chan int)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for from := range batches {
				to := min(from+size, len(items))
				res, err := cl.Push(w.ctx, items[from:to])
				if err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					continue
				}
				copy(out[from:to], res)
			}
		}()
	}
	for from := 0; from < len(items); from += size {
		batches <- from
	}
	close(batches)
	wg.Wait()
	require.Empty(t, errs)
	return out
}

// finalEnds counts the ended events of v that are final.
func finalEnds(v queue.View) (n int, last queue.Event) {
	for _, e := range v.Events {
		if e.Kind == queue.EventEnded && e.RetryAt == nil {
			n++
			last = e
		}
	}
	return n, last
}

// storeCalls is the Mem's calls of every kind.
func storeCalls(m *objstore.Mem) map[string]int {
	out := map[string]int{}
	for _, op := range []string{objstore.OpPut, objstore.OpGet, objstore.OpHead, objstore.OpList, objstore.OpDelete, objstore.OpDeleteMany} {
		out[op] = m.Calls(op)
	}
	return out
}

func TestDrain2000(t *testing.T) {
	t.Parallel()
	n := 2000
	if testing.Short() {
		n = 500
	}
	const limit = 20
	w := newWorld(t, 1)
	q := w.createQueue("drain", maxConcurrent(limit))
	cl := w.client(q, 0)

	items := make([]queue.PushItem, n)
	for i := range items {
		items[i] = queue.PushItem{Key: fmt.Sprintf("drain-%d", i), Params: params(ruleOK, i)}
	}
	start := time.Now()
	res := pushBatches(t, w, cl, items, 100, 4)
	pushTime := time.Since(start)
	want := map[string]queue.State{}
	for i, r := range res {
		require.Equal(t, "created", r.Result, "item %d: %+v", i, r)
		require.Equal(t, queue.ItemID(items[i].Key), r.ID)
		want[r.ID] = queue.StateDone
	}

	// Done when every Run succeeded and was reported (released).
	eventually(t, 3*time.Minute, func() bool {
		return w.rec.Count(q.UID, func(r *runRec) bool { return r.Phase == v1alpha1.RunSucceeded && !r.Finalizer }) >= n
	}, "%d of %d runs succeeded and released", w.rec.Count(q.UID, func(r *runRec) bool { return r.Phase == v1alpha1.RunSucceeded && !r.Finalizer }), n)
	wall := time.Since(start)
	calls := storeCalls(w.mem)

	w.waitStates(q, want, 30*time.Second)
	w.rec.caughtUp(t)
	// The figures are not a production cost per item: they count every
	// call of the in-memory store from the start to the last release
	// (pushes, leases, finishes, and the dispatcher's stats reads with a
	// 50 ms poll and stats TTLs of 1 ns, so every stats read lists), divided
	// by the items.
	total := 0
	for _, c := range calls {
		total += c
	}
	t.Logf("drain: %d items, maxConcurrent %d: wall time %s (push %s: %.0f pushes/s; %.1f items done/s)",
		n, limit, wall.Round(time.Millisecond), pushTime.Round(time.Millisecond), float64(n)/pushTime.Seconds(), float64(n)/wall.Seconds())
	t.Logf("drain: store calls %d, %.1f per item: %v", total, float64(total)/float64(n), calls)
	t.Logf("drain: (every call of the in-memory store from the start to the last release, divided by the items; poll %s, stats TTLs 1 ns: not a production cost per item)", dispatchPoll)
	t.Logf("drain: most Runs holding a slot at once: %d; stand-in pods created: %d", w.rec.Most(q.UID), w.stand.podCount())

	// One Run per item, attempt 1, succeeded; one life per key.
	byItem := w.rec.Runs(q.UID)
	require.Len(t, byItem, n)
	for id, runs := range byItem {
		v := w.view(q, id)
		require.Len(t, runs, 1, "item %s", id)
		r := runs[0]
		require.Equal(t, v1alpha1.RunSucceeded, r.Phase, "run %s", r.Name)
		require.Equal(t, 1, r.Attempt, "run %s", r.Name)
		require.Equal(t, v.Item.Life, r.Life, "run %s: one life per key", r.Name)
		require.Equal(t, queue.RunName(q.Name, id, 1), r.Name)
		// P1: done exactly once.
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends, "item %s: final ended events", id)
		require.Equal(t, queue.OutcomeSucceeded, last.Outcome)
	}
	require.LessOrEqual(t, w.rec.Most(q.UID), limit, "Runs holding a slot at once")
	require.Greater(t, w.rec.Most(q.UID), 1, "the recorder counted Runs holding a slot")
	w.rec.requireClean(t)

	// The counts agree: the store's, Queue.status (written at most every
	// 5 s), and the Runs.
	st, err := w.truth.Stats(w.ctx, ref(q))
	require.NoError(t, err)
	require.Equal(t, queue.Stats{Done: int64(n)}, st)
	api, err := cl.Stats(w.ctx)
	require.NoError(t, err)
	require.Equal(t, st, api)
	eventually(t, 30*time.Second, func() bool {
		var cur v1alpha1.Queue
		if err := w.c.Get(w.ctx, client.ObjectKeyFromObject(q), &cur); err != nil {
			return false
		}
		s := cur.Status
		return s.Done == int64(n) && s.Waiting == 0 && s.Retrying == 0 && s.Running == 0 && s.Failed == 0
	}, "Queue.status agrees with %d done", n)
	runs := w.queueRuns(q)
	require.Len(t, runs, n)
	for _, run := range runs {
		require.Equal(t, v1alpha1.RunSucceeded, run.Status.Phase, run.Name)
		require.Empty(t, run.Finalizers, run.Name)
	}

	// The same items again: every one exists, nothing starts.
	res = pushBatches(t, w, cl, items, 100, 4)
	for i, r := range res {
		require.Equal(t, "exists", r.Result, "item %d: %+v", i, r)
		require.Equal(t, queue.StateDone, r.State)
	}
	st, err = w.truth.Stats(w.ctx, ref(q))
	require.NoError(t, err)
	require.Equal(t, queue.Stats{Done: int64(n)}, st)
	// Absence can only be watched for: ten poll intervals and more.
	time.Sleep(20 * dispatchPoll)
	require.Len(t, w.queueRuns(q), n, "a second push started a Run")
	require.Equal(t, n, w.rec.Count(q.UID, func(*runRec) bool { return true }))
}

func TestFailuresAndRetries(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	const attempts = 3
	q := w.createQueue("fail", maxConcurrent(10), maxAttempts(attempts), backoff(20*time.Millisecond, 100*time.Millisecond))
	qt := w.createQueue("slow", maxConcurrent(2), maxAttempts(attempts), backoff(20*time.Millisecond, 100*time.Millisecond),
		itemTimeout(400*time.Millisecond))
	cl, clt := w.client(q, 0), w.client(qt, 0)

	type group struct {
		rule string
		ids  []string
	}
	groups := map[string]*group{}
	var items []queue.PushItem
	add := func(name, rule string, count int) {
		g := &group{rule: rule}
		groups[name] = g
		for i := range count {
			key := fmt.Sprintf("%s-%d", name, i)
			items = append(items, queue.PushItem{Key: key, Params: params(rule, i)})
			g.ids = append(g.ids, queue.ItemID(key))
		}
	}
	add("ok", ruleOK, 20)
	add("always", ruleAlwaysFail, 5)
	add("once", ruleFailOnce, 5)
	add("start", ruleStartFail, 5)
	add("cancel", ruleSlow, 1)
	add("delete", ruleSlow, 1)
	for _, r := range pushBatches(t, w, cl, items, 100, 1) {
		require.Equal(t, "created", r.Result, "%+v", r)
	}
	timedKey := "timed-0"
	timed := queue.ItemID(timedKey)
	res, err := clt.Push(w.ctx, []queue.PushItem{{Key: timedKey, Params: params(ruleSlow, 0)}})
	require.NoError(t, err)
	require.Equal(t, "created", res[0].Result)

	// A person cancels one slow item's Run while it runs, and deletes the
	// other's.
	cancelRun := queue.RunName(q.Name, groups["cancel"].ids[0], 1)
	deleteRun := queue.RunName(q.Name, groups["delete"].ids[0], 1)
	eventually(t, time.Minute, func() bool {
		return w.rec.AlivePod(groups["cancel"].ids[0]) && w.rec.AlivePod(groups["delete"].ids[0])
	}, "the slow items' runs are running")
	require.NoError(t, retryConflict(func() error {
		var run v1alpha1.Run
		if err := w.c.Get(w.ctx, client.ObjectKey{Namespace: w.ns, Name: cancelRun}, &run); err != nil {
			return err
		}
		run.Spec.Cancel = true
		return w.c.Update(w.ctx, &run)
	}))
	var del v1alpha1.Run
	require.NoError(t, w.c.Get(w.ctx, client.ObjectKey{Namespace: w.ns, Name: deleteRun}, &del))
	require.NoError(t, w.c.Delete(w.ctx, &del))

	want := map[string]queue.State{}
	for name, g := range groups {
		st := queue.StateFailed
		if name == "ok" || name == "once" {
			st = queue.StateDone
		}
		for _, id := range g.ids {
			want[id] = st
		}
	}
	w.waitStates(q, want, 2*time.Minute)
	w.waitStates(qt, map[string]queue.State{timed: queue.StateFailed}, 2*time.Minute)

	// A failed item requeued through the API gets a fresh allowance.
	requeued := groups["always"].ids[0]
	require.NoError(t, cl.Requeue(w.ctx, requeued))
	eventually(t, time.Minute, func() bool {
		v := w.view(q, requeued)
		return v.State == queue.StateFailed && v.Attempt == 2*attempts
	}, "requeued item %s fails again after %d more attempts", requeued, attempts)
	eventually(t, 30*time.Second, func() bool {
		return len(w.heldRuns(q)) == 0 && len(w.heldRuns(qt)) == 0
	}, "every Run released: %v %v", w.heldRuns(q), w.heldRuns(qt))
	w.rec.caughtUp(t)

	byItem := w.rec.Runs(q.UID)
	life := func(id string, runs []runRec) queue.View {
		t.Helper()
		v := w.view(q, id)
		for _, r := range runs {
			require.Equal(t, v.Item.Life, r.Life, "run %s: one life per key", r.Name)
			require.Equal(t, queue.RunName(q.Name, id, r.Attempt), r.Name)
		}
		return v
	}
	for _, id := range groups["ok"].ids {
		runs := byItem[id]
		v := life(id, runs)
		require.Len(t, runs, 1, "ok item %s", id)
		require.Equal(t, v1alpha1.RunSucceeded, runs[0].Phase)
		require.Equal(t, queue.StateDone, v.State)
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends)
		require.Equal(t, queue.OutcomeSucceeded, last.Outcome)
	}
	for _, id := range groups["always"].ids {
		runs := byItem[id]
		v := life(id, runs)
		n, wantEnds := attempts, 1
		if id == requeued {
			n, wantEnds = 2*attempts, 2
		}
		require.Len(t, runs, n, "always-fail item %s", id)
		for i, r := range runs {
			require.Equal(t, i+1, r.Attempt, "run %s", r.Name)
			require.Equal(t, i%attempts+1, r.Try, "run %s: try", r.Name)
			require.Equal(t, v1alpha1.RunFailed, r.Phase)
			require.False(t, r.FailedAtStart)
		}
		require.Equal(t, queue.StateFailed, v.State)
		require.Equal(t, msgNoFace, v.Message, "the item keeps the Run's message")
		ends, last := finalEnds(v)
		require.Equal(t, wantEnds, ends, "item %s: final ended events", id)
		require.Equal(t, queue.OutcomeFailed, last.Outcome)
	}
	// The requeued item's next Run: try 1, the attempt count goes on.
	r4 := byItem[requeued][attempts]
	require.Equal(t, attempts+1, r4.Attempt)
	require.Equal(t, 1, r4.Try)
	for _, id := range groups["once"].ids {
		runs := byItem[id]
		v := life(id, runs)
		require.Len(t, runs, 2, "fail-once item %s", id)
		require.Equal(t, v1alpha1.RunFailed, runs[0].Phase)
		require.Equal(t, v1alpha1.RunSucceeded, runs[1].Phase)
		require.Equal(t, queue.StateDone, v.State)
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends)
		require.Equal(t, queue.OutcomeSucceeded, last.Outcome)
	}
	for _, id := range groups["start"].ids {
		runs := byItem[id]
		v := life(id, runs)
		require.Len(t, runs, 1, "start-fail item %s", id)
		require.True(t, runs[0].FailedAtStart)
		require.Equal(t, queue.StateFailed, v.State)
		require.Equal(t, msgBadParams, v.Message)
		require.Empty(t, w.rec.Pods(id), "a run that failed at its start has no pod")
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends)
		require.Equal(t, queue.OutcomeStartFailed, last.Outcome)
	}
	for name, out := range map[string]queue.Outcome{"cancel": queue.OutcomeCancelled, "delete": queue.OutcomeDeleted} {
		id := groups[name].ids[0]
		runs := byItem[id]
		v := life(id, runs)
		require.Len(t, runs, 1, "%s item: no retry", name)
		require.Equal(t, queue.StateFailed, v.State)
		ends, last := finalEnds(v)
		require.Equal(t, 1, ends)
		require.Equal(t, out, last.Outcome)
		if name == "cancel" {
			require.Equal(t, v1alpha1.RunCancelled, runs[0].Phase)
			require.Equal(t, "the run was cancelled", v.Message)
		} else {
			require.False(t, runs[0].GoneAt.IsZero(), "the deleted Run is gone")
			require.Equal(t, "the run was deleted", v.Message)
		}
	}

	// The item that outlived itemTimeout: cancelled by the dispatcher,
	// retried, set aside after maxAttempts with outcome timeout.
	truns := w.rec.Runs(qt.UID)[timed]
	require.Len(t, truns, attempts)
	for i, r := range truns {
		require.Equal(t, i+1, r.Attempt)
		require.Equal(t, v1alpha1.RunCancelled, r.Phase, r.Name)
		require.True(t, r.Timeout, "run %s carries the timeout annotation", r.Name)
	}
	tv, err := w.truth.Get(w.ctx, ref(qt), timed)
	require.NoError(t, err)
	require.Equal(t, queue.StateFailed, tv.State)
	ends, last := finalEnds(tv)
	require.Equal(t, 1, ends)
	require.Equal(t, queue.OutcomeTimeout, last.Outcome)
	timeouts := 0
	for _, e := range tv.Events {
		if e.Kind == queue.EventEnded && e.Outcome == queue.OutcomeTimeout {
			timeouts++
		}
	}
	require.Equal(t, attempts, timeouts, "every attempt timed out")
	// One pod per attempt. That no retry started beside the lingering pod
	// of a cancelled attempt is what P2b and the cross-kind check
	// (requireClean) prove; waited shows a retry was created after such a
	// pod was retired.
	pods := w.rec.Pods(timed)
	require.Len(t, pods, attempts)
	_, waited := w.rec.crossCheck()
	require.GreaterOrEqual(t, waited[string(qt.UID)], 1, "a retry of the timed-out item was created after a lingering pod of it was retired")

	require.LessOrEqual(t, w.rec.Most(q.UID), 10)
	require.LessOrEqual(t, w.rec.Most(qt.UID), 2)
	w.rec.requireClean(t)
	t.Logf("events: %s", strings.Join(w.events.List(), "\n"))
}

// retryConflict calls f until it does not answer Conflict.
func retryConflict(f func() error) error {
	for {
		err := f()
		if !apierrors.IsConflict(err) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *standIn) podCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pods
}
