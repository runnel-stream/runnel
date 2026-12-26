package operator

import (
	"context"
	"errors"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
)

const (
	// overlapRequeue is when a pass that left an attempt waiting for the
	// pods of its item to go runs again.
	overlapRequeue = 2 * time.Second
	// minRecoveryEvery is the least period of the recovery of a queue
	// with Runs (recoveryEvery).
	minRecoveryEvery = time.Minute
	// statsIdleEvery is how often the counts of a queue with nothing
	// waiting, retrying or running are read: the coordinator's items gauge
	// forgets a queue not read for 10 minutes.
	statsIdleEvery = 5 * time.Minute
	// The poll interval grows by queuePollStep per queuePollPerStep queues,
	// up to queuePollMax.
	queuePollStep    = time.Second
	queuePollPerStep = 100
	queuePollMax     = time.Minute
)

// QueuePollInterval is how often a queue with a free slot is asked for
// work when the dispatcher knows queues Queues: base plus a second per 100
// queues, at most a minute.
func QueuePollInterval(base time.Duration, queues int) time.Duration {
	d := base + time.Duration(max(queues, 0)/queuePollPerStep)*queuePollStep
	return min(d, queuePollMax)
}

// queueMemo is what the passes over one Queue remember in this process.
// Losing it (a restart) costs a recovery and a counts read, both of which
// the first pass does anyway.
type queueMemo struct {
	key types.NamespacedName
	// recovered: the first recovery was done.
	recovered bool
	// recoverNext: the last pass left a reason to recover (a failed lease
	// or create, an attempt waiting for pods, a failed read).
	recoverNext bool
	// mismatch counts the passes in a row whose lease said a number of
	// attempts in flight other than the Runs holding the finalizer.
	mismatch     int
	lastRecovery time.Time
	// statsAt is when the counts were last read; statsBusy, whether they
	// showed anything waiting, retrying or running.
	statsAt   time.Time
	statsBusy bool
}

// memoOf returns a copy of what is remembered of q, and the number of
// Queues the dispatcher knows (q included). A memo of another Queue of
// the same name (deleted and made again) is forgotten.
func (r *QueueReconciler) memoOf(q *v1alpha1.Queue) (queueMemo, int) {
	key := types.NamespacedName{Namespace: q.Namespace, Name: q.Name}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.memos == nil {
		r.memos = map[types.UID]*queueMemo{}
	}
	for uid, m := range r.memos {
		if m.key == key && uid != q.UID {
			delete(r.memos, uid)
			delete(r.holds, uid)
		}
	}
	m, ok := r.memos[q.UID]
	if !ok {
		m = &queueMemo{key: key}
		r.memos[q.UID] = m
	}
	return *m, len(r.memos)
}

// saveMemo stores m as what is remembered of the Queue of uid, unless it
// was forgotten meanwhile (deleted).
func (r *QueueReconciler) saveMemo(uid types.UID, m queueMemo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cur, ok := r.memos[uid]; ok {
		*cur = m
	}
}

// dropMemos forgets the Queues named key: what their passes remember and
// their holds. (What was warned about their Runs goes with the Runs:
// runsNamed.)
func (r *QueueReconciler) dropMemos(key types.NamespacedName) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for uid, m := range r.memos {
		if m.key == key {
			delete(r.memos, uid)
			delete(r.holds, uid)
		}
	}
}

// refreshStatus reads q's counts from the coordinator, at most once per
// ProgressInterval(queues), and writes them to Queue.status when one
// changed; oldestWaitingSeconds, which grows by itself, is written with
// every read that finds an item waiting. It returns when the counts are
// due again: after the interval while anything is waiting, retrying or
// running, else after statsIdleEvery (which also keeps the coordinator's
// items gauge of the queue alive). A failed read is not an error of the
// pass: the counts stay as they were.
func (r *QueueReconciler) refreshStatus(ctx context.Context, q *v1alpha1.Queue, m *queueMemo, now time.Time, queues int) (time.Duration, error) {
	interval := ProgressInterval(queues)
	next := func() time.Duration {
		every := statsIdleEvery
		if m.statsBusy {
			every = interval
		}
		return max(m.statsAt.Add(every).Sub(now), time.Millisecond)
	}
	if !m.statsAt.IsZero() && now.Sub(m.statsAt) < interval {
		return next(), nil
	}
	m.statsAt = now
	st, err := r.Queues.Stats(ctx, q.Namespace, q.Name, string(q.UID))
	if err != nil {
		if !errors.Is(err, coord.ErrUnavailable) {
			log.FromContext(ctx).Info("reading the queue's counts", "error", err.Error())
		}
		return interval, nil
	}
	m.statsBusy = st.Waiting+st.Retrying+st.Running > 0
	var oldest int64
	if !st.OldestWaiting.IsZero() {
		oldest = max(int64(now.Sub(st.OldestWaiting)/time.Second), 0)
	}
	cur := q.Status
	if cur.Waiting == st.Waiting && cur.Retrying == st.Retrying && cur.Running == st.Running &&
		cur.Done == st.Done && cur.Failed == st.Failed && cur.OldestWaitingSeconds == 0 && oldest == 0 {
		return next(), nil
	}
	q.Status.Waiting, q.Status.Retrying, q.Status.Running = st.Waiting, st.Retrying, st.Running
	q.Status.Done, q.Status.Failed, q.Status.OldestWaitingSeconds = st.Done, st.Failed, oldest
	if err := r.Status().Update(ctx, q); err != nil {
		q.Status = cur
		m.statsAt = time.Time{} // read and written again at the next pass
		return 0, client.IgnoreNotFound(err)
	}
	return next(), nil
}
