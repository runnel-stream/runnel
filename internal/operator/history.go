package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/progress"
)

// The operator sends every Run's record to the run history (through the
// coordinator, the only writer of the bucket):
//
//   - when the Run is created, pending;
//   - on every phase change of the Run or of a node;
//   - every historyHeartbeat while it is not terminal, with fresh numbers;
//   - once at the end, final, after its release by the coordinator (which
//     comes after its final progress is stored; see windDownPass), or
//     historyHeartbeat after its end if the release has not come by then;
//     never of numbers from before that read while it is still to be made
//     or stored, for at most finalHoldMax (holdFinal).
//
// The first record, the first one with the frozen spec, and the final one
// are full (history.Record.Full); the others are slim. Reconcile decides
// after its pass whether a record is due and builds it from the run as it
// read it (a stored object, never what the pass changed in memory), then
// queues it. Records are sent by at most historySenders goroutines, never
// in a reconcile: a slow or failing coordinator delays no pass. Each run
// has at most one record waiting: a newer one replaces it, keeping the
// heavy fields of a full one it replaces. Once the coordinator has
// acknowledged a record, the sender writes status.history (lastRecorded,
// and finalRecorded for the final record) with a merge patch of those
// fields alone; its watch event brings the run back. A failed record (or
// status write) is logged and the run's next record waits for a backoff.
// Runs there when the operator starts and never recorded (no
// status.history) get their first record, full, in their first pass; a
// finished one's is final at once.
//
// The program metrics of the nodes, which only the coordinator knows, come
// with its run status (coordapi.RunStatus.NodeMetrics): each read is
// merged, per node and name, into those kept in memory for its records
// (keepMetrics), so an empty or partial read wipes nothing.

// historyHeartbeat is how often a live run is recorded when nothing changes.
const historyHeartbeat = 60 * time.Second

// historyTimeout bounds each record call, and the status write after it.
const historyTimeout = 5 * time.Second

// historyGiveUp is how long the final record of a Run being deleted may
// fail, from its first failed attempt after the deletion began, and at
// most from the deletion itself, before the operator drops the Run's
// history finalizer without it.
const historyGiveUp = 10 * time.Minute

// finalHoldMax is how long the final record of a terminal run is held for
// its last numbers, from the first pass of this process that held it: past
// it, a wind-down that never succeeds (the API refuses its writes, say)
// leaves the run with a final record of the numbers in its status.
const finalHoldMax = 10 * time.Minute

// historySenders is how many records are sent at once.
const historySenders = 4

// historyAckPoll is how often a terminal run whose final record is queued
// is looked at again until its acknowledgement is stored: a failed send
// must be tried again even if no event brings the run back.
const historyAckPoll = time.Second

// historyMemo is what the operator remembers of the records of each run,
// and the queue of records to send. Memory: an operator that restarts
// records each live run once more, in full.
type historyMemo struct {
	mu sync.Mutex
	m  map[types.NamespacedName]historyEntry
	// queue holds the runs with a record waiting and no send in flight;
	// active counts the sender goroutines.
	queue  []types.NamespacedName
	active int
}

type historyEntry struct {
	uid types.UID
	// metrics are the newest program metrics read, by node and name.
	metrics map[string]map[string]float64

	// What the newest record queued said: the phases (phasesOf; empty:
	// none, or unknown after a failure), whether a full record with the
	// frozen spec was queued, whether it was final, when it was made.
	sentPhases string
	sentSpec   bool
	sentFinal  bool
	sentAt     time.Time
	// ackedSpec: a full record with the frozen spec was acknowledged.
	ackedSpec bool

	// pending is the record waiting to be sent; queued: the run is in
	// historyMemo.queue; inflight: a sender is sending its record.
	pending  *history.Record
	queued   bool
	inflight bool

	// failures counts the failed records since the last acknowledged one;
	// none is made before retryAt.
	failures int
	retryAt  time.Time

	// heldSince is when the final record was first held (holdFinal);
	// heldOver: finalHoldMax has passed since, and it was logged.
	heldSince time.Time
	heldOver  bool

	// deleting: the run is being deleted (finalizeRun); lostSince is when
	// its final record first failed since, the start of historyGiveUp.
	deleting  bool
	lostSince time.Time
}

// get is the entry of the run; zero (with uid) when there is none.
func (m *historyMemo) get(key types.NamespacedName, uid types.UID) historyEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.entryLocked(key, uid)
}

func (m *historyMemo) entryLocked(key types.NamespacedName, uid types.UID) historyEntry {
	if e, ok := m.m[key]; ok && e.uid == uid {
		return e
	}
	return historyEntry{uid: uid}
}

func (m *historyMemo) putLocked(key types.NamespacedName, e historyEntry) {
	if m.m == nil {
		m.m = map[types.NamespacedName]historyEntry{}
	}
	m.m[key] = e
}

// keepMetrics merges the program metrics a read of the run's status
// returned into those remembered, per node and name: a value read replaces
// the one kept, and a node or name the read lacks (an empty or partial
// read, as from a coordinator that restarted or a run whose ownership
// moved) keeps its value. The maps are copied: neither the read nor a map
// already put in a record is changed.
func (m *historyMemo) keepMetrics(key types.NamespacedName, uid types.UID, metrics map[string]map[string]float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entryLocked(key, uid)
	if len(metrics) == 0 {
		return
	}
	merged := make(map[string]map[string]float64, max(len(e.metrics), len(metrics)))
	for node, vals := range e.metrics {
		merged[node] = vals
	}
	for node, vals := range metrics {
		if len(vals) == 0 {
			continue
		}
		next := make(map[string]float64, len(merged[node])+len(vals))
		maps.Copy(next, merged[node])
		maps.Copy(next, vals)
		merged[node] = next
	}
	e.metrics = merged
	m.putLocked(key, e)
}

// markDeleting notes that the run is being deleted and returns its entry.
func (m *historyMemo) markDeleting(key types.NamespacedName, uid types.UID) historyEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entryLocked(key, uid)
	e.deleting = true
	m.putLocked(key, e)
	return e
}

// forget drops a run that is gone, and its waiting record.
func (m *historyMemo) forget(key types.NamespacedName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, key)
}

// idle reports whether no record is waiting or being sent.
func (m *historyMemo) idle() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active == 0 && len(m.queue) == 0
}

// phasesOf is the phase of the run and of each of its nodes, as one string.
func phasesOf(st v1alpha1.RunStatus) string {
	var b strings.Builder
	b.WriteString(string(st.Phase))
	for _, n := range st.Nodes {
		b.WriteString(";" + n.ID + "=" + string(n.Phase))
	}
	return b.String()
}

// historyDue reports whether a record of run is due at now and whether it
// is full; when none is due, next is when one is (zero: none expected).
func historyDue(run *v1alpha1.Run, mem historyEntry, now time.Time) (due, full bool, next time.Time) {
	st := &run.Status
	h := st.History
	switch {
	case (h != nil && h.FinalRecorded) || mem.sentFinal:
		return false, false, time.Time{}
	case now.Before(mem.retryAt):
		return false, false, mem.retryAt
	case terminal(st.Phase):
		// The final numbers come with the release; it is not waited for
		// longer than a heartbeat.
		if at := endOf(run).Add(historyHeartbeat); !st.CoordinatorReleased && now.Before(at) {
			return false, false, at
		}
		return true, true, time.Time{}
	}
	full = st.PipelineSpec != nil && !mem.sentSpec
	if mem.sentAt.IsZero() && (h == nil || h.LastRecorded == nil) {
		return true, true, time.Time{}
	}
	if full || mem.sentPhases != phasesOf(*st) {
		return true, full, time.Time{}
	}
	last := mem.sentAt
	if h != nil && h.LastRecorded != nil && h.LastRecorded.After(last) {
		last = h.LastRecorded.Time
	}
	at := last.Add(historyHeartbeat)
	if !now.Before(at) {
		return true, false, time.Time{}
	}
	return false, false, at
}

// holdFinal reports whether no record of run, a stored object, may be made
// by this pass because last says that run lacks its last numbers. It holds
// for at most finalHoldMax in all, whatever the reasons.
func (r *RunReconciler) holdFinal(ctx context.Context, run *v1alpha1.Run, last lastNumbers) bool {
	if last == numbersHeld || finalRecorded(run) {
		return false
	}
	m, key, now := &r.history, client.ObjectKeyFromObject(run), r.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entryLocked(key, run.UID)
	if e.heldSince.IsZero() {
		e.heldSince = now
	}
	hold := now.Before(e.heldSince.Add(finalHoldMax))
	if !hold && !e.heldOver {
		e.heldOver = true
		log.FromContext(ctx).Info("run history: final record made of the numbers in status: the run could not be wound down",
			"namespace", run.Namespace, "run", run.Name, "heldSince", e.heldSince.UTC().Format(time.RFC3339))
	}
	m.putLocked(key, e)
	return hold
}

// historyPass queues the record of run, a stored object, when one is due
// and returns res with a wake-up for the next one.
func (r *RunReconciler) historyPass(ctx context.Context, run *v1alpha1.Run, res ctrl.Result) ctrl.Result {
	key := client.ObjectKeyFromObject(run)
	now := r.now()
	due, full, next := historyDue(run, r.history.get(key, run.UID), now)
	if due {
		if err := r.recordHistory(ctx, run, full); err != nil {
			log.FromContext(ctx).Info("run history: record not queued", "run", run.Name, "error", err.Error())
		}
		_, _, next = historyDue(run, r.history.get(key, run.UID), now)
	}
	if next.IsZero() && r.history.get(key, run.UID).sentFinal &&
		(run.Status.History == nil || !run.Status.History.FinalRecorded) {
		next = now.Add(historyAckPoll)
	}
	if next.IsZero() {
		return res
	}
	d := max(next.Sub(now), time.Millisecond)
	if res.RequeueAfter <= 0 || d < res.RequeueAfter {
		res.RequeueAfter = d
	}
	return res
}

// recordHistory builds the record of run as it is now (full: with its
// frozen spec, resolved nodes and params) and queues it for the senders,
// replacing a record of the run still waiting (whose heavy fields a slim
// one keeps). It does not wait for the coordinator; the sender writes
// status.history once the record is acknowledged. run must be a stored
// object, but for what finalRecord changes.
func (r *RunReconciler) recordHistory(ctx context.Context, run *v1alpha1.Run, full bool) error {
	if r.Cfg.Coord == nil {
		return fmt.Errorf("run %s/%s: no coordinator to record its history with", run.Namespace, run.Name)
	}
	key := client.ObjectKeyFromObject(run)
	now := r.now()
	mem := r.history.get(key, run.UID)
	rec := history.FromRun(run, r.namespaceLabels(ctx, run.Namespace), r.paramsSchema(ctx, run), mem.metrics, full, now)
	rec.PipelineGeneration = run.Status.PipelineGeneration
	phases, spec := phasesOf(run.Status), full && run.Status.PipelineSpec != nil

	m := &r.history
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entryLocked(key, run.UID)
	if e.pending != nil {
		rec = mergeRecords(*e.pending, rec)
	}
	e.pending = &rec
	e.sentPhases, e.sentSpec, e.sentFinal, e.sentAt = phases, e.sentSpec || spec, rec.Final, now
	if !e.inflight && !e.queued {
		e.queued = true
		m.queue = append(m.queue, key)
	}
	m.putLocked(key, e)
	if m.active < historySenders {
		m.active++
		go r.historySender()
	}
	return nil
}

// mergeRecords is newer, which replaces older before older was sent, with
// the heavy fields of older when only older is full (they are frozen: the
// same in both).
func mergeRecords(older, newer history.Record) history.Record {
	if older.Full && !newer.Full {
		newer.Full = true
		newer.PipelineSpec, newer.Resolved, newer.Params = older.PipelineSpec, older.Resolved, older.Params
	}
	return newer
}

// historySender sends the queued records, one run at a time, until the
// queue is empty.
func (r *RunReconciler) historySender() {
	m := &r.history
	for {
		m.mu.Lock()
		if len(m.queue) == 0 {
			m.active--
			m.mu.Unlock()
			return
		}
		key := m.queue[0]
		m.queue = m.queue[1:]
		e, ok := m.m[key]
		if !ok || e.pending == nil {
			if ok {
				e.queued = false
				m.m[key] = e
			}
			m.mu.Unlock()
			continue
		}
		rec, uid := *e.pending, e.uid
		e.pending, e.queued, e.inflight = nil, false, true
		m.m[key] = e
		m.mu.Unlock()

		err := r.deliver(key, uid, rec)
		if err != nil {
			log.Log.WithName("history").Info("run history: record not sent; retried later",
				"namespace", key.Namespace, "run", key.Name, "error", err.Error())
		}

		m.mu.Lock()
		if e, ok := m.m[key]; ok && e.uid == uid {
			e.inflight = false
			if err == nil {
				e.failures, e.retryAt = 0, time.Time{}
				e.ackedSpec = e.ackedSpec || (rec.Full && rec.PipelineSpec != nil)
			} else {
				e.failures++
				e.retryAt = r.now().Add(r.historyBackoff(e.failures))
				if rec.Final && e.deleting && e.lostSince.IsZero() {
					e.lostSince = r.now()
				}
				if e.pending == nil {
					// What was sent is not known to be kept: the next
					// record says it again.
					e.sentPhases, e.sentSpec, e.sentFinal = "", e.ackedSpec, false
				}
			}
			if e.pending != nil && !e.queued {
				e.queued = true
				m.queue = append(m.queue, key)
			}
			m.m[key] = e
		}
		m.mu.Unlock()
	}
}

// deliver sends rec, the record of the run key with uid, and once the
// coordinator has acknowledged it writes status.history: lastRecorded, and
// finalRecorded for a final record (never unset). The merge patch names
// the run's uid, so a new run of the same name is not written.
func (r *RunReconciler) deliver(key types.NamespacedName, uid types.UID, rec history.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), historyTimeout)
	defer cancel()
	if err := r.Cfg.Coord.RecordRun(ctx, rec); err != nil {
		return fmt.Errorf("run %s/%s: recording its history: %w", key.Namespace, key.Name, err)
	}
	h := map[string]any{"lastRecorded": rec.RecordedAt.UTC().Format(time.RFC3339)}
	if rec.Final {
		h["finalRecorded"] = true
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"uid": uid},
		"status":   map[string]any{"history": h},
	})
	if err != nil {
		return err
	}
	run := &v1alpha1.Run{}
	run.Namespace, run.Name = key.Namespace, key.Name
	if err := r.Status().Patch(ctx, run, client.RawPatch(types.MergePatchType, patch)); err != nil {
		return fmt.Errorf("run %s/%s: storing status.history: %w", key.Namespace, key.Name, err)
	}
	return nil
}

// historyBackoff is the wait after the nth failed record in a row:
// BackoffMin doubled each time, at most BackoffMax and historyHeartbeat.
func (r *RunReconciler) historyBackoff(n int) time.Duration {
	lo, hi := r.Cfg.BackoffMin, min(r.Cfg.BackoffMax, historyHeartbeat)
	if lo <= 0 {
		lo = DefaultBackoffMin
	}
	if hi <= 0 {
		hi = historyHeartbeat
	}
	d := lo
	for i := 1; i < n && d < hi; i++ {
		d *= 2
	}
	return min(d, hi)
}

// namespaceLabels are the labels of namespace (its project and
// environment), read from the manager's cache; nil when it cannot be read.
func (r *RunReconciler) namespaceLabels(ctx context.Context, namespace string) map[string]string {
	var ns corev1.Namespace
	if err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return nil
	}
	return ns.Labels
}

// noSchema is the params schema of a pipeline that has none: known, and
// nothing in it is sensitive.
var noSchema = json.RawMessage(`{}`)

// paramsSchema is the params schema the record of run is masked with: its
// frozen pipeline spec's, else (before the start froze it) its Pipeline's,
// read now from the manager's cache, which the Pipeline controller fills;
// noSchema when the pipeline has none. nil when the Pipeline
// cannot be read: history.FromRun then fails closed.
func (r *RunReconciler) paramsSchema(ctx context.Context, run *v1alpha1.Run) json.RawMessage {
	of := func(ps *v1alpha1.PipelineSpec) json.RawMessage {
		if raw := rawJSON(ps.Params); len(raw) > 0 {
			return raw
		}
		return noSchema
	}
	if ps := run.Status.PipelineSpec; ps != nil {
		return of(ps)
	}
	var p v1alpha1.Pipeline
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PipelineRef.Name}, &p); err != nil {
		return nil
	}
	return of(&p.Spec)
}

// msgDeleted is the message of the final record of a Run deleted before
// it ended.
const msgDeleted = "deleted"

// The history finalizer (names.HistoryFinalizer) is on every Run: the
// first pass puts it there (ensureMeta). It holds the deletion of a Run,
// whoever deletes it (the cleanup below, a Queue's keepRuns, kubectl, the
// deletion of its namespace), until its final record is acknowledged
// (status.history.finalRecorded). A Run deleted before it ended gets a
// final record of its own: phase cancelled, message msgDeleted, ended at
// its deletion. One deleted after it ended but before its release is read
// once more for its last numbers (withLastNumbers). The final record is
// sent by the senders like any other: beyond that one short read no pass
// waits for the coordinator. Should the final record keep failing
// for historyGiveUp from its first failure since the deletion began, or
// historyGiveUp pass since the deletion itself (whether or not a send was
// tried: the senders may all be busy, or the operator restarted and lost
// the first clock, which is in memory), the finalizer is dropped without
// it, logged and counted (runnel_history_lost_total): a broken coordinator
// or bucket never holds the removal of a namespace for longer.
//
// Before the finalizer goes, a run the coordinator was never told about
// (not CoordinatorReleased: deleted live, or before its wind-down) is
// dropped from the coordinator's memory (Evict without an ended object),
// and with it its program metrics; its objects in the bucket are left to
// the coordinator's sweep of runs nobody reported.

// finalizeRun is the pass over a Run being deleted, run a stored object.
func (r *RunReconciler) finalizeRun(ctx context.Context, run *v1alpha1.Run) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(run, names.HistoryFinalizer) {
		return ctrl.Result{}, nil
	}
	key := client.ObjectKeyFromObject(run)
	now := r.now()
	mem := r.history.markDeleting(key, run.UID)
	recorded := finalRecorded(run)
	lost := !recorded && (r.Cfg.Coord == nil ||
		(!mem.lostSince.IsZero() && !now.Before(mem.lostSince.Add(historyGiveUp))) ||
		!now.Before(run.DeletionTimestamp.Add(historyGiveUp)))
	if !recorded && !lost {
		return ctrl.Result{RequeueAfter: r.finalRecord(ctx, run, mem, now)}, nil
	}
	if err := r.releaseDeleted(ctx, run, lost, now); err != nil {
		return ctrl.Result{}, err
	}
	orig := run.DeepCopy()
	controllerutil.RemoveFinalizer(run, names.HistoryFinalizer)
	if err := r.Patch(ctx, run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if lost {
		log.FromContext(ctx).Info("run history: final record not stored; history finalizer removed without it",
			"run", run.Name, "deletedAt", run.DeletionTimestamp.Time, "failingSince", mem.lostSince)
		r.Cfg.Metrics.historyLost(ctx)
	}
	return ctrl.Result{}, nil
}

// finalRecord queues the final record of run, being deleted, unless one is
// queued or in flight or a failed one waits for its backoff, and returns
// when to look at run again.
func (r *RunReconciler) finalRecord(ctx context.Context, run *v1alpha1.Run, mem historyEntry, now time.Time) time.Duration {
	key := client.ObjectKeyFromObject(run)
	if !mem.sentFinal && !now.Before(mem.retryAt) {
		rec := run
		if !terminal(run.Status.Phase) {
			rec = run.DeepCopy()
			rec.Status.Phase = v1alpha1.RunCancelled
			rec.Status.Message = msgDeleted
			end := *run.DeletionTimestamp
			rec.Status.CompletionTime = &end
			stampNodeEnds(&rec.Status, end.Time)
		} else if !run.Status.CoordinatorReleased {
			rec = r.withLastNumbers(ctx, run, now)
		}
		if err := r.recordHistory(ctx, rec, true); err != nil {
			log.FromContext(ctx).Info("run history: final record not queued", "run", run.Name, "error", err.Error())
		}
		mem = r.history.get(key, run.UID)
	}
	next := historyAckPoll
	if mem.retryAt.After(now) {
		next = mem.retryAt.Sub(now)
	}
	if !mem.lostSince.IsZero() {
		next = min(next, mem.lostSince.Add(historyGiveUp).Sub(now))
	}
	next = min(next, run.DeletionTimestamp.Add(historyGiveUp).Sub(now))
	return max(next, time.Millisecond)
}

// withLastNumbers is run, terminal, being deleted and not released, with
// the numbers of one more read, which is bounded by the short timeout and
// not made while the breaker is open; run itself when there is none. They
// are not stored: the run is going, and a record made again reads again.
func (r *RunReconciler) withLastNumbers(ctx context.Context, run *v1alpha1.Run, now time.Time) *v1alpha1.Run {
	w := &apiWorld{r: r, run: run}
	if r.Cfg.Coord == nil || now.Before(w.finalReadBlockedUntil()) {
		return run
	}
	st, found, err := w.progressStatus(ctx)
	if err != nil {
		w.blockProgress(now, ProgressInterval(r.running.Load()))
	}
	if err != nil || !found {
		return run
	}
	out := run.DeepCopy()
	out.Status = progress.Apply(run.Status, st, now)
	return out
}

// releaseDeleted drops run, being deleted, from the coordinator's memory
// unless it was released. A failure is an error (retried), except once
// the final record was given up on (lost) or historyGiveUp has passed
// since the deletion: then it is logged and the finalizer goes anyway.
func (r *RunReconciler) releaseDeleted(ctx context.Context, run *v1alpha1.Run, lost bool, now time.Time) error {
	if run.Status.CoordinatorReleased || r.Cfg.Coord == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, historyTimeout)
	defer cancel()
	err := r.Cfg.Coord.Evict(ctx, run.Namespace, string(run.UID), nil)
	if err == nil {
		return nil
	}
	if lost || !now.Before(run.DeletionTimestamp.Add(historyGiveUp)) {
		log.FromContext(ctx).Info("run history: the coordinator was not told of the deleted run", "run", run.Name, "error", err.Error())
		return nil
	}
	return fmt.Errorf("run %s/%s: dropping the deleted run from the coordinator: %w", run.Namespace, run.Name, err)
}

// cleanUpEnded deletes run, a stored plain Run (not a Queue's: keepRuns
// decides for those) in a terminal phase, once KeepEndedRuns has passed
// since its end and its final record is stored, and returns res with a
// wake-up for when it is due. The finalizer then goes at once. Runs are
// deleted with the rights an enrolled namespace grants: in another one
// the Run is left alone, and the change of its namespace's state brings
// it back.
func (r *RunReconciler) cleanUpEnded(ctx context.Context, run *v1alpha1.Run, res ctrl.Result) (ctrl.Result, error) {
	keep := r.Cfg.KeepEndedRuns
	if keep <= 0 || !terminal(run.Status.Phase) || queueOwned(run) || !finalRecorded(run) ||
		r.projectState(run.Namespace) != ProjectReady {
		return res, nil
	}
	now := r.now()
	if at := endOf(run).Add(keep); now.Before(at) {
		if d := at.Sub(now); res.RequeueAfter <= 0 || d < res.RequeueAfter {
			res.RequeueAfter = d
		}
		return res, nil
	}
	uid := run.UID
	err := r.Delete(ctx, run, client.Preconditions{UID: &uid})
	r.refused(run.Namespace, err)
	if err != nil && !apierrors.IsNotFound(err) {
		return res, r.settled(run.Namespace, fmt.Errorf("deleting run %s/%s after --keep-ended-runs: %w", run.Namespace, run.Name, err))
	}
	return res, nil
}

// queueOwned reports whether a Queue controls run.
func queueOwned(run *v1alpha1.Run) bool {
	o := metav1.GetControllerOf(run)
	return o != nil && o.Kind == queueKind && strings.HasPrefix(o.APIVersion, v1alpha1.GroupVersion.Group+"/")
}
