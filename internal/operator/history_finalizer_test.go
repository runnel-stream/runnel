package operator

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// gone reports whether the Run name of e no longer exists.
func (e *testEnv) gone(name string) bool {
	var run v1alpha1.Run
	return apierrors.IsNotFound(e.c.Get(e.ctx, e.key(name), &run))
}

// deleteRun deletes the Run name of e (its finalizers hold it).
func (e *testEnv) deleteRun(name string) {
	e.t.Helper()
	require.NoError(e.t, e.c.Delete(e.ctx, e.getRun(name)))
}

// endedRun creates a Run in a terminal phase, released, that ended at end,
// with status.history h.
func (e *testEnv) endedRun(name string, end time.Time, h *v1alpha1.HistoryStatus, mutate ...func(*v1alpha1.Run)) {
	e.t.Helper()
	e.createRun(name, "", mutate...)
	run := e.getRun(name)
	spec := inlineSpec()
	at := metav1.NewTime(end)
	run.Status = v1alpha1.RunStatus{Phase: v1alpha1.RunSucceeded, StartTime: &at, CompletionTime: &at,
		CoordinatorReleased: true, PipelineSpec: &spec, History: h}
	require.NoError(e.t, e.c.Status().Update(e.ctx, run))
}

// TestFinalizerAdded: the first pass over a new Run puts the history
// finalizer on it, and the start goes on in the same pass.
func TestFinalizerAdded(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	e.createPipeline(inlineSpec())
	e.createRun(runName, "")
	r := e.reconciler()
	e.reconcileN(r, runName, 1)
	run := e.getRun(runName)
	require.True(t, controllerutil.ContainsFinalizer(run, names.HistoryFinalizer))
	require.Equal(t, v1alpha1.RunRunning, run.Status.Phase, "the finalizer costs the start no pass")
}

// TestFinalizerRemovedAfterFinal: a finished Run whose final record is
// stored loses the finalizer at once when it is deleted.
func TestFinalizerRemovedAfterFinal(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.wakeUntil(func() bool {
		h := s.getRun(runName).Status.History
		return h != nil && h.FinalRecorded
	})
	before := len(s.coord.Records())
	evicts := s.evictCalls()
	s.deleteRun(runName)
	s.passOK()
	require.True(t, s.gone(runName))
	require.Len(t, s.coord.Records(), before, "no record more")
	require.Equal(t, evicts, s.evictCalls(), "a released run is not released again")
}

// TestFinalizerGivesUp: with the coordinator refusing every record, a Run
// being deleted keeps its finalizer for 10 minutes from the first failed
// final record, then loses it, counted in runnel_history_lost_total.
func TestFinalizerGivesUp(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	s := newSupEnvOf(t, inlineSpec(), "", func(e *testEnv) { e.cfg.Metrics = m })
	s.r.Cfg.Metrics = m
	s.passOK()
	s.coord.FailRecord(errCoordDown)
	s.deleteRun(runName)
	s.passOK()
	require.Positive(t, s.coord.RecordFails())
	for range 9 {
		s.clock.Advance(time.Minute)
		res := s.passOK()
		require.Positive(t, res.RequeueAfter)
		require.False(t, s.gone(runName), "held while the give-up has not passed")
	}
	_, found := intValue(collect(), names.HistoryLostMetric)
	require.False(t, found)
	s.clock.Advance(time.Minute)
	s.passOK()
	require.True(t, s.gone(runName))
	n, _ := intValue(collect(), names.HistoryLostMetric)
	require.Equal(t, int64(1), n)
}

// TestLiveRunDeletedGetsFinalRecord: a Running run that is deleted gets a
// final, full record, phase cancelled, message "deleted", without waiting
// for its pods; the coordinator is told to drop it; then the finalizer goes.
func TestLiveRunDeletedGetsFinalRecord(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.passOK()
	s.deleteRun(runName)
	s.passOK() // queues the final record; its acknowledgement writes status
	recs := s.coord.Records()
	final := recs[len(recs)-1]
	require.True(t, final.Final)
	require.True(t, final.Full)
	require.NotNil(t, final.PipelineSpec)
	require.Equal(t, history.PhaseCancelled, final.Phase)
	require.Equal(t, "deleted", final.Message)
	require.NotNil(t, final.EndedAt)
	require.True(t, s.getRun(runName).Status.History.FinalRecorded)

	evicts := s.evictCalls()
	s.passOK()
	require.True(t, s.gone(runName))
	require.Equal(t, evicts+1, s.evictCalls(), "the coordinator drops the run")
	ended := s.coord.ended[len(s.coord.ended)-1]
	require.Nil(t, ended, "no ended object for a deleted run")
}

// TestPlainRunDeletedAfterKeep: a plain Run is deleted --keep-ended-runs
// after its end once its final record is stored; one not recorded is kept,
// and so is one that ended more recently (woken for it).
func TestPlainRunDeletedAfterKeep(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	e, _ := newTestEnv(t, func(c *Config) { c.Now = clock.Now; c.KeepEndedRuns = 24 * time.Hour })
	e.createPipeline(inlineSpec())
	recorded := &v1alpha1.HistoryStatus{FinalRecorded: true, LastRecorded: &metav1.Time{Time: clock.Now()}}
	e.endedRun("old", clock.Now().Add(-25*time.Hour), recorded)
	e.endedRun("recent", clock.Now().Add(-time.Hour), recorded)
	e.endedRun("unrecorded", clock.Now().Add(-25*time.Hour), nil)
	e.coord.FailRecord(errCoordDown)
	r := e.reconciler()

	e.reconcileN(r, "old", 2)
	require.True(t, e.gone("old"))

	res, err := r.Reconcile(e.ctx, ctrl.Request{NamespacedName: e.key("recent")})
	require.NoError(t, err)
	waitHistory(t, r)
	require.False(t, e.gone("recent"))
	require.InDelta(t, (23 * time.Hour).Seconds(), res.RequeueAfter.Seconds(), 1, "woken when it is due")

	e.reconcileN(r, "unrecorded", 2)
	require.False(t, e.gone("unrecorded"), "kept until its final record is stored")
	require.Nil(t, e.getRun("unrecorded").DeletionTimestamp)

	off, _ := newTestEnv(t, func(c *Config) { c.Now = clock.Now })
	off.createPipeline(inlineSpec())
	off.endedRun("old", clock.Now().Add(-25*time.Hour), recorded)
	off.reconcileN(off.reconciler(), "old", 2)
	require.False(t, off.gone("old"), "--keep-ended-runs=0 never deletes")
}

// TestQueueRunWaitsForFinal: a Queue's Run is deleted after keepRuns only
// once its final record is stored.
func TestQueueRunWaitsForFinal(t *testing.T) {
	t.Parallel()
	e := startDispatcher(t, true, nil)
	e.createPipeline(inlineSpec())
	q := e.createQueue("q", func(s *v1alpha1.QueueSpec) { s.KeepRuns = dur(0) })
	id := e.push(q, item("k", `{}`))[0]
	name := queue.RunName(q.Name, id, 1)
	e.waitExists(name)
	e.endRunUnrecorded(name, v1alpha1.RunSucceeded)
	e.waitReleased(name)
	e.waitItem(q, id, queue.StateDone)
	settled(10)
	require.Nil(t, e.getRun(name).DeletionTimestamp, "kept until the final record is stored")

	require.Eventually(t, func() bool {
		run := e.getRun(name)
		run.Status.History = &v1alpha1.HistoryStatus{FinalRecorded: true}
		return e.c.Status().Update(e.ctx, run) == nil
	}, waitTimeout, waitTick)
	e.waitGone(name)
}

// TestNamespaceDeletionNotBlocked: Runs deleted (as a namespace's deletion
// deletes them; envtest runs no namespace controller) while the
// coordinator refuses every record are gone once the give-up has passed,
// each counted lost.
func TestNamespaceDeletionNotBlocked(t *testing.T) {
	t.Parallel()
	clock := newTestClock()
	m, collect := testOperatorMetrics(t)
	e := startOperator(t, func(c *Config) { c.Now = clock.Now; c.Metrics = m })
	e.createPipeline(inlineSpec())
	runs := []*v1alpha1.Run{e.createRun("a", ""), e.createRun("b", "")}
	for _, run := range runs {
		e.waitPhase(run.Name, v1alpha1.RunRunning)
		e.waitRun(run.Name, "finalizer", func(r *v1alpha1.Run) bool {
			return controllerutil.ContainsFinalizer(r, names.HistoryFinalizer)
		})
	}
	e.coord.FailRecord(errCoordDown)
	require.NoError(t, e.c.DeleteAllOf(e.ctx, &v1alpha1.Run{}, client.InNamespace(e.ns)))
	// A record that failed before the deletion waits for its backoff on
	// the test clock: moved on in small steps, far below the give-up.
	require.Eventually(t, func() bool {
		clock.Advance(100 * time.Millisecond)
		for _, run := range runs {
			if !slices.ContainsFunc(recordsOf(e.coord.Refused(), run.Name), func(r history.Record) bool {
				return r.Final && r.Phase == history.PhaseCancelled
			}) {
				return false
			}
		}
		return true
	}, waitTimeout, waitTick, "the final record of each run refused")
	time.Sleep(300 * time.Millisecond)
	for _, run := range runs {
		require.False(t, e.gone(run.Name), "held while the give-up has not passed")
	}
	clock.Advance(historyGiveUp + time.Second)
	for _, run := range runs {
		require.Eventually(t, func() bool { return e.gone(run.Name) }, waitTimeout, waitTick, run.Name)
	}
	n, _ := intValue(collect(), names.HistoryLostMetric)
	require.Equal(t, int64(2), n)
}

// TestFinalizerGivesUpAfterRestart: an operator that restarts (its memory
// of records empty) more than 10 minutes after a Run's deletion, with the
// coordinator hanging, drops the finalizer at once, counted lost: the
// bound runs from the deletion, not from a failed send it has not seen.
func TestFinalizerGivesUpAfterRestart(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	s := newSupEnvOf(t, inlineSpec(), "", func(e *testEnv) { e.cfg.Metrics = m })
	s.passOK()
	s.coord.HangRecord(true)
	t.Cleanup(func() { s.coord.HangRecord(false) })
	s.deleteRun(runName)
	s.clock.Advance(historyGiveUp + time.Minute)

	r := s.reconciler() // a restarted operator: nothing in memory
	r.Cfg.Metrics = m
	_, err := r.Reconcile(s.ctx, ctrl.Request{NamespacedName: s.key(runName)})
	require.NoError(t, err)
	require.True(t, s.gone(runName), "the give-up has passed since the deletion")
	n, _ := intValue(collect(), names.HistoryLostMetric)
	require.Equal(t, int64(1), n)
}

// TestFinalizerGivesUpWithSaturatedSenders: with every sender busy, the
// final record of a deleted Run waits in the queue and never fails; the
// finalizer still goes 10 minutes after the deletion, and no wake-up is
// set past that.
func TestFinalizerGivesUpWithSaturatedSenders(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	s := newSupEnvOf(t, inlineSpec(), "", func(e *testEnv) { e.cfg.Metrics = m })
	s.r.Cfg.Metrics = m
	s.passOK()
	s.r.history.mu.Lock()
	s.r.history.active = historySenders // every sender busy: none is started
	s.r.history.mu.Unlock()
	s.deleteRun(runName)
	deadline := s.getRun(runName).DeletionTimestamp.Add(historyGiveUp)
	pass := func() ctrl.Result {
		res, err := s.r.Reconcile(s.ctx, ctrl.Request{NamespacedName: s.key(runName)})
		require.NoError(t, err)
		return res
	}
	pass()
	for range 9 {
		s.clock.Advance(time.Minute)
		res := pass()
		require.Positive(t, res.RequeueAfter)
		require.LessOrEqual(t, res.RequeueAfter, max(deadline.Sub(s.clock.Now()), time.Millisecond))
		require.False(t, s.gone(runName), "held while the give-up has not passed")
	}
	s.clock.Set(deadline)
	pass()
	require.True(t, s.gone(runName))
	require.Zero(t, s.coord.RecordFails(), "no send ever failed")
	n, _ := intValue(collect(), names.HistoryLostMetric)
	require.Equal(t, int64(1), n)
}
