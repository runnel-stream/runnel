package operator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// The last port numbers of a run: what the coordinator answers once its
// nodes are done must be in status before the run is released, and in its
// final history record.

// lastBytes is what each port has released once the nodes are done.
const lastBytes = 77

// aboutRelease is in the log line of a release without the last numbers.
const aboutRelease = "without its last port numbers"

// portNumbers is the coordinator's view of the run: nothing released yet,
// or, once done, lastBytes on every port, all sealed and consumed.
func portNumbers(done bool) coordapi.RunStatus {
	var n uint64
	if done {
		n = lastBytes
	}
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		srcNode: {Attempt: 1, Done: done, Ports: []coord.PortStatus{{Name: "output", Released: n, Sealed: done}}},
		dstNode: {Attempt: 1, Done: done, InputPosition: n, Ports: []coord.PortStatus{{Name: "output", Released: n, Sealed: done}}},
	}}
}

// staleEnv is a supEnv whose status holds a reading from before anything
// was released, while the coordinator now answers the last numbers.
// onFinalWrite (nil: nothing) is called before each status update made once the run's
// terminal phase is stored, with its number from 1.
func staleEnv(t *testing.T, onFinalWrite func(s *supEnv, n int)) *supEnv {
	t.Helper()
	s := newSupEnv(t)
	s.passOK()
	s.coord.SetStatus(s.ns, string(s.run.UID), portNumbers(false))
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, []v1alpha1.PortStatus{{Name: "output"}}, s.node(srcNode).Ports, "a reading of nothing is stored")
	s.passOK()
	s.coord.SetStatus(s.ns, string(s.run.UID), portNumbers(true))
	if onFinalWrite != nil {
		n := 0
		s.r.Client = statusWrites{Client: s.c, n: &atomic.Int32{}, onWrite: func() {
			if s.getRun(runName).Status.Phase == v1alpha1.RunSucceeded {
				n++
				onFinalWrite(s, n)
			}
		}}
	}
	return s
}

// endStale ends both nodes and stores the terminal phase.
func (s *supEnv) endStale() {
	s.t.Helper()
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	s.passOK()
	require.Equal(s.t, v1alpha1.RunSucceeded, s.getRun(runName).Status.Phase)
}

// requireStoredBeforeEvict makes every eviction check that status holds
// the coordinator's last numbers.
func (s *supEnv) requireStoredBeforeEvict() {
	s.coord.OnEvict(func() {
		require.Equal(s.t, []v1alpha1.PortStatus{{Name: "output", Bytes: lastBytes, Sealed: true}}, s.node(srcNode).Ports,
			"evicted before the last numbers were stored")
	})
}

// finalRecords are the final records accepted so far.
func (s *supEnv) finalRecords() []history.Record {
	var out []history.Record
	for _, r := range s.coord.Records() {
		if r.Final {
			out = append(out, r)
		}
	}
	return out
}

// requireLastNumbers drives the run until its final record is stored and
// checks that there is one, with the coordinator's last numbers.
func (s *supEnv) requireLastNumbers() {
	s.t.Helper()
	s.wakeUntil(func() bool { return finalRecorded(s.getRun(runName)) })
	require.True(s.t, s.getRun(runName).Status.CoordinatorReleased)
	finals := s.finalRecords()
	require.Len(s.t, finals, 1)
	src, dst := nodeRecordOf(finals[0], srcNode), nodeRecordOf(finals[0], dstNode)
	require.Len(s.t, src.Ports, 1)
	require.EqualValues(s.t, lastBytes, src.Ports[0].Bytes)
	require.True(s.t, src.Ports[0].Sealed)
	require.EqualValues(s.t, lastBytes, *dst.InputBytes)
}

// markItemDone patches the run as the queue dispatcher does once the
// item's end is recorded.
func (s *supEnv) markItemDone(value string) {
	run := &v1alpha1.Run{}
	run.Namespace, run.Name = s.ns, runName
	require.NoError(s.t, s.c.Patch(s.ctx, run, client.RawPatch(types.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"`+names.AnnotationQueueItemState+`":"`+value+`"}}}`))))
}

// logLines collects what the passes of s log from now on; the returned
// function is the lines so far that contain about.
func (s *supEnv) logLines(about string) func() []string {
	var mu sync.Mutex
	var lines []string
	s.ctx = log.IntoContext(s.ctx, funcr.New(func(_, args string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, args)
	}, funcr.Options{}))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for _, l := range lines {
			if strings.Contains(l, about) {
				out = append(out, l)
			}
		}
		return out
	}
}

// TestFinalRecordHasLastNumbers: with nobody in the way, the final record
// carries what the coordinator answered last.
func TestFinalRecordHasLastNumbers(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.requireStoredBeforeEvict()
	s.endStale()
	s.requireLastNumbers()
}

// TestFinalProgressSurvivesQueueWrite: the dispatcher's patch lands
// between the final read and its write: the write conflicts, and the next
// pass reads and stores again before the run is released.
func TestFinalProgressSurvivesQueueWrite(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, func(s *supEnv, n int) {
		if n == 1 {
			s.markItemDone("done")
		}
	})
	s.requireStoredBeforeEvict()
	s.endStale()
	reads := s.runStatusCalls()
	_, err := s.pass()
	require.True(t, apierrors.IsConflict(err), "%v", err)
	require.Zero(t, s.evictCalls(), "not released on a failed write")
	s.requireLastNumbers()
	require.Equal(t, reads+2, s.runStatusCalls(), "read again after the conflict")
}

// TestFinalProgressSurvivesHistoryWrite: the same with the operator's own
// history sender, whose acknowledged record of an earlier phase writes
// status.history in between.
func TestFinalProgressSurvivesHistoryWrite(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, func(s *supEnv, n int) {
		if n == 1 {
			s.coord.HangRecord(false)
			waitHistory(s.t, s.r)
		}
	})
	s.requireStoredBeforeEvict()
	reconcile := func() error { // without waiting for the senders
		_, err := s.r.Reconcile(s.ctx, ctrl.Request{NamespacedName: s.key(runName)})
		return err
	}
	s.finish(srcNode, 1, 0)
	s.passOK()
	s.clock.Advance(time.Second) // lastRecorded is stored to the second
	s.coord.HangRecord(true)
	require.NoError(t, reconcile()) // the record of src Succeeded is in flight
	s.finish(dstNode, 1, 0)
	require.NoError(t, reconcile()) // stores Succeeded
	err := reconcile()
	require.True(t, apierrors.IsConflict(err), "%v", err)
	s.requireLastNumbers()
}

// TestFinalProgressPersistentConflict: while every write conflicts, each
// pass fails (so the queue backs off), the run is not released, and no
// final record is made of the old numbers, not even past the heartbeat.
func TestFinalProgressPersistentConflict(t *testing.T) {
	t.Parallel()
	busy := true
	s := staleEnv(t, func(s *supEnv, n int) {
		if busy {
			s.markItemDone(strings.Repeat("x", n))
		}
	})
	s.requireStoredBeforeEvict()
	s.endStale()
	for range 6 {
		_, err := s.pass()
		require.True(t, apierrors.IsConflict(err), "%v", err)
		s.clock.Advance(historyHeartbeat / 4)
	}
	require.Zero(t, s.evictCalls())
	require.Empty(t, s.finalRecords())
	busy = false
	s.requireLastNumbers()
}

// TestFinalProgressWaitsForBreaker: another run's failed read holds the
// breaker when the run ends: the run waits for it, then is read.
func TestFinalProgressWaitsForBreaker(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.requireStoredBeforeEvict()
	s.endStale()
	calls := s.runStatusCalls()
	(&apiWorld{r: s.r, run: s.run}).blockProgress(s.clock.Now(), ProgressInterval(0))
	res := s.passOK()
	require.Equal(t, ProgressInterval(0), res.RequeueAfter, "woken when the breaker allows a read")
	require.Equal(t, calls, s.runStatusCalls())
	require.False(t, s.getRun(runName).Status.CoordinatorReleased)
	s.requireLastNumbers()
}

// TestFinalProgressRetriesFailedRead: a final read that fails, or passes
// its timeout, is made again, and its numbers are stored.
func TestFinalProgressRetriesFailedRead(t *testing.T) {
	t.Parallel()
	for name, broken := range map[string]func(s *supEnv, on bool){
		"fails": func(s *supEnv, on bool) {
			if on {
				s.coord.FailStatus(errors.New("connection refused"))
			} else {
				s.coord.FailStatus(nil)
			}
		},
		"times out": func(s *supEnv, on bool) { s.coord.BlockStatus(on) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			s.requireStoredBeforeEvict()
			s.endStale()
			broken(s, true)
			for range 2 {
				res := s.passOK()
				require.Equal(t, ProgressInterval(0), res.RequeueAfter)
				require.False(t, s.getRun(runName).Status.CoordinatorReleased)
				s.clock.Advance(res.RequeueAfter)
			}
			broken(s, false)
			s.requireLastNumbers()
		})
	}
}

// TestFinalProgressDelaysTheReleaseAtMostTheBound: reads that keep failing
// change nothing about the phase and hold the release for finalReadBound
// after the run's end, no longer; then the run is released with the
// numbers it has, one log line says so, and its final record follows.
func TestFinalProgressDelaysTheReleaseAtMostTheBound(t *testing.T) {
	t.Parallel()
	require.Less(t, finalReadBound, historyHeartbeat, "the release comes before the final record stops waiting for it")
	s := staleEnv(t, nil)
	lines := s.logLines(aboutRelease)
	s.coord.FailStatus(errors.New("connection refused"))
	s.endStale()
	end := s.getRun(runName).Status.CompletionTime.Time
	at := s.wakeUntil(func() bool {
		released := s.getRun(runName).Status.CoordinatorReleased
		if !released {
			require.Empty(t, s.finalRecords())
			require.Empty(t, lines())
		}
		return released
	})
	require.Equal(t, finalReadBound, at.Sub(end))
	require.Equal(t, 1, s.evictCalls())
	require.Len(t, lines(), 1)
	require.Contains(t, lines()[0], `"run"="`+runName+`"`)
	require.Contains(t, lines()[0], "connection refused")

	s.wakeUntil(func() bool { return finalRecorded(s.getRun(runName)) })
	require.Len(t, s.finalRecords(), 1)
	require.Len(t, lines(), 1)
}

// TestFinalProgressBreakerPastTheBound: a breaker still open at the bound
// holds the run no longer; the log line names it.
func TestFinalProgressBreakerPastTheBound(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	lines := s.logLines(aboutRelease)
	s.endStale()
	end := s.getRun(runName).Status.CompletionTime.Time
	calls := s.runStatusCalls()
	(&apiWorld{r: s.r, run: s.run}).blockProgress(end.Add(finalReadBound-time.Second), time.Hour)
	at := s.wakeUntil(func() bool { return s.getRun(runName).Status.CoordinatorReleased })
	require.Equal(t, finalReadBound, at.Sub(end))
	require.Equal(t, calls, s.runStatusCalls())
	require.Len(t, lines(), 1)
	require.Contains(t, lines()[0], "paused")
}

// TestFinalProgressNotFound: a coordinator that does not know the run (it
// restarted) has answered: nothing is stored, and the run is released at
// once.
func TestFinalProgressNotFound(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	lines := s.logLines(aboutRelease)
	s.endStale()
	s.coord.DropStatus(s.ns, string(s.run.UID))
	before := s.node(srcNode)
	calls := s.runStatusCalls()
	s.passOK()
	require.True(t, s.getRun(runName).Status.CoordinatorReleased)
	require.Equal(t, calls+1, s.runStatusCalls())
	require.Equal(t, before, s.node(srcNode))
	require.Empty(t, lines())
}

// TestFinalRecordAfterLateWindDown: an operator that comes back more than
// a heartbeat after the end reads the last numbers and stores them; the
// final record is made of those, not of the run as it was before that
// pass, also when a write of that pass conflicts.
func TestFinalRecordAfterLateWindDown(t *testing.T) {
	t.Parallel()
	for name, conflict := range map[string]bool{"stored at once": false, "after a conflict": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			s.requireStoredBeforeEvict()
			s.endStale()
			s.clock.Advance(2 * historyHeartbeat)
			s.r = s.reconciler()
			if conflict {
				hit := false
				s.r.Client = statusWrites{Client: s.c, n: &atomic.Int32{}, onWrite: func() {
					if !hit {
						hit = true
						s.markItemDone("done")
					}
				}}
				_, err := s.pass()
				require.True(t, apierrors.IsConflict(err), "%v", err)
			}
			s.requireLastNumbers()
		})
	}
}

// TestDeletedWhileFinalReadWaits: a run deleted while its final read is
// being retried is not held by it: its final record is made at once of
// the numbers in status, and the coordinator drops it.
func TestDeletedWhileFinalReadWaits(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.endStale()
	s.coord.FailStatus(errors.New("connection refused"))
	s.passOK()
	require.False(t, s.getRun(runName).Status.CoordinatorReleased)
	s.deleteRun(runName)
	s.passOK()
	finals := s.finalRecords()
	require.Len(t, finals, 1)
	require.Equal(t, history.PhaseSucceeded, finals[0].Phase, "it had ended")
	require.Equal(t, []history.PortRecord{{Name: "output"}}, nodeRecordOf(finals[0], srcNode).Ports, "as stored")
	s.passOK()
	require.True(t, s.gone(runName))
	require.Equal(t, 1, s.evictCalls())
}

// TestDeletedRunIsReadOnceMore: a run deleted while its final read waits
// is read once more, when the breaker allows, for its final record.
func TestDeletedRunIsReadOnceMore(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.endStale()
	s.coord.FailStatus(errors.New("connection refused"))
	s.passOK()
	s.coord.FailStatus(nil)
	s.clock.Advance(ProgressInterval(0))
	s.deleteRun(runName)
	reads := s.runStatusCalls()
	s.passOK()
	finals := s.finalRecords()
	require.Len(t, finals, 1)
	require.Equal(t, []history.PortRecord{{Name: "output", Bytes: lastBytes, Sealed: true}}, nodeRecordOf(finals[0], srcNode).Ports)
	s.passOK()
	require.True(t, s.gone(runName))
	require.Equal(t, reads+1, s.runStatusCalls(), "one read")
}

// TestFinalRecordWaitsForSyncingProject: an operator that comes back more
// than a heartbeat after the end first finds the namespace's pod cache
// syncing: no final record is made of the old numbers meanwhile. One made
// for a namespace that is not enrolled does not wait.
func TestFinalRecordWaitsForSyncingProject(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		state ProjectState
		waits bool
	}{"syncing": {ProjectSyncing, true}, "no access": {ProjectNoAccess, false}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			s.endStale()
			s.clock.Advance(2 * historyHeartbeat)
			s.r = s.reconciler()
			p := &Projects{}
			p.init()
			p.projects[s.ns] = &project{state: c.state}
			s.r.Projects = p
			for range 3 {
				s.passOK()
			}
			if !c.waits {
				require.Len(t, s.finalRecords(), 1)
				return
			}
			require.Empty(t, s.finalRecords())
			s.r.Projects = nil // ready
			s.requireLastNumbers()
		})
	}
}

// TestFinalRecordAfterOperatorRestart is the same with a whole operator,
// whose Projects goes through its states by itself.
func TestFinalRecordAfterOperatorRestart(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.endStale()
	s.clock.Advance(2 * historyHeartbeat)
	ctx, cancel := context.WithCancel(s.ctx)
	s.ctx = ctx
	s.startOn(cancel, nil)
	s.waitRun(runName, "final record", finalRecorded)
	finals := s.finalRecords()
	require.Len(t, finals, 1)
	require.Equal(t, []history.PortRecord{{Name: "output", Bytes: lastBytes, Sealed: true}}, nodeRecordOf(finals[0], srcNode).Ports)
}

// brokenAPI is a client some of whose requests fail, while broken, with
// something other than a conflict.
type brokenAPI struct {
	client.Client
	broken       *atomic.Bool
	gets, writes bool // the reads of Runs, the status updates; else the pod lists
}

var errAPI = errors.New("etcdserver: request timed out")

func (c brokenAPI) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1alpha1.Run); ok && c.gets && c.broken.Load() {
		return errAPI
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c brokenAPI) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok && !c.gets && !c.writes && c.broken.Load() {
		return errAPI
	}
	return c.Client.List(ctx, list, opts...)
}

func (c brokenAPI) Status() client.SubResourceWriter {
	return brokenStatus{c.Client.Status(), c}
}

type brokenStatus struct {
	client.SubResourceWriter
	c brokenAPI
}

func (w brokenStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if w.c.writes && w.c.broken.Load() {
		return errAPI
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// TestFinalRecordWaitsForFailingWindDown: a wind-down that fails before the
// last numbers are stored, with whatever error, holds the final record past
// the heartbeat; it is made of the last numbers once the API recovers.
func TestFinalRecordWaitsForFailingWindDown(t *testing.T) {
	t.Parallel()
	for name, api := range map[string]brokenAPI{
		"status write": {writes: true}, "run read": {gets: true}, "pod list": {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			s.requireStoredBeforeEvict()
			s.endStale()
			api.Client, api.broken = s.c, &atomic.Bool{}
			api.broken.Store(true)
			if api.gets {
				s.r.apiReader = api // the cache still answers
			} else {
				s.r.Client = api
			}
			for range 6 {
				res, err := s.pass()
				require.ErrorIs(t, err, errAPI)
				require.Zero(t, res, "an error is requeued with backoff: no wake-up beside it")
				s.clock.Advance(historyHeartbeat / 4)
			}
			require.Empty(t, s.finalRecords())
			api.broken.Store(false)
			s.requireLastNumbers()
		})
	}
}

// TestFinalRecordHeldAtMostTheCeiling: a wind-down that never succeeds
// holds the final record for finalHoldMax; then it is made of the numbers
// in status, and one line is logged.
func TestFinalRecordHeldAtMostTheCeiling(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	lines := s.logLines("final record made of the numbers in status")
	s.endStale()
	broken := &atomic.Bool{}
	broken.Store(true)
	s.r.Client = brokenAPI{Client: s.c, broken: broken, writes: true}
	first := s.clock.Now()
	for s.clock.Now().Before(first.Add(finalHoldMax)) {
		_, err := s.pass()
		require.Error(t, err)
		require.Empty(t, s.finalRecords())
		require.Empty(t, lines())
		s.clock.Advance(time.Minute)
	}
	for range 3 {
		_, err := s.pass()
		require.Error(t, err)
	}
	require.Len(t, s.finalRecords(), 1)
	require.True(t, finalRecorded(s.getRun(runName)))
	require.Len(t, lines(), 1)
	require.Contains(t, lines()[0], `"run"="`+runName+`"`)
	broken.Store(false)
	s.wakeUntil(func() bool { return s.getRun(runName).Status.CoordinatorReleased })
	require.Len(t, s.finalRecords(), 1)
}

// TestFinalReadWaitsShorterThanTheBreaker: with thousands of runs a failed
// read pauses the reads of Running runs for a whole interval, which can
// exceed finalReadBound; an ended run is read progressBase after it.
func TestFinalReadWaitsShorterThanTheBreaker(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.requireStoredBeforeEvict()
	s.r.running = &runningCounter{}
	s.r.running.n.Store(11000)
	pause := ProgressInterval(11000)
	require.Greater(t, pause, finalReadBound)
	s.clock.Advance(pause)
	s.coord.FailStatus(errors.New("connection refused"))
	s.passOK() // the read of the Running run fails
	s.coord.FailStatus(nil)
	reads := s.runStatusCalls()
	failed := s.clock.Now()

	s.clock.Advance(progressBase)
	s.passOK()
	require.Equal(t, reads, s.runStatusCalls(), "a Running run waits the whole pause")
	s.clock.Set(failed)
	s.endStale()
	at := s.wakeUntil(func() bool { return s.getRun(runName).Status.CoordinatorReleased })
	require.Equal(t, progressBase, at.Sub(failed))
	require.Equal(t, reads+1, s.runStatusCalls())
	s.requireLastNumbers()
}

// TestReadAgainUntilEvicted: past the bound the coordinator can be asked
// neither for the numbers nor for the release. When it is back, still
// holding the run, the run is read again before it is released; also when
// a pass comes while the breaker is still open.
func TestReadAgainUntilEvicted(t *testing.T) {
	t.Parallel()
	for name, early := range map[string]bool{"breaker closed": false, "breaker still open": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			lines := s.logLines(aboutRelease)
			down := errors.New("connection refused")
			s.coord.FailStatus(down)
			s.coord.FailEvict(down, down)
			s.endStale()
			end := s.getRun(runName).Status.CompletionTime.Time
			for s.clock.Now().Before(end.Add(finalReadBound)) {
				s.clock.Advance(s.passOK().RequeueAfter)
			}
			for range 2 { // at 30 s and 35 s
				_, err := s.pass()
				require.ErrorIs(t, err, down)
				s.clock.Advance(progressBase)
			}
			require.Equal(t, 2, s.evictCalls())
			require.Empty(t, s.finalRecords())

			s.coord.FailStatus(nil)
			s.requireStoredBeforeEvict()
			reads := s.runStatusCalls()
			if early {
				s.clock.Advance(-2 * time.Second)
				require.Equal(t, 2*time.Second, s.passOK().RequeueAfter, "waits for the read")
				require.Equal(t, 2, s.evictCalls())
			}
			s.requireLastNumbers()
			require.Equal(t, reads+1, s.runStatusCalls())
			require.Len(t, lines(), 1)
		})
	}
}

// TestCoordinatorNeverBack: a coordinator that answers neither reads nor
// releases: the final record is made at the ceiling, with the numbers in
// status, and the give-up is logged once.
func TestCoordinatorNeverBack(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	lines := s.logLines(aboutRelease)
	down := errors.New("connection refused")
	s.coord.FailStatus(down)
	for range 1000 {
		s.coord.FailEvict(down)
	}
	s.endStale()
	first := s.clock.Now()
	for s.clock.Now().Before(first.Add(finalHoldMax)) {
		_, _ = s.pass()
		require.Empty(t, s.finalRecords())
		s.clock.Advance(progressBase)
	}
	for range 5 {
		_, _ = s.pass()
		s.clock.Advance(progressBase)
	}
	require.False(t, s.getRun(runName).Status.CoordinatorReleased)
	require.Len(t, s.finalRecords(), 1)
	require.True(t, finalRecorded(s.getRun(runName)))
	require.Len(t, lines(), 1)
}

// TestNotFoundOfUnsealedRunIsLogged: a coordinator that does not know a run
// whose ports in status are not all sealed may have lost its last numbers:
// one line names the run. A run with every port sealed is nothing to log.
func TestNotFoundOfUnsealedRunIsLogged(t *testing.T) {
	t.Parallel()
	for name, sealed := range map[string]bool{"unsealed": false, "sealed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := staleEnv(t, nil)
			if sealed {
				s.clock.Advance(ProgressInterval(0))
				s.passOK()
				require.True(t, s.node(srcNode).Ports[0].Sealed)
			}
			lines := s.logLines("the coordinator does not know the ended run")
			s.endStale()
			s.coord.DropStatus(s.ns, string(s.run.UID))
			s.coord.FailEvict(errors.New("503")) // the release takes two passes
			_, err := s.pass()
			require.Error(t, err)
			s.passOK()
			require.True(t, s.getRun(runName).Status.CoordinatorReleased)
			if sealed {
				require.Empty(t, lines())
				return
			}
			require.Len(t, lines(), 1)
			require.Contains(t, lines()[0], `"run"="`+runName+`"`)
		})
	}
}

// TestHeldRunOfSyncingProjectPollsSlowly: the change of the project's state
// brings its runs back, so a held one looks again only every 10 s.
func TestHeldRunOfSyncingProjectPollsSlowly(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.endStale()
	p := &Projects{}
	p.init()
	p.projects[s.ns] = &project{state: ProjectSyncing}
	s.r.Projects = p
	require.Equal(t, 10*time.Second, s.passOK().RequeueAfter)
	s.r.Projects = nil
	require.Equal(t, windDownAfter, s.passOK().RequeueAfter, "just released: its event may be missed")
}

// TestHoldHasOneCap: the final record is held for finalHoldMax in all,
// however the reason changes meanwhile.
func TestHoldHasOneCap(t *testing.T) {
	t.Parallel()
	s := staleEnv(t, nil)
	s.endStale()
	run := s.getRun(runName)
	reasons := []lastNumbers{numbersUnsettled, numbersBehind}
	for i := range 10 {
		require.True(t, s.r.holdFinal(s.ctx, run, reasons[i%2]), "minute %d", i)
		s.clock.Advance(finalHoldMax / 10)
	}
	require.False(t, s.r.holdFinal(s.ctx, run, numbersUnsettled))
	require.False(t, s.r.holdFinal(s.ctx, run, numbersBehind))
}
