package operator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/progress"
)

func TestProgressInterval(t *testing.T) {
	for n, want := range map[int]time.Duration{
		0: 5 * time.Second, 199: 5 * time.Second, 200: 6 * time.Second, 1000: 10 * time.Second,
		11000: 60 * time.Second, 100000: 60 * time.Second, -1: 5 * time.Second,
	} {
		require.Equal(t, want, ProgressInterval(n), "%d runs", n)
	}
}

var checkpointAt = time.Date(2026, 11, 15, 11, 59, 30, 0, time.UTC)

// exampleCoord: fetch released 1000 bytes and sealed, route consumed 600
// and released 250 on eu, trimmed below 128; upper is not held.
func exampleCoord() coordapi.RunStatus {
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"fetch": {Attempt: 1, Connected: true, LastCheckpoint: checkpointAt,
			Ports: []coord.PortStatus{{Name: "output", Durable: 1200, Released: 1000, Sealed: true}}},
		"route": {Attempt: 1, Connected: true, InputPosition: 600,
			Ports: []coord.PortStatus{{Name: "eu", Released: 250, Trimmed: 128}, {Name: "us"}, {Name: "error"}}},
	}}
}

// statusWrites counts the status writes made through it.
type statusWrites struct {
	client.Client
	n       *atomic.Int32
	onWrite func() // called before each write; nil: nothing
}

func (c statusWrites) Status() client.SubResourceWriter {
	return statusWritesWriter{c.Client.Status(), c.n, c.onWrite}
}

type statusWritesWriter struct {
	client.SubResourceWriter
	n       *atomic.Int32
	onWrite func()
}

func (w statusWritesWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.n.Add(1)
	if w.onWrite != nil {
		w.onWrite()
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// newExampleSupEnv is a supEnv of exampleSpec whose coordinator reports
// exampleCoord, with the first pods created.
func newExampleSupEnv(t *testing.T) *supEnv {
	t.Helper()
	s := newSupEnvOf(t, exampleSpec(), `{"bucket":"b"}`, setExampleImages)
	s.coord.SetStatus(s.ns, string(s.run.UID), exampleCoord())
	s.passOK()
	require.Len(t, s.pods(), 3)
	return s
}

func (e *testEnv) runStatusCalls() int {
	n := 0
	for _, c := range e.coord.Calls() {
		if c.Method == coordRunStatus {
			n++
		}
	}
	return n
}

func TestProgressWritten(t *testing.T) {
	t.Parallel()
	s := newExampleSupEnv(t)
	require.Zero(t, s.runStatusCalls(), "no read before the interval passed since the start")
	require.Nil(t, s.node("fetch").Ports)

	s.clock.Advance(ProgressInterval(0))
	res := s.passOK()
	require.Equal(t, 1, s.runStatusCalls())
	fetch, route := s.node("fetch"), s.node("route")
	require.Equal(t, []v1alpha1.PortStatus{{Name: "output", Bytes: 1000, Sealed: true}}, fetch.Ports)
	require.EqualValues(t, 600, *route.InputBytes)
	require.EqualValues(t, 400, *route.LagBytes)
	require.Equal(t, checkpointAt, fetch.LastCheckpoint.Time.UTC())
	run := s.getRun(runName)
	require.Equal(t, s.clock.Now(), run.Status.ProgressTime.Time)
	require.Equal(t, ProgressInterval(0), res.RequeueAfter, "a Running run is looked at again after the interval")
}

func TestProgressRationed(t *testing.T) {
	t.Parallel()
	s := newExampleSupEnv(t)
	writes := &atomic.Int32{}
	s.r.Client = statusWrites{Client: s.c, n: writes}
	s.clock.Advance(ProgressInterval(0))
	for range 100 {
		s.passOK()
		s.clock.Advance(40 * time.Millisecond)
	}
	require.Equal(t, 1, s.runStatusCalls())
	require.LessOrEqual(t, writes.Load(), int32(1))
	require.NotNil(t, s.node("fetch").Ports)
}

func TestNoWriteWithoutChange(t *testing.T) {
	t.Parallel()
	s := newExampleSupEnv(t)
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	before := s.getRun(runName)
	require.NotNil(t, before.Status.ProgressTime)

	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, 2, s.runStatusCalls())
	require.Equal(t, before.ResourceVersion, s.getRun(runName).ResourceVersion)
}

// TestProgressReadFailureKeepsNumbers: a failed read, or a coordinator that
// does not hold the run, leaves the numbers and fails nothing; the next
// interval tries again.
func TestProgressReadFailureKeepsNumbers(t *testing.T) {
	t.Parallel()
	s := newExampleSupEnv(t)
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	before := s.getRun(runName)

	s.coord.FailStatus(fmt.Errorf("coordapi: GET: 503: %w", coord.ErrUnavailable))
	s.clock.Advance(ProgressInterval(0))
	res := s.passOK()
	require.Equal(t, 2, s.runStatusCalls())
	require.Equal(t, before.ResourceVersion, s.getRun(runName).ResourceVersion)
	require.Equal(t, ProgressInterval(0), res.RequeueAfter)
	s.passOK()
	require.Equal(t, 2, s.runStatusCalls(), "rationed after a failure too")

	s.coord.FailStatus(nil)
	s.coord.DropStatus(s.ns, string(s.run.UID))
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, 3, s.runStatusCalls())
	require.Equal(t, before.ResourceVersion, s.getRun(runName).ResourceVersion)
}

func TestFinalProgressBeforeEvict(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.coord.SetStatus(s.ns, string(s.run.UID), coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		srcNode: {Attempt: 1, Done: true, Ports: []coord.PortStatus{{Name: "output", Released: 77, Sealed: true}}},
		dstNode: {Attempt: 1, Done: true, InputPosition: 77, Ports: []coord.PortStatus{{Name: "output", Released: 5, Sealed: true}}},
	}})
	s.finish(srcNode, 1, 0)
	s.finish(dstNode, 1, 0)
	var callsAtWrite []int
	s.r.Client = statusWrites{Client: s.c, n: &atomic.Int32{}, onWrite: func() {
		callsAtWrite = append(callsAtWrite, len(s.coord.Calls()))
	}}

	s.passOK()
	require.Equal(t, v1alpha1.RunSucceeded, s.getRun(runName).Status.Phase)
	require.Empty(t, s.coord.Calls(), "the terminal phase is stored without asking the coordinator")
	require.Nil(t, s.node(srcNode).Ports)

	s.passOK()
	run := s.getRun(runName)
	require.True(t, run.Status.CoordinatorReleased)
	require.Equal(t, []v1alpha1.PortStatus{{Name: "output", Bytes: 77, Sealed: true}}, s.node(srcNode).Ports)
	require.EqualValues(t, 0, *s.node(dstNode).LagBytes)
	uid := string(s.run.UID)
	require.Equal(t, []coordCall{{coordRunStatus, s.ns, uid}, {coordEvict, s.ns, uid}}, s.coord.Calls())
	// Writes: the terminal phase (no call yet), the final progress (after
	// the read, before the eviction), the release (after it).
	require.Equal(t, []int{0, 1, 2}, callsAtWrite)
}

// TestHangingCoordinatorDelaysNothing: with a coordinator that never
// answers, a cancel, a success and a pod failure are written at once (the
// failure within the short read timeout); a final read holds a pass for at
// most that timeout, and the release for at most finalReadBound.
func TestHangingCoordinatorDelaysNothing(t *testing.T) {
	t.Parallel()
	hang := func(t *testing.T) *supEnv {
		s := newSupEnv(t)
		s.passOK()
		s.coord.BlockStatus(true)
		s.clock.Advance(ProgressInterval(0)) // progress is due
		return s
	}
	timed := func(s *supEnv) time.Duration {
		start := time.Now()
		s.passOK()
		return time.Since(start)
	}
	short := func(t *testing.T, s *supEnv, d time.Duration) {
		require.Less(t, d, s.cfg.ProgressTimeout, "not waiting for the coordinator")
	}

	t.Run("cancel", func(t *testing.T) {
		t.Parallel()
		s := hang(t)
		run := s.getRun(runName)
		run.Spec.Cancel = true
		require.NoError(t, s.c.Update(s.ctx, run))
		short(t, s, timed(s))
		require.Equal(t, v1alpha1.RunCancelled, s.getRun(runName).Status.Phase)
		require.Zero(t, s.runStatusCalls())
	})
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		s := hang(t)
		s.finish(srcNode, 1, 0)
		s.finish(dstNode, 1, 0)
		short(t, s, timed(s))
		require.Equal(t, v1alpha1.RunSucceeded, s.getRun(runName).Status.Phase)
		require.Zero(t, s.runStatusCalls())

		// The final read waits at most the short timeout and is made
		// again; past the bound the run is released anyway.
		d := timed(s)
		require.Less(t, d, s.cfg.ProgressTimeout+time.Second)
		require.False(t, s.getRun(runName).Status.CoordinatorReleased)
		require.Equal(t, 1, s.runStatusCalls())
		require.Zero(t, s.evictCalls())
		s.clock.Advance(finalReadBound)
		d = timed(s)
		require.Less(t, d, s.cfg.ProgressTimeout+time.Second)
		require.True(t, s.getRun(runName).Status.CoordinatorReleased)
		require.Equal(t, 2, s.runStatusCalls())
		require.Equal(t, 1, s.evictCalls())
	})
	t.Run("failure", func(t *testing.T) {
		t.Parallel()
		s := hang(t)
		s.finish(srcNode, 1, 3)
		// The settle time has passed: the failure need not wait for the
		// coordinator's word.
		s.clock.Advance(s.cfg.ProgressSettle + time.Second)
		short(t, s, timed(s))
		require.Zero(t, s.runStatusCalls(), "past the settle time the last known progress is used")
		n := s.node(srcNode)
		require.EqualValues(t, 1, n.LastFailure.Attempt)
		require.Equal(t, v1alpha1.NodeBackoff, n.Phase)
	})
	t.Run("permanent", func(t *testing.T) {
		t.Parallel()
		s := hang(t)
		// One node fails for good, the other needs its progress: the run
		// fails without asking for it.
		s.finish(srcNode, 1, 86)
		s.finish(dstNode, 1, 3)
		short(t, s, timed(s))
		require.Zero(t, s.runStatusCalls())
		run := s.getRun(runName)
		require.Equal(t, v1alpha1.RunFailed, run.Status.Phase)
		require.Contains(t, run.Status.Message, "non-deterministic")
	})
}

// TestSlowCoordinatorKeepsCounting: a coordinator slower than the progress
// timeout still answers the reads failures are counted with: a node that
// progresses between failures is never given up.
func TestSlowCoordinatorKeepsCounting(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t, func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(2)) })
	s.passOK()
	s.coord.SlowStatus(3 * s.cfg.ProgressTimeout)
	for i, progress := range []uint64{0, 100, 200, 300} {
		s.coordHolds(i+1, false, progress)
		attempt := s.failAndRestart(3)
		n := s.node(srcNode)
		require.EqualValues(t, attempt, n.LastFailure.Attempt, "failure %d recorded", i+1)
		require.EqualValues(t, progress, n.LastFailure.Progress, "failure %d with its real progress", i+1)
	}
	require.Equal(t, v1alpha1.RunRunning, s.getRun(runName).Status.Phase)
	require.EqualValues(t, 5, s.node(srcNode).Attempt)
}

// TestProgressBreaker: after one failed progress read, no run reads
// progress until an interval has passed.
func TestProgressBreaker(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	others := []string{"r2", "r3", "r4"}
	for _, name := range others {
		s.createRun(name, "")
		for range 4 {
			s.reconcileN(s.r, name, 1)
		}
		require.Equal(t, v1alpha1.RunRunning, s.getRun(name).Status.Phase)
	}
	passAll := func() {
		for _, name := range others {
			_, err := s.r.Reconcile(s.ctx, ctrl.Request{NamespacedName: s.key(name)})
			require.NoError(t, err)
		}
	}

	s.coord.FailStatus(errors.New("connection refused"))
	s.clock.Advance(ProgressInterval(0))
	s.passOK()
	require.Equal(t, 1, s.runStatusCalls())
	passAll()
	s.clock.Advance(ProgressInterval(0) - time.Second)
	passAll()
	require.Equal(t, 1, s.runStatusCalls(), "the breaker holds every run back")

	s.coord.FailStatus(nil)
	s.clock.Advance(time.Second)
	passAll()
	require.Equal(t, 1+len(others), s.runStatusCalls(), "reads resume after the interval")
}

// TestProgressJitter: a run this operator has not read yet (after a
// restart) is first read at a random offset within one interval.
func TestProgressJitter(t *testing.T) {
	t.Parallel()
	s := newSupEnv(t)
	s.passOK()
	s.clock.Advance(time.Minute)
	s.r = s.reconciler() // a restarted operator
	var asked time.Duration
	s.r.jitter = func(max time.Duration) time.Duration {
		asked = max
		return 3 * time.Second
	}
	res := s.passOK()
	require.Equal(t, ProgressInterval(0), asked)
	require.Zero(t, s.runStatusCalls())
	require.Equal(t, 3*time.Second, res.RequeueAfter)
	s.clock.Advance(3 * time.Second)
	s.passOK()
	require.Equal(t, 1, s.runStatusCalls())
}

func TestCountRunning(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	e.createPipeline(inlineSpec())
	for i, phase := range []v1alpha1.RunPhase{v1alpha1.RunRunning, v1alpha1.RunRunning, v1alpha1.RunSucceeded, ""} {
		run := e.createRun(fmt.Sprintf("r%d", i), "")
		if phase != "" {
			run.Status.Phase = phase
			require.NoError(t, e.c.Status().Update(e.ctx, run))
		}
	}
	n, err := countRunning(e.ctx, e.c, client.InNamespace(e.ns))
	require.NoError(t, err)
	require.Equal(t, 2, n)
}

func TestProgressMemo(t *testing.T) {
	var m progressMemo
	key := client.ObjectKey{Namespace: "ns", Name: "r"}
	require.True(t, m.last(key, "u1").IsZero())
	m.mark(key, "u1", sNow)
	require.Equal(t, sNow, m.last(key, "u1"))
	require.True(t, m.last(key, "u2").IsZero(), "a new run of the same name starts afresh")
	m.forget(key)
	require.True(t, m.last(key, "u1").IsZero())
}

// parallelProgressStatus: fetch -> embed, embed parallel.
func parallelProgressStatus() v1alpha1.RunStatus {
	st := v1alpha1.RunStatus{Phase: v1alpha1.RunRunning, Resolved: []v1alpha1.ResolvedNode{
		{ID: "fetch", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}}},
		{ID: "embed", Outputs: []v1alpha1.ResolvedPort{{Name: "output"}},
			Input:    &v1alpha1.ResolvedInput{Node: "fetch", Port: "output"},
			Parallel: &v1alpha1.ResolvedParallel{MaxReplicas: 4, BatchBytes: 1024, ScaleAtBacklog: 16384, DrainSeconds: 30}},
	}}
	st.Nodes = []v1alpha1.NodeStatus{
		{ID: "fetch", Phase: v1alpha1.NodeRunning, Attempt: 1},
		{ID: "embed", Phase: v1alpha1.NodeRunning, Replicas: ptr(int32(1)),
			Slots: []v1alpha1.SlotStatus{{Slot: 0, Attempt: 1, Phase: v1alpha1.NodeRunning}}},
	}
	return st
}

func parallelProgressCoord() coordapi.RunStatus {
	return coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"fetch": {Attempt: 1, Connected: true, Ports: []coord.PortStatus{{Name: "output", Released: 1000}}},
		"embed": {Attempt: 1, Connected: true, InputPosition: 600,
			Ports: []coord.PortStatus{{Name: "output", Released: 300}},
			Parallel: &coord.ParallelStatus{Backlog: 400, Committed: 5, Running: 2, OldestRunningSeconds: 42,
				Worst: &coord.BatchFailure{InputOffset: 512, Failures: 2, Message: "exit 1: boom"},
				Busy:  []int{0}, Connected: []int{0}}},
	}}
}

// TestParallelProgressIsCommitted: the restart rules measure a parallel
// node by its committed batches.
func TestParallelProgressIsCommitted(t *testing.T) {
	st := parallelProgressStatus()
	cv := coordView{read: true, found: true, status: parallelProgressCoord()}
	v, known, _ := readProgress(cv, "embed", 1, isSink(st, "embed"))
	require.True(t, known)
	require.EqualValues(t, 5, v)
	ns := nodeOf(progress.Apply(st, parallelProgressCoord(), sNow), "embed")
	require.EqualValues(t, 5, lastKnownProgress(ns, isSink(st, "embed")))
}

// TestFailedBatchKeptAfterNodeFailed: once the node failed on a batch with
// 3 failures, a later reading of the same batch with 4 (a draining replica
// failed it once more before the wind-down's last read) leaves failedBatch
// at 3, equal to the run's message.
func TestFailedBatchKeptAfterNodeFailed(t *testing.T) {
	st := parallelProgressStatus()
	cs := parallelProgressCoord()
	e := cs.Nodes["embed"]
	e.Parallel.Worst = &coord.BatchFailure{InputOffset: 512, Failures: 3, Message: "exit 1: boom"}
	cs.Nodes["embed"] = e
	st = progress.Apply(st, cs, sNow)
	ns := nodeOf(st, "embed")
	require.True(t, failBatch(&decision{}, ns, cs.Nodes["embed"].Parallel, nodeRules{maxRestarts: 2}))

	later := parallelProgressCoord()
	e = later.Nodes["embed"]
	e.Parallel.Worst = &coord.BatchFailure{InputOffset: 512, Failures: 4, Message: "exit 1: boom"}
	later.Nodes["embed"] = e
	got := nodeOf(progress.Apply(st, later, sNow.Add(time.Second)), "embed")
	require.Equal(t, &v1alpha1.FailedBatch{InputOffset: 512, Failures: 3, Message: "exit 1: boom"}, got.FailedBatch)
	require.True(t, failedOnBatch(*got), "failedBatch disagrees with the message %q", got.Message)
}
