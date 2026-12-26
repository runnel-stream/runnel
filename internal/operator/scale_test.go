package operator

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/shim"
)

func TestDesiredReplicas(t *testing.T) {
	for _, tc := range []struct {
		backlog, at int64
		max         int32
		want        int32
	}{
		{0, 16 * mib, 4, 1},
		{16 * mib, 16 * mib, 4, 1},
		{16*mib + 1, 16 * mib, 4, 2},
		{48 * mib, 16 * mib, 4, 3},
		{math.MaxInt64, 16 * mib, 4, 4},
		{math.MaxInt64, 1, 64, 64},
		{-5, 16 * mib, 4, 1},
		{100 * mib, 0, 4, 1},
		{100 * mib, 16 * mib, 0, 1},
	} {
		require.Equal(t, tc.want, desiredReplicas(tc.backlog, tc.at, tc.max), "%+v", tc)
	}
}

// coordBacklog is a coordinator holding parallel node a, not done, with
// backlog bytes and the busy slots.
func coordBacklog(backlog uint64, busy ...int) coordView {
	return coordView{read: true, found: true, status: coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"a": {Attempt: 1, Parallel: &coord.ParallelStatus{Backlog: backlog, Busy: busy}},
	}}}
}

// liveReplicas puts node a at replicas wanted with one running pod in each
// of slots 0..n-1.
func liveReplicas(run *v1alpha1.Run, replicas int32, n int) map[string][]attemptPod {
	attempts := make([]int32, n)
	var pods []attemptPod
	for i := range attempts {
		attempts[i] = 1
		pods = append(pods, attemptPod{attempt: 1, pod: uReplica("a", i, 1)})
	}
	slotsRunning(run, replicas, attempts...)
	return map[string][]attemptPod{"a": pods}
}

func TestScaleUpAtOnce(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 1, 1)
	nodeOf(run.Status, "a").ScaleDownAfter = &metav1.Time{Time: sNow.Add(time.Minute)}
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(50 * mib)}, testLimits)
	a := nodeOf(d.status, "a")
	require.Equal(t, ptr(int32(4)), a.Replicas, "ceil(50/16) = 4")
	require.Nil(t, a.ScaleDownAfter)
	require.Equal(t, []slotRef{{"a", 1, 1}, {"a", 2, 1}, {"a", 3, 1}}, d.replicaCreates, "the lowest free slots")
	require.Empty(t, d.deletes)
}

// TestScaleUpKeepsBackoffSlot: a slot in its backoff keeps its place in
// the count; new replicas go to the free slots above it.
func TestScaleUpKeepsBackoffSlot(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 2, 2)
	s1 := &nodeOf(run.Status, "a").Slots[1]
	s1.LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Counted: true}
	s1.NextAttemptTime = &metav1.Time{Time: sNow.Add(4 * time.Second)}
	pods["a"] = pods["a"][:1]
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(40 * mib)}, testLimits)
	require.Equal(t, ptr(int32(3)), nodeOf(d.status, "a").Replicas)
	require.Equal(t, []slotRef{{"a", 2, 1}}, d.replicaCreates, "slot 1 waits for its backoff and counts")
}

func TestScaleDownWaits(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 3, 3)
	now := sNow
	pass := func(c coordView) decision {
		t.Helper()
		d := supervise(run, observation{now: now, pods: pods, coord: c}, testLimits)
		run.Status = d.status
		return d
	}
	a := func() *v1alpha1.NodeStatus { return nodeOf(run.Status, "a") }

	d := pass(coordBacklog(0))
	require.Equal(t, ptr(int32(3)), a().Replicas, "not before the delay")
	require.Equal(t, sNow.Add(time.Minute), a().ScaleDownAfter.Time)
	require.Empty(t, d.deletes)

	now = sNow.Add(30 * time.Second)
	pass(coordBacklog(0))
	require.Equal(t, sNow.Add(time.Minute), a().ScaleDownAfter.Time, "kept, not moved")
	require.Equal(t, ptr(int32(3)), a().Replicas)

	// A rise in between clears it.
	pass(coordBacklog(40 * mib))
	require.Nil(t, a().ScaleDownAfter)
	require.Equal(t, ptr(int32(3)), a().Replicas)

	pass(coordBacklog(20 * mib))
	require.Equal(t, now.Add(time.Minute), a().ScaleDownAfter.Time, "set again from now")
	start := now
	now = start.Add(59 * time.Second)
	pass(coordBacklog(20 * mib))
	require.Equal(t, ptr(int32(3)), a().Replicas)
	now = start.Add(time.Minute)
	d = pass(coordBacklog(20 * mib))
	require.Equal(t, ptr(int32(2)), a().Replicas, "dropped once the delay passed")
	require.Nil(t, a().ScaleDownAfter)
	require.Equal(t, []string{"a-r2-1"}, podNames(d.deletes), "the surplus pod")

	// With a zero delay it drops at once.
	lim := testLimits
	lim.scaleDownDelay = 0
	d = supervise(run, observation{now: now, pods: pods, coord: coordBacklog(0)}, lim)
	require.Equal(t, ptr(int32(1)), nodeOf(d.status, "a").Replicas)
	require.Nil(t, nodeOf(d.status, "a").ScaleDownAfter)
}

func TestStaleReadingChangesNothing(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 2, 2)
	a := nodeOf(run.Status, "a")
	a.BacklogBytes = ptr(int64(1 << 40)) // an old reading in status
	after := &metav1.Time{Time: sNow.Add(-time.Second)}
	a.ScaleDownAfter = after
	for name, c := range map[string]coordView{
		"not read":      {},
		"read failed":   {read: true, err: errors.New("unavailable")},
		"run not held":  {read: true},
		"node not held": {read: true, found: true, status: coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{}}},
		"not parallel":  {read: true, found: true, status: coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{"a": {Attempt: 1}}}},
	} {
		d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
		got := nodeOf(d.status, "a")
		require.Equal(t, ptr(int32(2)), got.Replicas, name)
		require.Equal(t, after, got.ScaleDownAfter, name)
		require.Empty(t, d.deletes, name)
		require.Empty(t, d.replicaCreates, name)
	}
}

// scaledDown is node a with slots 0..3 live and a scale-down to want that
// is due.
func scaledDown(want int64) (*v1alpha1.Run, map[string][]attemptPod, coordView) {
	run := parallelRun("a")
	pods := liveReplicas(run, 4, 4)
	nodeOf(run.Status, "a").ScaleDownAfter = &metav1.Time{Time: sNow.Add(-time.Second)}
	return run, pods, coordBacklog(uint64(want * 16 * mib))
}

func TestSurplusPicksIdleFirst(t *testing.T) {
	run, pods, c := scaledDown(2)
	c.status.Nodes["a"].Parallel.Busy = []int{0, 3}
	d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
	require.Equal(t, ptr(int32(2)), nodeOf(d.status, "a").Replicas)
	require.ElementsMatch(t, []string{"a-r1-1", "a-r2-1"}, podNames(d.deletes))
	require.Empty(t, d.replicaCreates)
}

func TestSurplusThenHighest(t *testing.T) {
	run, pods, c := scaledDown(2)
	c.status.Nodes["a"].Parallel.Busy = []int{0, 1, 2, 3}
	d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
	require.Equal(t, []string{"a-r3-1", "a-r2-1"}, podNames(d.deletes))

	// One idle slot, two to remove: the idle one, then the highest busy one.
	c.status.Nodes["a"].Parallel.Busy = []int{0, 2, 3}
	d = supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
	require.Equal(t, []string{"a-r1-1", "a-r3-1"}, podNames(d.deletes))
}

// TestSurplusNotCountedWhileDraining: a surplus pod already being deleted
// is on its way out; it does not cause a second deletion.
func TestSurplusNotCountedWhileDraining(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 2, 3)
	draining := pods["a"][2].pod
	draining.DeletionTimestamp = &metav1.Time{Time: sNow.Add(30 * time.Second)}
	draining.DeletionGracePeriodSeconds = ptr(int64(30)) // requested at sNow
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(32*mib, 0, 1, 2)}, testLimits)
	require.Empty(t, d.deletes)
	require.True(t, slotLive(&nodeOf(d.status, "a").Slots[2]), "it keeps its slot until it ends")

	// Once it ends, it is not replaced and costs nothing.
	pods["a"][2].pod = uReplicaExited("a", 2, 1, shim.ExitTerminated, sNow.Add(10*time.Second))
	pods["a"][2].pod.DeletionTimestamp = draining.DeletionTimestamp
	pods["a"][2].pod.DeletionGracePeriodSeconds = draining.DeletionGracePeriodSeconds
	d = supervise(run, observation{now: sNow.Add(10 * time.Second), pods: pods, coord: coordBacklog(32 * mib)}, testLimits)
	require.Empty(t, d.replicaCreates)
	require.Empty(t, d.needCharge)
	s := slotOf(d.status, 2)
	require.False(t, s.LastFailure.Counted)
	require.Zero(t, s.ConsecutiveEndings)
	require.Zero(t, nodeOf(d.status, "a").ConsecutiveFailures)
}

// TestSurplusWaitsForReading: without a fresh reading (it names the busy
// slots) no surplus pod is deleted.
func TestSurplusWaitsForReading(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 2, 4)
	for _, c := range []coordView{{}, {read: true, err: errors.New("unavailable")}, {read: true}} {
		d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
		require.Empty(t, d.deletes)
	}
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(0)}, testLimits)
	require.Equal(t, []string{"a-r3-1", "a-r2-1"}, podNames(d.deletes), "with a reading")
}

// TestScaleNeverExceedsBounds: whatever the reading or the stored count,
// replicas stay within 1..maxReplicas.
func TestScaleNeverExceedsBounds(t *testing.T) {
	for _, tc := range []struct {
		stored  int32
		backlog uint64
		want    int32
	}{
		{1, math.MaxUint64, 4},
		{1, math.MaxInt64, 4},
		{1, math.MaxInt64 + 1, 4},
		{99, 0, 1},
		{99, math.MaxUint64, 4},
		{0, 0, 1},
		{-3, 0, 1},
		{-3, 20 * mib, 2},
	} {
		run := parallelRun("a")
		pods := liveReplicas(run, tc.stored, 1)
		lim := testLimits
		lim.scaleDownDelay = 0
		d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(tc.backlog)}, lim)
		got := *nodeOf(d.status, "a").Replicas
		require.Equal(t, tc.want, got, "%+v", tc)
		require.LessOrEqual(t, len(d.replicaCreates)+1, 4, "%+v", tc)

		// Without a reading the stored count is still kept within bounds.
		d = supervise(run, observation{now: sNow, pods: pods}, lim)
		require.Equal(t, min(max(tc.stored, 1), 4), *nodeOf(d.status, "a").Replicas, "%+v", tc)
	}
}

func TestScaleDownRequeuesForDelay(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 3, 3)
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(0)}, testLimits)
	require.Equal(t, time.Minute, d.requeue)

	// Later, without a reading: woken when it is due.
	run.Status = d.status
	d = supervise(run, observation{now: sNow.Add(45 * time.Second), pods: pods}, testLimits)
	require.Equal(t, 15*time.Second, d.requeue)

	// Past it, without a reading: no hot loop; the next reading does it.
	d = supervise(run, observation{now: sNow.Add(2 * time.Minute), pods: pods}, testLimits)
	require.Zero(t, d.requeue)
}

// TestScalingStopsWhenRunEnds: a cancelled run, or one that fails in the
// pass, scales nothing.
func TestScalingStopsWhenRunEnds(t *testing.T) {
	run := parallelRun("a", "b")
	pods := liveReplicas(run, 1, 1)
	run.Spec.Cancel = true
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(50 * mib)}, testLimits)
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.Equal(t, ptr(int32(1)), nodeOf(d.status, "a").Replicas)

	run.Spec.Cancel = false
	b := nodeOf(run.Status, "b")
	b.Phase, b.Attempt = v1alpha1.NodeRunning, 1
	pods["b"] = []attemptPod{{attempt: 1, pod: uExited("b", 1, shim.ExitFatal, sNow)}} // permanent failure
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(50 * mib)}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, ptr(int32(1)), nodeOf(d.status, "a").Replicas)
	require.Nil(t, nodeOf(d.status, "a").ScaleDownAfter)
}

// TestSurplusSkipsUnjudgedEnding: a slot whose pod has finished but whose
// ending is not recorded yet (its report failed) is not live for surplus:
// its ending will not be replaced, so no running pod is deleted for it.
func TestSurplusSkipsUnjudgedEnding(t *testing.T) {
	run := parallelRun("a")
	pods := liveReplicas(run, 2, 3)
	pods["a"][0].pod = uReplicaExited("a", 0, 1, 3, sNow)
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordBacklog(32 * mib),
		charges: map[slotRef]chargeAnswer{{"a", 0, 1}: {err: errors.New("unavailable")}}}, testLimits)
	require.Nil(t, slotOf(d.status, 0).LastFailure, "slot 0 waits for its answer")
	require.Empty(t, d.deletes)
}

// TestSurplusReadsFreshPods: surplus is chosen again on the live replica
// pods read straight from the API server; a pod the cache does not yet
// show being deleted is not taken for live.
func TestSurplusReadsFreshPods(t *testing.T) {
	w := newReplicaSim(t, nil, simMode{})
	run := &v1alpha1.Run{Status: w.history[0]}
	pods := liveReplicas(run, 2, 3)
	w.history[0] = run.Status
	for _, p := range pods["a"] {
		w.pods[p.pod.Name] = p.pod
	}
	draining := w.pods["a-r2-1"]
	w.cache = map[string]*corev1.Pod{"a-r2-1": draining.DeepCopy()} // the cache lags
	draining.DeletionTimestamp = &metav1.Time{Time: w.now.Add(30 * time.Second)}
	draining.DeletionGracePeriodSeconds = ptr(int64(30))
	w.parallel.Backlog, w.parallel.Busy = 32*mib, []int{2}
	w.runPass(true) // starts node b
	w.runPass(true) // reads progress
	require.Equal(t, 1, w.coordCalls)
	require.Contains(t, w.pods, "a-r1-1", "slot 1 is not deleted for a pod already leaving")
	require.Contains(t, w.pods, "a-r0-1")
	require.Zero(t, w.stopped)

	// Without the deletion, the cache's choice stands: slot 1 is idle.
	w.cache = nil
	draining.DeletionTimestamp, draining.DeletionGracePeriodSeconds = nil, nil
	w.now = w.now.Add(time.Minute)
	w.runPass(true)
	require.Equal(t, 2, w.coordCalls)
	require.NotContains(t, w.pods, "a-r1-1")
	require.Equal(t, 1, w.stopped)
}

// exhaustedRun is parallel node a of a run with maxRestarts 2, its slot 0
// and node b running.
func exhaustedRun() (*v1alpha1.Run, map[string][]attemptPod) {
	run := parallelRun("a", "b")
	run.Spec.MaxRestarts = ptr(int32(2))
	slotsRunning(run, 1, 1)
	b := nodeOf(run.Status, "b")
	b.Phase, b.Attempt = v1alpha1.NodeRunning, 1
	return run, podsOf(uReplica("a", 0, 1), uPod("b", 1))
}

// TestRunFailsOnExhausted: a reading that names the exhausted batch fails
// the node and the run with today's message, whatever the worst batch
// shows; a cancelled run is not failed by it.
func TestRunFailsOnExhausted(t *testing.T) {
	run, pods := exhaustedRun()
	const msg = "node a: the batch at input offset 0 failed 3 times: exit 1: boom"
	for name, worst := range map[string]*coord.BatchFailure{
		"worst too":   {InputOffset: 0, Failures: 3, Message: "exit 1: boom"},
		"worst unset": nil,
	} {
		c := coordParallel(false, 3)
		c.status.Nodes["a"].Parallel.Exhausted = &coord.BatchFailure{InputOffset: 0, Failures: 3, Message: "exit 1: boom"}
		c.status.Nodes["a"].Parallel.Worst = worst
		d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
		require.Equal(t, v1alpha1.RunFailed, d.status.Phase, name)
		require.Equal(t, msg, d.status.Message, name)
		a := nodeOf(d.status, "a")
		require.Equal(t, v1alpha1.NodeFailed, a.Phase, name)
		require.Equal(t, msg, a.Message, name)
		require.Equal(t, &v1alpha1.FailedBatch{InputOffset: 0, Failures: 3, Message: "exit 1: boom"}, a.FailedBatch, name)
		require.ElementsMatch(t, []string{"a-r0-1", "b-1"}, podNames(d.deletes), name)
	}

	run.Spec.Cancel = true
	c := coordParallel(false, 3)
	c.status.Nodes["a"].Parallel.Exhausted = &coord.BatchFailure{InputOffset: 0, Failures: 3, Message: "exit 1: boom"}
	d := supervise(run, observation{now: sNow, pods: pods, coord: c}, testLimits)
	require.NotEqual(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase, "cancelled")
}

// TestOldCoordinatorStillFailsOnWorst: a coordinator that does not send
// Exhausted is judged by its worst batch, as before: more failures than
// maxRestarts fail the run.
func TestOldCoordinatorStillFailsOnWorst(t *testing.T) {
	run, pods := exhaustedRun()
	worst := func(failures int) coordView {
		c := coordParallel(false, 3)
		c.status.Nodes["a"].Parallel.Worst = &coord.BatchFailure{InputOffset: 512, Failures: failures, Message: "exit 1: boom"}
		return c
	}
	d := supervise(run, observation{now: sNow, pods: pods, coord: worst(2)}, testLimits)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	require.Equal(t, v1alpha1.NodeRunning, nodeOf(d.status, "a").Phase)

	d = supervise(run, observation{now: sNow, pods: pods, coord: worst(4)}, testLimits)
	const msg = "node a: the batch at input offset 512 failed 4 times: exit 1: boom"
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, msg, d.status.Message)
	require.Equal(t, &v1alpha1.FailedBatch{InputOffset: 512, Failures: 4, Message: "exit 1: boom"}, nodeOf(d.status, "a").FailedBatch)
}
