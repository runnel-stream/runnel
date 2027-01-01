package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

// parallelRun is runningRun with node a parallel.
func parallelRun(nodes ...string) *v1alpha1.Run {
	run := runningRun(nodes...)
	run.Status.Resolved[0].Parallel = &v1alpha1.ResolvedParallel{MaxReplicas: 4, BatchBytes: 1 << 20,
		ScaleAtBacklog: 16 << 20, Process: v1alpha1.ProcessBatch, DrainSeconds: 30}
	return run
}

func replicaName(ref slotRef) string {
	return fmt.Sprintf("%s-r%d-%d", ref.node, ref.slot, ref.attempt)
}

func uReplica(node string, slot, attempt int) *corev1.Pod {
	p := uPod(node, attempt)
	p.Name = replicaName(slotRef{node, slot, attempt})
	p.Labels[names.LabelReplica] = strconv.Itoa(slot)
	return p
}

func uReplicaExited(node string, slot, attempt int, code int32, at time.Time) *corev1.Pod {
	p := uExited(node, attempt, code, at)
	p.Name = replicaName(slotRef{node, slot, attempt})
	p.Labels[names.LabelReplica] = strconv.Itoa(slot)
	return p
}

// coordParallel is a coordinator holding parallel node a, done or not, with
// committed batches.
func coordParallel(done bool, committed int64) coordView {
	return coordView{read: true, found: true, status: coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		"a": {Attempt: 1, Done: done, Parallel: &coord.ParallelStatus{Committed: committed}},
	}}}
}

// slotsRunning puts node a of run at the given slot attempts, all running,
// with Replicas desired.
func slotsRunning(run *v1alpha1.Run, replicas int32, attempts ...int32) {
	n := nodeOf(run.Status, "a")
	n.Phase, n.Replicas = v1alpha1.NodeRunning, ptr(replicas)
	n.Slots = nil
	for i, a := range attempts {
		n.Slots = append(n.Slots, v1alpha1.SlotStatus{Slot: int32(i), Attempt: a, Phase: v1alpha1.NodeRunning})
	}
}

// notCharged answers the charge of each ref: the pod held no batch.
func notCharged(refs ...slotRef) map[slotRef]chargeAnswer {
	out := map[slotRef]chargeAnswer{}
	for _, r := range refs {
		out[r] = chargeAnswer{}
	}
	return out
}

func slotOf(st v1alpha1.RunStatus, slot int) v1alpha1.SlotStatus {
	return nodeOf(st, "a").Slots[slot]
}

func TestSlotAttemptRecordedBeforeCreate(t *testing.T) {
	run := parallelRun("a", "b")
	d := supervise(run, observation{now: sNow}, testLimits)
	require.Equal(t, []podRef{{"b", 1}}, d.creates)
	require.Equal(t, []slotRef{{"a", 0, 1}}, d.replicaCreates)
	a := nodeOf(d.status, "a")
	require.Equal(t, []v1alpha1.SlotStatus{{Slot: 0, Attempt: 1, Phase: v1alpha1.NodeRunning}}, a.Slots,
		"the slot's attempt is recorded before its pod is created")
	require.Equal(t, ptr(int32(1)), a.Replicas)
	require.Equal(t, v1alpha1.NodeRunning, a.Phase)
	require.Zero(t, a.Attempt, "a parallel node's attempts are its slots'")

	// A stale view: a pass on the version before the first write decides
	// attempt 1 again, loses its write and creates nothing.
	w := newReplicaSim(t, nil, simMode{})
	w.runPass(true)
	require.Equal(t, 1, w.createdSlots[slotRef{"a", 0, 1}])
	stale := w.runAt(0)
	w.pass, w.calls, w.crash, w.proof = stale, 0, 0, -1
	_, err := supervisePass(context.Background(), w, stale, func() time.Time { return w.now }, testLimits)
	require.Error(t, err, "the stale write fails")
	require.Equal(t, 1, w.createdSlots[slotRef{"a", 0, 1}], "no second pod for slot 0 attempt 1")

	// The cache lacks the new pod: it is read straight from the API server
	// and not taken for a pod gone.
	w.mode.stalePods = true
	w.rng = rand.New(rand.NewPCG(1, 2))
	for range 20 {
		w.runPass(false)
	}
	require.Len(t, w.createdSlots, 1)
	require.EqualValues(t, 1, slotOf(w.status(), 0).Attempt)

	// Under every kind of staleness, crash and lost answer, no slot attempt
	// is created twice (createReplica checks), attempt numbers only rise,
	// and the run ends as without them.
	want := playReplicaSim(t, nil, simMode{}, replicaScript).status()
	require.Equal(t, v1alpha1.RunSucceeded, want.Phase)
	for _, mode := range []simMode{
		{staleRun: true}, {stalePods: true}, {staleRun: true, stalePods: true},
		{crashes: true}, {lostCreates: true}, {staleRun: true, stalePods: true, crashes: true, lostCreates: true},
	} {
		for seed := range uint64(100) {
			got := playReplicaSim(t, rand.New(rand.NewPCG(seed, 11)), mode, replicaScript).status()
			require.Equal(t, v1alpha1.RunSucceeded, got.Phase, "mode %+v seed %d", mode, seed)
			if !mode.crashes && !mode.lostCreates {
				require.True(t, equality.Semantic.DeepEqual(withoutDue(want), withoutDue(got)), "mode %+v seed %d:\nwant %+v\ngot  %+v", mode, seed, want, got)
			}
		}
	}
}

// replicaScript: how slot 0's pods end, in turn; -1 is a pod deleted from
// outside.
var replicaScript = []int32{-1, shim.ExitReplace, 0, 3, shim.ExitTerminated, shim.ExitReplace}

func newReplicaSim(t *testing.T, rng *rand.Rand, mode simMode) *simWorld {
	w := newSimWorld(t, rng, mode)
	w.history[0] = parallelRun("a", "b").Status
	w.parallel = &coord.ParallelStatus{}
	return w
}

// runningReplica is slot 0's pod of its newest recorded attempt when it
// runs.
func (w *simWorld) runningReplica() *corev1.Pod {
	st := w.status()
	n := nodeOf(st, "a")
	if st.Phase != v1alpha1.RunRunning || len(n.Slots) == 0 {
		return nil
	}
	p := w.pods[replicaName(slotRef{"a", 0, int(n.Slots[0].Attempt)})]
	if p == nil || finished(p) {
		return nil
	}
	return p
}

func (w *simWorld) settleReplica() {
	for range 40 {
		for range 4 {
			w.runPass(false)
		}
		w.runPass(true)
		if w.runningReplica() != nil {
			return
		}
		w.now = w.now.Add(time.Minute)
	}
	w.t.Fatalf("slot 0 never got a running pod; status %+v", w.status())
}

func playReplicaSim(t *testing.T, rng *rand.Rand, mode simMode, script []int32) *simWorld {
	w := newReplicaSim(t, rng, mode)
	for i, code := range script {
		w.settleReplica()
		p := w.runningReplica()
		attempt, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
		w.parallel.Committed = int64(i) // progress between endings
		if code < 0 {
			w.gone = append(w.gone, p)
			delete(w.pods, p.Name)
		} else {
			w.pods[p.Name] = uReplicaExited("a", 0, attempt, code, w.now)
		}
		// Recorded: this ending, or a later one (an ending replaced at once
		// may be followed, in the same passes, by a lost attempt).
		ended := func() bool {
			f := nodeOf(w.status(), "a").Slots[0].LastFailure
			return f != nil && int(f.Attempt) >= attempt
		}
		for range 40 {
			w.runPass(false)
			w.runPass(true)
			if ended() {
				break
			}
		}
		require.True(t, ended(), "the ending of attempt %d is recorded", attempt)
		w.now = w.now.Add(time.Minute)
	}
	w.settleReplica()
	// Node b ends, and the coordinator reports a done.
	w.done = true
	for range 40 {
		if b := nodeOf(w.status(), "b"); b.Phase == v1alpha1.NodeRunning {
			name := "b-" + strconv.Itoa(int(b.Attempt))
			if p := w.pods[name]; p != nil && !finished(p) {
				w.pods[name] = uExited("b", int(b.Attempt), 0, w.now)
			}
		}
		w.runPass(false)
		w.runPass(true)
		if w.status().CoordinatorReleased {
			break
		}
		w.now = w.now.Add(time.Minute)
	}
	require.True(t, w.status().CoordinatorReleased, "mode %+v: %+v", mode, w.status())
	return w
}

func TestReplicaReplacedAfterDeletion(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	deleted := uReplicaExited("a", 0, 1, 137, sNow)
	// Deletion was asked for before the container ended.
	deleted.DeletionTimestamp = &metav1.Time{Time: sNow.Add(-time.Second)}
	for _, pods := range []map[string][]attemptPod{podsOf(deleted), nil} {
		obs := observation{now: sNow, pods: pods}
		d := supervise(run, obs, testLimits)
		require.True(t, d.needCoord, "the node's progress is read for the ending")

		obs.coord = coordParallel(false, 0)
		d = supervise(run, obs, testLimits)
		s := slotOf(d.status, 0)
		require.NotNil(t, s.LastFailure)
		require.False(t, s.LastFailure.Counted)
		require.EqualValues(t, 1, s.LastFailure.Attempt)
		require.Contains(t, []string{ReasonPodDeleted, ReasonPodGone}, s.LastFailure.Reason)
		require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates, "replaced at once")
		require.EqualValues(t, 2, s.Attempt)
		require.Zero(t, nodeOf(d.status, "a").ConsecutiveFailures)
	}
}

func TestExitReplaceNotCounted(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	obs := observation{now: sNow, pods: podsOf(uReplicaExited("a", 0, 1, shim.ExitReplace, sNow)), coord: coordParallel(false, 0)}
	d := supervise(run, obs, testLimits)
	s := slotOf(d.status, 0)
	require.False(t, s.LastFailure.Counted)
	require.EqualValues(t, shim.ExitReplace, s.LastFailure.ExitCode)
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates)
	require.Zero(t, nodeOf(d.status, "a").ConsecutiveFailures)

	// Any other failure of the process counts: the node's counter, and the
	// slot's backoff.
	obs.pods = podsOf(uReplicaExited("a", 0, 1, 3, sNow))
	obs.charges = notCharged(slotRef{"a", 0, 1})
	d = supervise(run, obs, testLimits)
	s = slotOf(d.status, 0)
	require.True(t, s.LastFailure.Counted)
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)
	require.Empty(t, d.replicaCreates)
	require.Equal(t, v1alpha1.NodeBackoff, s.Phase)
	require.Equal(t, sNow.Add(time.Second), s.NextAttemptTime.Time)
	require.Equal(t, time.Second, d.requeue)

	run.Status = d.status
	obs.now, obs.coord = sNow.Add(time.Second), coordView{}
	d = supervise(run, obs, testLimits)
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates, "started after the backoff")
}

// TestExitStartFailedCountsOnTheNode: a replica whose worker failed before
// it was ready (exit 93) is reported with start set, never charged to a
// batch, and counted against the node with reason start.
func TestExitStartFailedCountsOnTheNode(t *testing.T) {
	run := parallelRun("a")
	run.Spec.MaxRestarts = ptr(int32(10))
	slotsRunning(run, 1, 1)
	ref := slotRef{"a", 0, 1}
	obs := observation{now: sNow, pods: podsOf(uReplicaExited("a", 0, 1, shim.ExitStartFailed, sNow)), coord: coordParallel(false, 0)}
	d := supervise(run, obs, testLimits)
	require.Len(t, d.needCharge, 1, "the coordinator is told first")
	require.Equal(t, ref, d.needCharge[0].ref)
	require.True(t, d.needCharge[0].start)
	require.EqualValues(t, shim.ExitStartFailed, d.needCharge[0].exitCode)

	obs.charges = notCharged(ref)
	d = supervise(run, obs, testLimits)
	s := slotOf(d.status, 0)
	require.True(t, s.LastFailure.Counted)
	require.Contains(t, s.LastFailure.Message, "before it was ready")
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)
	require.Equal(t, []restartRecord{{node: "a", counted: true, reason: RestartStart}}, d.restarts)
}

func TestNodeSucceedsOnCoordinatorDone(t *testing.T) {
	run := parallelRun("a", "b")
	slotsRunning(run, 1, 1)
	nodeOf(run.Status, "b").Phase, nodeOf(run.Status, "b").Attempt = v1alpha1.NodeRunning, 1
	pods := podsOf(uReplica("a", 0, 1), uPod("b", 1))
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(true, 7)}, testLimits)
	require.Equal(t, v1alpha1.NodeSucceeded, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase, "node b still runs")
	require.Empty(t, d.deletes, "the replica pod is left to exit by itself")
	require.Empty(t, d.replicaCreates)

	// Through the reconciler's pass: the progress reading brings it.
	w := newReplicaSim(t, nil, simMode{})
	w.settleReplica()
	w.done = true
	for range 3 {
		w.now = w.now.Add(time.Minute)
		w.runPass(true)
	}
	st := w.status()
	require.Equal(t, v1alpha1.NodeSucceeded, nodeOf(st, "a").Phase)
	require.Equal(t, v1alpha1.RunRunning, st.Phase)
	require.False(t, finished(w.pods["a-r0-1"]), "still running, not deleted")
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 0, w.now)
	w.pods["b-1"] = uExited("b", 1, 0, w.now)
	w.runPass(true)
	require.Equal(t, v1alpha1.RunSucceeded, w.status().Phase)
}

func TestPodsExitZeroIsNotSuccess(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	obs := observation{now: sNow, pods: podsOf(uReplicaExited("a", 0, 1, 0, sNow))}
	d := supervise(run, obs, testLimits)
	require.True(t, d.needCoord, "exit 0: is the node done?")

	obs.coord = coordParallel(false, 0)
	d = supervise(run, obs, testLimits)
	a := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeRunning, a.Phase)
	require.False(t, a.Slots[0].LastFailure.Counted)
	require.Equal(t, ReasonExitedBeforeDone, a.Slots[0].LastFailure.Reason)
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates, "the slot is started again")

	// More slots live than wanted: the one that exited 0 is not replaced.
	slotsRunning(run, 1, 1, 1)
	obs.pods = podsOf(uReplica("a", 0, 1), uReplicaExited("a", 1, 1, 0, sNow))
	d = supervise(run, obs, testLimits)
	require.Empty(t, d.replicaCreates)
	require.EqualValues(t, 1, slotOf(d.status, 1).LastFailure.Attempt)
	require.Nil(t, slotOf(d.status, 1).NextAttemptTime)
	require.Equal(t, v1alpha1.NodeRunning, nodeOf(d.status, "a").Phase)
}

func TestSlotsKeepAttemptsAcrossGaps(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 2, 3, 5)
	run.Status.Nodes[0].Replicas = ptr(int32(1)) // scaled down
	obs := observation{now: sNow, pods: podsOf(uReplica("a", 0, 3), uReplicaExited("a", 1, 5, 0, sNow)),
		coord: coordParallel(false, 0)}
	d := supervise(run, obs, testLimits)
	require.Empty(t, d.replicaCreates, "slot 1 is not wanted")
	require.Len(t, nodeOf(d.status, "a").Slots, 2, "slots never shrink")

	// Scaled up again: slot 1 goes on from its attempt.
	run.Status = d.status
	nodeOf(run.Status, "a").Replicas = ptr(int32(2))
	obs.coord = coordView{}
	d = supervise(run, obs, testLimits)
	require.Equal(t, []slotRef{{"a", 1, 6}}, d.replicaCreates)

	// With slot 0 gone and one replica wanted, the lowest free slot is 0.
	run = parallelRun("a")
	slotsRunning(run, 1, 3, 5)
	nodeOf(run.Status, "a").Slots[1].LastFailure = &v1alpha1.NodeFailure{Attempt: 5}
	nodeOf(run.Status, "a").Slots[1].Phase = v1alpha1.NodeSucceeded
	obs = observation{now: sNow, pods: podsOf(uReplicaExited("a", 0, 3, shim.ExitReplace, sNow)), coord: coordParallel(false, 0)}
	d = supervise(run, obs, testLimits)
	require.Equal(t, []slotRef{{"a", 0, 4}}, d.replicaCreates)
}

func TestCancelStopsReplicas(t *testing.T) {
	run := parallelRun("a", "b")
	slotsRunning(run, 1, 1, 1)
	nodeOf(run.Status, "b").Phase, nodeOf(run.Status, "b").Attempt = v1alpha1.NodeRunning, 1
	pods := podsOf(uReplica("a", 0, 1), uReplica("a", 1, 1), uPod("b", 1))
	run.Spec.Cancel = true
	d := supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.ElementsMatch(t, []string{"a-r0-1", "a-r1-1", "b-1"}, podNames(d.deletes))

	// The node fails (its counter exhausted): the run fails, and every pod
	// still running is stopped.
	run.Spec.Cancel = false
	run.Spec.MaxRestarts = ptr(int32(0))
	pods = podsOf(uReplicaExited("a", 0, 1, 3, sNow), uReplica("a", 1, 1), uPod("b", 1))
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0),
		charges: notCharged(slotRef{"a", 0, 1})}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.ElementsMatch(t, []string{"a-r1-1", "b-1"}, podNames(d.deletes))
	require.Contains(t, d.status.Message, "gave up")
}

func podNames(pods []*corev1.Pod) []string {
	var out []string
	for _, p := range pods {
		out = append(out, p.Name)
	}
	return out
}

// TestUncountedReplacementBacksOff: replacements without counting start at
// once, until they repeat in the slot without the node committing anything
// more; then the slot backs off over its own count of endings, and the
// first commit ends that.
func TestUncountedReplacementBacksOff(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	now := sNow
	end := func(committed int64) decision {
		t.Helper()
		attempt := int(slotOf(run.Status, 0).Attempt)
		obs := observation{now: now, pods: podsOf(uReplicaExited("a", 0, attempt, shim.ExitReplace, now)),
			coord: coordParallel(false, committed)}
		d := supervise(run, obs, testLimits)
		run.Status = d.status
		return d
	}
	start := func() {
		t.Helper()
		if next := slotOf(run.Status, 0).NextAttemptTime; next != nil {
			now = next.Time
		}
		d := supervise(run, observation{now: now}, testLimits)
		require.Len(t, d.replicaCreates, 1)
		run.Status = d.status
	}

	d := end(10)
	require.Len(t, d.replicaCreates, 1, "the first replacement starts at once")
	require.EqualValues(t, 1, slotOf(run.Status, 0).ConsecutiveEndings)
	for i, want := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second} {
		d = end(10)
		require.Empty(t, d.replicaCreates, "replacement %d", i+2)
		s := slotOf(run.Status, 0)
		require.EqualValues(t, i+2, s.ConsecutiveEndings)
		require.Equal(t, v1alpha1.NodeBackoff, s.Phase)
		require.Equal(t, now.Add(want), s.NextAttemptTime.Time, "replacement %d", i+2)
		require.False(t, s.LastFailure.Counted)
		start()
	}
	a := nodeOf(run.Status, "a")
	require.Zero(t, a.ConsecutiveFailures, "nothing was counted")
	require.Zero(t, a.UncountedStreak, "the node's own streak is for nodes that are not parallel")

	d = end(11)
	require.Len(t, d.replicaCreates, 1, "committed grew: at once again")
	require.EqualValues(t, 1, slotOf(run.Status, 0).ConsecutiveEndings)
}

// TestCrashLoopingSlotDoesNotDelayOthers: one slot's failures back off
// that slot only.
func TestCrashLoopingSlotDoesNotDelayOthers(t *testing.T) {
	run := parallelRun("a")
	run.Spec.MaxRestarts = ptr(int32(10))
	slotsRunning(run, 2, 1, 1)
	now := sNow
	for i := range 5 {
		attempt := int(slotOf(run.Status, 0).Attempt)
		d := supervise(run, observation{now: now, pods: podsOf(uReplicaExited("a", 0, attempt, 3, now), uReplica("a", 1, 1)),
			coord: coordParallel(false, 0), charges: notCharged(slotRef{"a", 0, attempt})}, testLimits)
		run.Status = d.status
		require.EqualValues(t, i+1, slotOf(run.Status, 0).ConsecutiveEndings)
		if i < 4 {
			now = slotOf(run.Status, 0).NextAttemptTime.Time
			d = supervise(run, observation{now: now, pods: podsOf(uReplica("a", 1, 1))}, testLimits)
			require.Equal(t, []slotRef{{"a", 0, attempt + 1}}, d.replicaCreates)
			run.Status = d.status
		}
	}
	require.EqualValues(t, 5, nodeOf(run.Status, "a").ConsecutiveFailures)
	require.True(t, slotWaiting(&nodeOf(run.Status, "a").Slots[0], now))

	// Slot 1's first ending that does not count: replaced at once.
	d := supervise(run, observation{now: now, pods: podsOf(uReplicaExited("a", 1, 1, shim.ExitReplace, now)),
		coord: coordParallel(false, 0)}, testLimits)
	require.Equal(t, []slotRef{{"a", 1, 2}}, d.replicaCreates)
	require.Nil(t, slotOf(d.status, 1).NextAttemptTime)
	require.EqualValues(t, 1, slotOf(d.status, 1).ConsecutiveEndings)

	// Slot 1's first counted failure, after slot 0's five: its own first
	// backoff (1 s), not the node's sixth.
	d = supervise(run, observation{now: now, pods: podsOf(uReplicaExited("a", 1, 1, 3, now)),
		coord: coordParallel(false, 0), charges: notCharged(slotRef{"a", 1, 1})}, testLimits)
	s1 := slotOf(d.status, 1)
	require.True(t, s1.LastFailure.Counted)
	require.EqualValues(t, 6, nodeOf(d.status, "a").ConsecutiveFailures, "the node's counter goes on")
	require.EqualValues(t, 1, s1.ConsecutiveEndings)
	require.Equal(t, now.Add(time.Second), s1.NextAttemptTime.Time)
}

// TestEvictionOfSeveralSlotsCostsNothing: pods removed from outside are
// replaced at once, however many in one pass.
func TestEvictionOfSeveralSlotsCostsNothing(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 3, 1, 1, 1)
	d := supervise(run, observation{now: sNow, coord: coordParallel(false, 0)}, testLimits)
	require.Equal(t, []slotRef{{"a", 0, 2}, {"a", 1, 2}, {"a", 2, 2}}, d.replicaCreates)
	a := nodeOf(d.status, "a")
	require.Zero(t, a.ConsecutiveFailures)
	for _, s := range a.Slots {
		require.Nil(t, s.NextAttemptTime)
		require.False(t, s.LastFailure.Counted)
	}
}

// TestReplicaLostWithRestartedNode: a replica whose container the kubelet
// reports as Unknown after its node restarted was lost with the node: the
// coordinator is not asked to charge a batch, the ending does not count,
// and the slot is replaced at once.
func TestReplicaLostWithRestartedNode(t *testing.T) {
	run := parallelRun("a")
	run.Spec.MaxRestarts = ptr(int32(0))
	slotsRunning(run, 1, 1)
	lost := uReplicaExited("a", 0, 1, 255, sNow)
	lost.Status.ContainerStatuses[0].State.Terminated.Reason = "Unknown"
	d := supervise(run, observation{now: sNow, pods: podsOf(lost), coord: coordParallel(false, 0)}, testLimits)
	require.Empty(t, d.needCharge, "no batch is charged")
	s := slotOf(d.status, 0)
	require.False(t, s.LastFailure.Counted)
	require.Equal(t, "Unknown", s.LastFailure.Reason)
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates, "replaced at once")
	require.Zero(t, nodeOf(d.status, "a").ConsecutiveFailures)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	require.Equal(t, []restartRecord{{node: "a", counted: false, reason: RestartDeleted}}, d.restarts)
}

// TestSurplusEndingIsNotReplaced: an ending that does not count is
// replaced only while fewer slots than wanted are live.
func TestSurplusEndingIsNotReplaced(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 2, 1, 1, 1)
	pods := podsOf(uReplica("a", 0, 1), uReplica("a", 2, 1)) // slot 1's pod is gone
	d := supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.False(t, d.needCoord, "an ending that is not replaced needs no progress")
	require.Empty(t, d.replicaCreates)
	s := slotOf(d.status, 1)
	require.EqualValues(t, 1, s.LastFailure.Attempt, "recorded, so not judged again")
	require.Equal(t, v1alpha1.NodePending, s.Phase)
	require.Nil(t, s.NextAttemptTime)
	require.Zero(t, s.ConsecutiveEndings)
	require.NotContains(t, s.Message, "replacing")
	require.Zero(t, nodeOf(d.status, "a").UncountedStreak)
	for _, ev := range d.events {
		require.Equal(t, corev1.EventTypeNormal, ev.typ)
		require.NotContains(t, ev.note, "replacing")
	}

	// Again: nothing changes.
	run.Status = d.status
	again := supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Equal(t, d.status, again.status)
	require.Empty(t, again.events)

	// Three wanted: the empty slot is filled.
	nodeOf(run.Status, "a").Replicas = ptr(int32(3))
	d = supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Equal(t, []slotRef{{"a", 1, 2}}, d.replicaCreates)
}

// TestDrainingReplicaKeepsSlot: a replica being deleted that still runs
// (finishing its batch within the grace period) keeps its slot until it
// ends, or until it is taken to be stuck.
func TestDrainingReplicaKeepsSlot(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	p := uReplica("a", 0, 1)
	p.DeletionTimestamp = &metav1.Time{Time: sNow.Add(30 * time.Second)}
	p.DeletionGracePeriodSeconds = ptr(int64(30))
	d := supervise(run, observation{now: sNow, pods: podsOf(p)}, testLimits)
	require.Empty(t, d.replicaCreates)
	require.True(t, slotLive(&nodeOf(d.status, "a").Slots[0]))
	require.Equal(t, 30*time.Second+stuckTerminating+time.Millisecond, d.requeue, "woken when it would be stuck")

	// Past the bound it is replaced, without counting.
	d = supervise(run, observation{now: sNow.Add(30*time.Second + stuckTerminating + time.Second), pods: podsOf(p),
		coord: coordParallel(false, 0)}, testLimits)
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates)
	require.Equal(t, ReasonPodStuckTerminating, slotOf(d.status, 0).LastFailure.Reason)
}

// TestExitZeroWaitsForReading: whether exit 0 is the node's end needs a
// reading; a failed one leaves the slot as it is, to be judged later.
func TestExitZeroWaitsForReading(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	obs := observation{now: sNow, pods: podsOf(uReplicaExited("a", 0, 1, 0, sNow)),
		coord: coordView{read: true, err: errors.New("unavailable")}}
	d := supervise(run, obs, testLimits)
	require.Empty(t, d.replicaCreates)
	s := slotOf(d.status, 0)
	require.Nil(t, s.LastFailure, "not judged")
	require.True(t, slotLive(&s))
	require.Equal(t, settlePoll, d.requeue)
}

// TestExitZeroReadRespectsBreaker: while the coordinator cannot be read,
// a replica that exited 0 waits for the progress breaker, not for one
// second, and no reading is asked for before the breaker allows it.
func TestExitZeroReadRespectsBreaker(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	pods := podsOf(uReplicaExited("a", 0, 1, 0, sNow))
	blocked := sNow.Add(30 * time.Second)

	d := supervise(run, observation{now: sNow, pods: pods, blocked: blocked,
		coord: coordView{read: true, err: errors.New("unavailable")}}, testLimits)
	require.Equal(t, 30*time.Second, d.requeue, "the failed reading is asked again when the breaker allows")
	require.True(t, slotLive(&nodeOf(d.status, "a").Slots[0]))

	d = supervise(run, observation{now: sNow.Add(time.Second), pods: pods, blocked: blocked}, testLimits)
	require.False(t, d.needCoord, "no reading while the breaker is open")
	require.Equal(t, 29*time.Second, d.requeue)
	require.Empty(t, d.replicaCreates)

	// Through the pass: a failed reading trips the breaker; passes before it
	// do not read again.
	w := newReplicaSim(t, nil, simMode{})
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 0, w.now)
	w.coordErr, w.coordCalls = errors.New("unavailable"), 0
	w.calls, w.crash, w.proof = 0, 0, -1
	w.pass = w.runAt(w.latest())
	res, err := supervisePass(context.Background(), w, w.pass, func() time.Time { return w.now }, testLimits)
	require.NoError(t, err)
	require.Equal(t, 1, w.coordCalls)
	require.GreaterOrEqual(t, res.RequeueAfter, testLimits.progressInterval)
	for range 5 {
		w.now = w.now.Add(time.Second)
		w.runPass(true)
	}
	require.Equal(t, 1, w.coordCalls, "no reading before the breaker allows it")
	w.now = w.breaker
	w.coordErr = nil
	w.runPass(true)
	require.Equal(t, 2, w.coordCalls)
	require.EqualValues(t, 1, slotOf(w.status(), 0).LastFailure.Attempt, "judged once the reading came")
}

// TestFinishedMalformedPodDeletedOnce: a finished pod with a malformed
// replica label is deleted by the malformed-label rule and not pruned as
// well.
func TestFinishedMalformedPodDeletedOnce(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	pods := []*corev1.Pod{uReplica("a", 0, 1)}
	for i := range 5 {
		bad := uReplicaExited("a", 0, 7+i, 0, sNow)
		bad.Name, bad.Labels[names.LabelReplica] = fmt.Sprintf("a-rx-%d", 7+i), "x"
		pods = append(pods, bad)
	}
	d := supervise(run, observation{now: sNow, pods: podsOf(pods...)}, testLimits)
	require.ElementsMatch(t, []string{"a-rx-7", "a-rx-8", "a-rx-9", "a-rx-10", "a-rx-11"}, podNames(d.deletes),
		"each once")
}

// TestReplicaPrunedPerNode: finished replica pods are kept per node, the
// newest by finish time across slots; the pod of a slot whose ending is
// not recorded is never pruned.
func TestReplicaPrunedPerNode(t *testing.T) {
	var pods []*corev1.Pod
	for slot := range 6 {
		pods = append(pods, uReplicaExited("a", slot, 1, 0, sNow.Add(time.Duration(slot)*time.Second)))
	}
	run := parallelRun("a")
	slotsRunning(run, 6, 1, 1, 1, 1, 1, 1)
	for i := 1; i < 6; i++ { // all but slot 0 recorded
		nodeOf(run.Status, "a").Slots[i].LastFailure = &v1alpha1.NodeFailure{Attempt: 1}
	}
	st := run.Status
	got := prunableExcept(podsOf(pods...), 3, func(node string, p attemptPod) bool { return protectedReplica(st, node, p) })
	require.ElementsMatch(t, []string{"a-r1-1", "a-r2-1"}, podNames(got),
		"slots 3..5 are the newest; slot 0 is not recorded yet")
}

// TestMalformedReplicaLabelDeleted: a pod of the run whose replica label is
// not a slot is deleted, with a warning naming it.
func TestMalformedReplicaLabelDeleted(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	bad := uReplica("a", 0, 7)
	bad.Name, bad.Labels[names.LabelReplica] = "a-r00-7", "00"
	d := supervise(run, observation{now: sNow, pods: podsOf(uReplica("a", 0, 1), bad)}, testLimits)
	require.Equal(t, []string{"a-r00-7"}, podNames(d.deletes))
	require.Len(t, d.events, 1)
	require.Equal(t, corev1.EventTypeWarning, d.events[0].typ)
	require.Equal(t, reasonMalformedReplica, d.events[0].reason)
	require.Contains(t, d.events[0].note, "a-r00-7")
	require.EqualValues(t, 1, slotOf(d.status, 0).Attempt, "no slot takes it")

	// Being deleted: not again.
	bad.DeletionTimestamp = &metav1.Time{Time: sNow}
	d = supervise(run, observation{now: sNow, pods: podsOf(uReplica("a", 0, 1), bad)}, testLimits)
	require.Empty(t, d.deletes)
	require.Empty(t, d.events)
}

// TestPodNamesCheckLabels: a pod of the run that holds the name of another
// pod to create or read (another node's, or a replica's) is foreign, in
// both directions.
func TestPodNamesCheckLabels(t *testing.T) {
	t.Parallel()
	spec := inlineSpec()
	spec.Nodes[1].Recovery, spec.Nodes[1].Parallel = "", &v1alpha1.Parallel{MaxReplicas: 4}
	s := newSupEnvOf(t, spec, "", nil)
	run := s.getRun(runName)
	w := &apiWorld{r: s.r, run: run}

	// A replica-labelled pod under src's attempt-1 name.
	impostor, err := s.r.buildPod(run, srcNode, 1)
	require.NoError(t, err)
	impostor.Labels[names.LabelReplica] = "0"
	require.NoError(t, s.c.Create(s.ctx, impostor))
	got, err := w.getPod(s.ctx, srcNode, 1)
	require.NoError(t, err)
	require.Nil(t, got, "not src's pod")
	var foreign *foreignPodError
	require.ErrorAs(t, w.createPod(s.ctx, run, podRef{srcNode, 1}), &foreign)
	require.Contains(t, foreign.Error(), "labels differ")

	// A node pod under dst's slot 0 attempt 1 name.
	impostor, err = s.r.buildReplicaPod(run, slotRef{dstNode, 0, 1})
	require.NoError(t, err)
	delete(impostor.Labels, names.LabelReplica)
	require.NoError(t, s.c.Create(s.ctx, impostor))
	got, err = w.getReplica(s.ctx, slotRef{dstNode, 0, 1})
	require.NoError(t, err)
	require.Nil(t, got, "not the replica's pod")
	require.ErrorAs(t, w.createReplica(s.ctx, run, slotRef{dstNode, 0, 1}), &foreign)

	// The right pods are accepted.
	real, err := s.r.buildPod(run, srcNode, 2)
	require.NoError(t, err)
	require.NoError(t, s.c.Create(s.ctx, real))
	require.NoError(t, w.createPod(s.ctx, run, podRef{srcNode, 2}), "already exists and is src's")
	got, err = w.getPod(s.ctx, srcNode, 2)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.NoError(t, w.createReplica(s.ctx, run, slotRef{dstNode, 1, 1}))
	got, err = w.getReplica(s.ctx, slotRef{dstNode, 1, 1})
	require.NoError(t, err)
	require.NotNil(t, got)
}

// TestParallelRunCreatesOneReplica: on the API server, a run with a
// parallel node gets exactly one replica pod, slot 0 attempt 1, that the
// coordinator accepts as that slot.
func TestParallelRunCreatesOneReplica(t *testing.T) {
	t.Parallel()
	spec := inlineSpec()
	dst := &spec.Nodes[1]
	dst.Recovery = ""
	dst.Parallel = &v1alpha1.Parallel{MaxReplicas: 4}
	s := newSupEnvOf(t, spec, "", nil)
	s.passOK()
	s.passOK()

	var replicas []corev1.Pod
	for _, p := range s.pods() {
		if p.Labels[names.LabelNode] == dstNode {
			replicas = append(replicas, p)
		}
	}
	require.Len(t, replicas, 1)
	p := replicas[0]
	require.Equal(t, ReplicaPodName(s.run, dstNode, 0, 1), p.Name)
	require.True(t, strings.HasSuffix(p.Name, "-dst-r0-1"), p.Name)
	require.Equal(t, "0", p.Labels[names.LabelReplica])
	require.Equal(t, "1", p.Labels[names.LabelAttempt])
	require.Equal(t, string(s.run.UID), p.Labels[names.LabelRunUID])
	require.Equal(t, ptr(int64(30+names.DrainMarginSeconds)), p.Spec.TerminationGracePeriodSeconds)
	v, ok := envValue(t, p.Spec.Containers[0], names.EnvDrainSeconds)
	require.True(t, ok)
	require.Equal(t, "30", v)
	id, err := kube.PodIdentity(&p)
	require.NoError(t, err)
	require.Equal(t, coord.Identity{Namespace: s.ns, RunUID: string(s.run.UID), Node: dstNode, Attempt: 1, Slot: 0}, id)

	n := s.node(dstNode)
	require.Equal(t, []v1alpha1.SlotStatus{{Slot: 0, Attempt: 1, Phase: v1alpha1.NodeRunning}}, n.Slots)
	require.Equal(t, ptr(int32(1)), n.Replicas)
	require.EqualValues(t, 1, s.node(srcNode).Attempt, "the other node is as before")
}

// countedExit is node a with one replica wanted, slot 0 at attempt and its
// pod exited 3 (a failure that counts).
func countedExit(attempt int32) (*v1alpha1.Run, map[string][]attemptPod) {
	run := parallelRun("a")
	run.Spec.MaxRestarts = ptr(int32(10))
	slotsRunning(run, 1, attempt)
	return run, podsOf(uReplicaExited("a", 0, int(attempt), 3, sNow))
}

func TestCountedPodFailureIsCharged(t *testing.T) {
	run, pods := countedExit(1)
	ref := slotRef{"a", 0, 1}
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0)}, testLimits)
	require.Len(t, d.needCharge, 1, "the coordinator is asked first")
	require.Equal(t, ref, d.needCharge[0].ref)
	require.Equal(t, 3, d.needCharge[0].exitCode)
	require.Contains(t, d.needCharge[0].message, "3")

	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0),
		charges: map[slotRef]chargeAnswer{ref: {charged: true}}}, testLimits)
	a := nodeOf(d.status, "a")
	s := a.Slots[0]
	require.False(t, s.LastFailure.Counted)
	require.EqualValues(t, 1, s.LastFailure.Attempt)
	require.True(t, strings.HasPrefix(s.LastFailure.Message, "charged to the batch the replica held: "), s.LastFailure.Message)
	require.Contains(t, s.LastFailure.Message, "exit 3")
	require.Zero(t, a.ConsecutiveFailures, "the node's counter is untouched")
	require.Zero(t, a.FailureProgress)
	require.Equal(t, sNow.Add(time.Second), s.NextAttemptTime.Time, "the slot's own backoff")
	require.Empty(t, d.replicaCreates)

	// Through the pass, with a world that charges.
	w := newReplicaSim(t, nil, simMode{})
	w.charge = func(slotRef) (bool, error) { return true, nil }
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	w.runPass(true)
	require.Len(t, w.reports, 1)
	require.Equal(t, chargeRequest{ref: ref, exitCode: 3, message: w.reports[0].message}, w.reports[0])
	st := w.status()
	require.False(t, slotOf(st, 0).LastFailure.Counted)
	require.Zero(t, nodeOf(st, "a").ConsecutiveFailures)
	w.runPass(true)
	require.Len(t, w.reports, 1, "reported once")
}

func TestCountedPodFailureWithoutBatch(t *testing.T) {
	run, _ := countedExit(1)
	fail := func(committed int64) {
		t.Helper()
		attempt := int(slotOf(run.Status, 0).Attempt)
		now := sNow.Add(time.Duration(attempt) * time.Minute)
		ref := slotRef{"a", 0, attempt}
		d := supervise(run, observation{now: now, pods: podsOf(uReplicaExited("a", 0, attempt, 3, now)),
			coord: coordParallel(false, committed), charges: notCharged(ref)}, testLimits)
		require.True(t, slotOf(d.status, 0).LastFailure.Counted)
		run.Status = d.status
		d = supervise(run, observation{now: now.Add(time.Minute)}, testLimits)
		require.Len(t, d.replicaCreates, 1)
		run.Status = d.status
	}
	fail(0)
	require.EqualValues(t, 1, nodeOf(run.Status, "a").ConsecutiveFailures, "the node's counter")
	fail(0)
	require.EqualValues(t, 2, nodeOf(run.Status, "a").ConsecutiveFailures)
	fail(5)
	require.EqualValues(t, 1, nodeOf(run.Status, "a").ConsecutiveFailures, "reset: committed grew")
}

func TestChargeCallFails(t *testing.T) {
	run, pods := countedExit(1)
	ref := slotRef{"a", 0, 1}
	failed := map[slotRef]chargeAnswer{ref: {err: errors.New("unavailable")}}
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0), charges: failed}, testLimits)
	s := slotOf(d.status, 0)
	require.Nil(t, s.LastFailure, "nothing recorded")
	require.True(t, slotLive(&s))
	require.Empty(t, d.replicaCreates)
	require.Empty(t, d.needCharge)
	require.Equal(t, settlePoll, d.requeue)
	require.Zero(t, nodeOf(d.status, "a").ConsecutiveFailures)

	// The breaker open: not asked, woken when it allows.
	blocked := sNow.Add(20 * time.Second)
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0), charges: failed, blocked: blocked}, testLimits)
	require.Equal(t, 20*time.Second, d.requeue)
	d = supervise(run, observation{now: sNow, pods: pods, blocked: blocked}, testLimits)
	require.Empty(t, d.needCharge)
	require.False(t, d.needCoord)
	require.Equal(t, 20*time.Second, d.requeue)

	// Answered later: counted once, and not judged again.
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0), charges: notCharged(ref)}, testLimits)
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)
	run.Status = d.status
	d = supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0)}, testLimits)
	require.Empty(t, d.needCharge)
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)

	// Through the pass: the failed call trips the breaker; the call is made
	// again once it allows, and the failure counted once.
	w := newReplicaSim(t, nil, simMode{})
	w.spec.MaxRestarts = ptr(int32(10))
	calls := 0
	w.charge = func(slotRef) (bool, error) {
		calls++
		if calls == 1 {
			return false, errors.New("unavailable")
		}
		return false, nil
	}
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	w.runPass(true)
	require.Equal(t, 1, calls)
	require.True(t, w.breaker.After(w.now), "the breaker is tripped")
	for range 3 {
		w.now = w.now.Add(time.Second)
		w.runPass(true)
	}
	require.Equal(t, 1, calls, "not again before the breaker allows")
	w.now = w.breaker
	w.runPass(true)
	w.runPass(true)
	require.Equal(t, 2, calls)
	require.EqualValues(t, 1, nodeOf(w.status(), "a").ConsecutiveFailures)
	require.True(t, slotOf(w.status(), 0).LastFailure.Counted)
}

// TestChargeBeforeReplacement: until the coordinator answers, the failure
// is not recorded and no replacement pod is created.
func TestChargeBeforeReplacement(t *testing.T) {
	run, pods := countedExit(1)
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0)}, testLimits)
	require.NotEmpty(t, d.needCharge)
	require.Empty(t, d.replicaCreates)
	require.True(t, equality.Semantic.DeepEqual(run.Status, d.status), "nothing decided before the answer")

	w := newReplicaSim(t, nil, simMode{})
	answer := false
	w.charge = func(slotRef) (bool, error) {
		if !answer {
			return false, errors.New("unavailable")
		}
		return true, nil
	}
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	for range 10 {
		w.runPass(true)
		w.now = w.now.Add(time.Minute)
	}
	require.Zero(t, w.createdSlots[slotRef{"a", 0, 2}], "no replacement before the answer")
	require.Nil(t, slotOf(w.status(), 0).LastFailure)
	require.Len(t, w.reports, 10)
	answer = true
	for range 3 {
		w.runPass(true)
		w.now = w.now.Add(time.Minute)
	}
	require.Equal(t, 1, w.createdSlots[slotRef{"a", 0, 2}], "replaced after the answer")
	require.False(t, slotOf(w.status(), 0).LastFailure.Counted)
}

// TestCharge409IsRetried: a 409 (a session of that slot attempt is still
// connected) comes back as coord.ErrReplicaConnected; it is retried at the
// settle poll and does not trip the breaker.
func TestCharge409IsRetried(t *testing.T) {
	codes := []int{http.StatusConflict, http.StatusOK}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		code := codes[0]
		codes = codes[1:]
		rw.WriteHeader(code)
		if code == http.StatusOK {
			_ = json.NewEncoder(rw).Encode(coordapi.ReplicaFailed{Charged: true})
		} else {
			_, _ = rw.Write([]byte("still connected"))
		}
	}))
	defer srv.Close()
	client := coordapi.NewClient(srv.URL, func() (string, error) { return "t", nil }, nil)
	_, conflict := client.ReplicaFailed(context.Background(), "ns", "uid", "a", 0, 1, 3, "exit 3", false)
	require.ErrorIs(t, conflict, coord.ErrReplicaConnected)
	charged, err := client.ReplicaFailed(context.Background(), "ns", "uid", "a", 0, 1, 3, "exit 3", false)
	require.NoError(t, err)
	require.True(t, charged)

	w := newReplicaSim(t, nil, simMode{})
	calls := 0
	w.charge = func(slotRef) (bool, error) {
		calls++
		if calls == 1 {
			return false, conflict
		}
		return true, nil
	}
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	w.calls, w.crash, w.proof = 0, 0, -1
	w.pass = w.runAt(w.latest())
	res, err := supervisePass(context.Background(), w, w.pass, func() time.Time { return w.now }, testLimits)
	require.NoError(t, err)
	require.Equal(t, settlePoll, res.RequeueAfter)
	require.False(t, w.breaker.After(w.now), "a 409 does not trip the breaker")
	require.Nil(t, slotOf(w.status(), 0).LastFailure)
	w.now = w.now.Add(settlePoll)
	w.runPass(true)
	require.Equal(t, 2, calls)
	require.False(t, slotOf(w.status(), 0).LastFailure.Counted, "charged at the retry")
}

// TestCharge4xxDoesNotTripTheBreaker: a report the coordinator refuses
// with a 4xx (coordapi.ErrRejected) answers that request only: the breaker
// shared by every run is not tripped, and the slot is asked again at the
// progress interval, not at the settle poll. So it is with coord.ErrNoRoom,
// which says that one run waits for memory.
func TestCharge4xxDoesNotTripTheBreaker(t *testing.T) {
	t.Run("rejected", func(t *testing.T) {
		chargeRefused(t, fmt.Errorf("coordapi: POST: 400 Bad Request: malformed body: %w", coordapi.ErrRejected))
	})
	t.Run("no room", func(t *testing.T) { chargeRefused(t, fmt.Errorf("429: %w", coord.ErrNoRoom)) })
}

func chargeRefused(t *testing.T, rejected error) {
	run, pods := countedExit(1)
	ref := slotRef{"a", 0, 1}
	d := supervise(run, observation{now: sNow, pods: pods, coord: coordParallel(false, 0),
		charges: map[slotRef]chargeAnswer{ref: {err: rejected}}}, testLimits)
	require.Nil(t, slotOf(d.status, 0).LastFailure, "nothing recorded")
	require.Equal(t, testLimits.progressInterval, d.requeue, "asked again at the progress interval")

	w := newReplicaSim(t, nil, simMode{})
	calls := 0
	w.charge = func(slotRef) (bool, error) {
		calls++
		if calls == 1 {
			return false, rejected
		}
		return false, nil
	}
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	w.calls, w.crash, w.proof = 0, 0, -1
	w.pass = w.runAt(w.latest())
	res, err := supervisePass(context.Background(), w, w.pass, func() time.Time { return w.now }, testLimits)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.False(t, w.breaker.After(w.now), "a 4xx does not trip the breaker")
	require.Equal(t, testLimits.progressInterval, res.RequeueAfter)
	w.now = w.now.Add(testLimits.progressInterval)
	w.runPass(true)
	require.Equal(t, 2, calls)
	require.True(t, slotOf(w.status(), 0).LastFailure.Counted, "counted at the retry")
}

// TestCharge409GivesUpAfterBound: once the pod has been finished for
// longer than replicaConnectedBound, a 409 is taken as "held no batch":
// the node's counter, the slot replaced, and no further report.
func TestCharge409GivesUpAfterBound(t *testing.T) {
	run, pods := countedExit(1)
	ref := slotRef{"a", 0, 1}
	connected := map[slotRef]chargeAnswer{ref: {err: fmt.Errorf("409: %w", coord.ErrReplicaConnected)}}
	d := supervise(run, observation{now: sNow.Add(replicaConnectedBound), pods: pods, coord: coordParallel(false, 0),
		charges: connected}, testLimits)
	require.Nil(t, slotOf(d.status, 0).LastFailure, "within the bound: asked again")
	require.Equal(t, settlePoll, d.requeue)

	now := sNow.Add(replicaConnectedBound + time.Second)
	d = supervise(run, observation{now: now, pods: pods, coord: coordParallel(false, 0), charges: connected}, testLimits)
	s := slotOf(d.status, 0)
	require.True(t, s.LastFailure.Counted, "not charged")
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)
	require.Equal(t, now.Add(time.Second), s.NextAttemptTime.Time)

	run.Status = d.status
	d = supervise(run, observation{now: now.Add(time.Second), pods: pods}, testLimits)
	require.Empty(t, d.needCharge, "no further report")
	require.Equal(t, []slotRef{{"a", 0, 2}}, d.replicaCreates, "replaced")
	require.EqualValues(t, 1, nodeOf(d.status, "a").ConsecutiveFailures)
}

// TestCharge409DoesNotStarveProgress: while a report keeps getting 409,
// the run's progress is still read when due, so the node still scales.
func TestCharge409DoesNotStarveProgress(t *testing.T) {
	w := newReplicaSim(t, nil, simMode{})
	w.charge = func(slotRef) (bool, error) { return false, fmt.Errorf("409: %w", coord.ErrReplicaConnected) }
	w.settleReplica()
	w.pods["a-r0-1"] = uReplicaExited("a", 0, 1, 3, w.now)
	w.parallel.Backlog = 50 * mib
	w.runPass(true)
	reads := w.coordCalls
	for range 4 {
		w.now = w.now.Add(testLimits.progressInterval)
		w.runPass(true)
	}
	require.Greater(t, w.coordCalls, reads, "progress read while the report gets 409")
	require.Equal(t, ptr(int32(4)), nodeOf(w.status(), "a").Replicas, "scaled on the reading")
	require.Nil(t, slotOf(w.status(), 0).LastFailure, "slot 0 still waits for its answer")
	require.Greater(t, len(w.reports), 4, "asked at every pass")
}

// TestChargeReportsBounded: a pass reports at most reportConcurrency
// failures at once and starts none once the budget has passed; the rest
// are deferred to later passes, and no slot is replaced without its
// answer.
func TestChargeReportsBounded(t *testing.T) {
	const n = 64
	w := newReplicaSim(t, nil, simMode{})
	st := &w.history[0]
	st.Resolved[0].Parallel.MaxReplicas = n
	attempts := make([]int32, n)
	for i := range attempts {
		attempts[i] = 1
		w.pods[replicaName(slotRef{"a", i, 1})] = uReplicaExited("a", i, 1, 3, w.now)
	}
	run := &v1alpha1.Run{Status: *st}
	slotsRunning(run, n, attempts...)
	*st = run.Status
	w.parallel.Backlog = math.MaxUint64
	w.reportDelay = 100 * time.Millisecond
	w.answered, w.counted = map[slotRef]bool{}, map[slotRef]time.Time{}
	for i := range n {
		w.counted[slotRef{"a", i, 1}] = w.now
	}
	w.charge = func(slotRef) (bool, error) { return true, nil }
	inner := w.reportDelay
	lim := testLimits
	lim.reportBudget = 250 * time.Millisecond

	w.calls, w.crash, w.proof = 0, 0, -1
	w.pass = w.runAt(w.latest())
	start := time.Now()
	res, err := supervisePass(context.Background(), w, w.pass, func() time.Time { return w.now }, lim)
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Less(t, elapsed, lim.reportBudget+inner+200*time.Millisecond, "within the budget plus one call")
	require.Equal(t, reportConcurrency, w.peakReports, "at most reportConcurrency at once")
	asked := len(w.reports)
	require.Greater(t, asked, 0)
	require.Less(t, asked, n, "the rest deferred")
	recorded := 0
	for i := range n {
		if f := slotOf(w.status(), i).LastFailure; f != nil {
			recorded++
			require.True(t, w.answered[slotRef{"a", i, 1}])
		}
	}
	require.Equal(t, asked, recorded, "the answered ones recorded")
	require.Equal(t, settlePoll, res.RequeueAfter)

	// Later passes ask the rest; each is asked once it is its turn.
	for range 20 {
		w.now = w.now.Add(time.Minute)
		w.calls, w.crash, w.proof = 0, 0, -1
		w.pass = w.runAt(w.latest())
		_, err := supervisePass(context.Background(), w, w.pass, func() time.Time { return w.now }, lim)
		require.NoError(t, err)
	}
	require.Len(t, w.answered, n)
	require.Len(t, w.reports, n, "each asked once")
}

func TestWorstBatchFailsTheRun(t *testing.T) {
	run := parallelRun("a", "b")
	run.Spec.MaxRestarts = ptr(int32(2))
	slotsRunning(run, 1, 1)
	b := nodeOf(run.Status, "b")
	b.Phase, b.Attempt = v1alpha1.NodeRunning, 1
	pods := podsOf(uReplica("a", 0, 1), uPod("b", 1))
	worst := func(failures int) coordView {
		c := coordParallel(false, 3)
		c.status.Nodes["a"].Parallel.Worst = &coord.BatchFailure{InputOffset: 73400320, Failures: failures, Message: "exit 1: boom"}
		return c
	}
	d := supervise(run, observation{now: sNow, pods: pods, coord: worst(2)}, testLimits)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase, "as many failures as maxRestarts: not yet")
	require.Equal(t, v1alpha1.NodeRunning, nodeOf(d.status, "a").Phase)

	d = supervise(run, observation{now: sNow, pods: pods, coord: worst(3)}, testLimits)
	const msg = "node a: the batch at input offset 73400320 failed 3 times: exit 1: boom"
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, msg, d.status.Message)
	a := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeFailed, a.Phase)
	require.Equal(t, msg, a.Message)
	require.Equal(t, &v1alpha1.FailedBatch{InputOffset: 73400320, Failures: 3, Message: "exit 1: boom"}, a.FailedBatch)
	require.ElementsMatch(t, []string{"a-r0-1", "b-1"}, podNames(d.deletes))

	// A stale reading fails nothing.
	nodeOf(run.Status, "a").FailedBatch = &v1alpha1.FailedBatch{InputOffset: 73400320, Failures: 9, Message: "x"}
	d = supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
}

// TestScalingSimulation drives the pass through random backlogs, busy
// slots, replica endings and charge answers (some failing), under every
// kind of staleness, crash and lost answer: no slot attempt is created
// twice or after the terminal phase (createReplica checks), attempts only
// rise, and the replicas wanted and the live slots stay within
// 1..maxReplicas.
func TestScalingSimulation(t *testing.T) {
	conflict := fmt.Errorf("coordapi: POST: 409 Conflict: still connected: %w", coord.ErrReplicaConnected)
	backlogs := []uint64{0, 10 * mib, 40 * mib, 70 * mib, 1 << 40, math.MaxUint64}
	ends := []int32{3, shim.ExitReplace, 0, 137, shim.ExitTerminated, -1}
	var scaledUp, reports, stopped, countedEnds int
	for _, mode := range []simMode{
		{}, {staleRun: true}, {stalePods: true}, {crashes: true}, {lostCreates: true},
		{staleRun: true, stalePods: true, crashes: true, lostCreates: true},
	} {
		for seed := range uint64(40) {
			rng := rand.New(rand.NewPCG(seed, 13))
			w := newReplicaSim(t, rng, mode)
			w.spec.MaxRestarts = ptr(int32(30))
			w.drain, w.draining = true, map[string]int{}
			w.counted, w.answered, w.recorded, w.truth = map[slotRef]time.Time{}, map[slotRef]bool{}, map[slotRef]int{}, map[slotRef]bool{}
			w.charge = func(ref slotRef) (bool, error) {
				_, known := w.truth[ref]
				switch rng.IntN(4) {
				case 0:
					return false, errors.New("unavailable")
				case 1:
					if !known { // once it answered, the session is gone
						return false, conflict
					}
				}
				// The coordinator's answer for a pod is always the same.
				if _, ok := w.truth[ref]; !ok {
					w.truth[ref] = rng.IntN(2) == 0
				}
				return w.truth[ref], nil
			}
			check := func(clean bool) {
				t.Helper()
				st := w.status()
				a := nodeOf(st, "a")
				if a.Replicas != nil {
					require.GreaterOrEqual(t, *a.Replicas, int32(1), "mode %+v seed %d", mode, seed)
					require.LessOrEqual(t, *a.Replicas, int32(4), "mode %+v seed %d", mode, seed)
				}
				require.LessOrEqual(t, liveSlots(a), 4, "mode %+v seed %d", mode, seed)
				if !clean {
					return
				}
				// After a clean pass: at most one running pod per slot (an
				// older attempt's pod is deleted once a newer one is
				// recorded: checkNoSupersededPods) and at most maxReplicas
				// running pods of the node. Pods being deleted are on their
				// way out and not counted.
				running, perSlot := 0, map[string]int{}
				for _, p := range w.pods {
					if slot, ok := p.Labels[names.LabelReplica]; ok && !finished(p) && p.DeletionTimestamp == nil {
						running++
						perSlot[slot]++
						require.Equal(t, 1, perSlot[slot], "two running pods in slot %s (mode %+v seed %d)", slot, mode, seed)
					}
				}
				require.LessOrEqual(t, running, 4, "mode %+v seed %d", mode, seed)
			}
			for range 120 {
				w.parallel.Backlog = backlogs[rng.IntN(len(backlogs))]
				w.parallel.Busy = nil
				for slot := range 4 {
					if rng.IntN(2) == 0 {
						w.parallel.Busy = append(w.parallel.Busy, slot)
					}
				}
				if rng.IntN(3) == 0 {
					var live []*corev1.Pod
					for _, name := range sortedKeys(w.pods) {
						if p := w.pods[name]; p.Labels[names.LabelReplica] != "" && !finished(p) {
							live = append(live, p)
						}
					}
					if len(live) > 0 {
						p := live[rng.IntN(len(live))]
						slot, _ := strconv.Atoi(p.Labels[names.LabelReplica])
						attempt, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
						if code := ends[rng.IntN(len(ends))]; code < 0 {
							w.gone = append(w.gone, p)
							delete(w.pods, p.Name)
							delete(w.draining, p.Name)
						} else {
							ended := uReplicaExited("a", slot, attempt, code, w.now)
							ended.DeletionTimestamp, ended.DeletionGracePeriodSeconds = p.DeletionTimestamp, p.DeletionGracePeriodSeconds
							w.pods[p.Name] = ended
							a := nodeOf(w.status(), "a")
							current := slot < len(a.Slots) && int(a.Slots[slot].Attempt) == attempt && slotLive(&a.Slots[slot])
							// Only the pod of a slot's live attempt is judged; an
							// older one (its create given up as lost) is not.
							if current && classifyReplica(ended, attempt, w.now, time.Time{}, scaleUp{}).Counted {
								w.counted[slotRef{"a", slot, attempt}] = w.now
								countedEnds++
							}
						}
					}
				}
				if rng.IntN(4) == 0 {
					w.parallel.Committed++
				}
				w.advanceDrains()
				w.now = w.now.Add(time.Duration(rng.IntN(40)) * time.Second)
				clean := rng.IntN(3) == 0
				w.runPass(clean)
				check(clean)
				if terminal(w.status().Phase) {
					break
				}
			}
			// The node is done; node b ends; the run ends and is released.
			w.done = true
			for range 40 {
				if b := nodeOf(w.status(), "b"); b.Phase == v1alpha1.NodeRunning {
					name := "b-" + strconv.Itoa(int(b.Attempt))
					if p := w.pods[name]; p != nil && !finished(p) {
						w.pods[name] = uExited("b", int(b.Attempt), 0, w.now)
					}
				}
				w.advanceDrains()
				w.runPass(false)
				w.runPass(true)
				check(true)
				if w.status().CoordinatorReleased && len(w.draining) == 0 {
					break
				}
				w.now = w.now.Add(time.Minute)
			}
			require.True(t, w.status().CoordinatorReleased, "mode %+v seed %d: %+v", mode, seed, w.status())
			require.True(t, terminal(w.status().Phase))
			for _, p := range w.pods {
				require.True(t, finished(p), "pod %s still runs after the run ended (mode %+v seed %d)", p.Name, mode, seed)
			}
			if w.lastSlotMade["a/3"] > 0 {
				scaledUp++
			}
			reports += len(w.reports)
			stopped += w.stopped
		}
	}
	t.Logf("runs reaching slot 3: %d; counted endings: %d; failures reported: %d; running replicas stopped: %d",
		scaledUp, countedEnds, reports, stopped)
	require.Positive(t, scaledUp, "the simulation scales up")
	require.Positive(t, reports, "the simulation reports failures")
	require.Positive(t, stopped, "the simulation scales down")
}

// checkRecorded, for each status write of the scaling simulation: every
// slot ending is recorded once; a counted ending is either charged (a
// message saying so, not counted) or added to the node's counter, and
// never both; when the coordinator answered, as it answered.
func (w *simWorld) checkRecorded(old, cur v1alpha1.RunStatus) {
	o, n := nodeOf(old, "a"), nodeOf(cur, "a")
	counted := 0
	for i := range n.Slots {
		f := n.Slots[i].LastFailure
		if f == nil || (i < len(o.Slots) && o.Slots[i].LastFailure != nil && o.Slots[i].LastFailure.Attempt == f.Attempt) {
			continue
		}
		ref := slotRef{"a", i, int(f.Attempt)}
		w.recorded[ref]++
		require.Equal(w.t, 1, w.recorded[ref], "the ending of %v recorded twice", ref)
		if _, ok := w.counted[ref]; !ok {
			require.False(w.t, f.Counted, "%v did not end in a way that counts", ref)
			continue
		}
		charged := strings.HasPrefix(f.Message, "charged to the batch the replica held: ")
		require.NotEqual(w.t, charged, f.Counted, "%v: charged or counted, exactly one", ref)
		if truth, ok := w.truth[ref]; ok && w.answered[ref] {
			require.Equal(w.t, truth, charged, "%v recorded as the coordinator answered", ref)
		}
		if f.Counted {
			counted++
		}
	}
	if counted == 0 {
		require.Equal(w.t, o.ConsecutiveFailures, n.ConsecutiveFailures, "the node's counter moves only with a counted ending")
	} else {
		require.True(w.t, n.ConsecutiveFailures == o.ConsecutiveFailures+int32(counted) ||
			(n.ConsecutiveFailures >= 1 && n.ConsecutiveFailures <= int32(counted)),
			"node counter %d -> %d with %d counted endings", o.ConsecutiveFailures, n.ConsecutiveFailures, counted)
	}
}

// A replica's pull deadline counts from its slot's first failed pull.
func TestReplicaPullDeadline(t *testing.T) {
	run := parallelRun("a")
	slotsRunning(run, 1, 1)
	pass := func(at time.Time) decision {
		d := supervise(run, observation{now: at, pods: podsOf(pulling(uReplica("a", 0, 1), "ErrImagePull")),
			coord: coordParallel(false, 0)}, testLimits)
		run.Status = d.status
		return d
	}

	d := pass(sNow)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	require.NotNil(t, nodeOf(d.status, "a").Slots[0].PullFailingSince)
	require.Equal(t, sNow, nodeOf(d.status, "a").Slots[0].PullFailingSince.Time)
	require.Equal(t, 5*time.Minute+time.Millisecond, d.requeue)

	require.Equal(t, v1alpha1.RunRunning, pass(sNow.Add(5*time.Minute)).status.Phase)
	d = pass(sNow.Add(5*time.Minute + time.Millisecond))
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, "busybox:9")
}
