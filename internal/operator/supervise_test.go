package operator

import (
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
)

var testLimits = limits{
	backoffMin: time.Second, backoffMax: 16 * time.Second,
	progressSettle:   30 * time.Second,
	pullDeadline:     5 * time.Minute,
	keepFinished:     3,
	progressInterval: 30 * time.Second,
	scaleDownDelay:   time.Minute,
}

// sNow is the clock of the unit tests, on a whole second.
var sNow = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

// runningRun is a Running run of nodes, each with one output port, and their
// status as the start sequence leaves it.
func runningRun(nodes ...string) *v1alpha1.Run {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns", UID: types.UID("0123456789abcdef")}}
	run.Spec.MaxRestarts = ptr(int32(2))
	run.Status.Phase = v1alpha1.RunRunning
	for _, n := range nodes {
		run.Status.Resolved = append(run.Status.Resolved, v1alpha1.ResolvedNode{ID: n, Outputs: []v1alpha1.ResolvedPort{{Name: "output"}}})
		run.Status.Nodes = append(run.Status.Nodes, v1alpha1.NodeStatus{ID: n, Phase: v1alpha1.NodePending})
	}
	return run
}

func uPod(node string, attempt int) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:   node + "-" + strconv.Itoa(attempt),
		Labels: map[string]string{names.LabelNode: node, names.LabelAttempt: strconv.Itoa(attempt)},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}

func uExited(node string, attempt int, code int32, at time.Time) *corev1.Pod {
	p := uPod(node, attempt)
	p.Status.Phase = corev1.PodFailed
	if code == 0 {
		p.Status.Phase = corev1.PodSucceeded
	}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: names.NodeContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: code, FinishedAt: metav1.NewTime(at)}}}}
	return p
}

func podsOf(ps ...*corev1.Pod) map[string][]attemptPod {
	out := map[string][]attemptPod{}
	for _, p := range ps {
		a, _ := strconv.Atoi(p.Labels[names.LabelAttempt])
		n := p.Labels[names.LabelNode]
		out[n] = append(out[n], attemptPod{attempt: a, pod: p})
	}
	return out
}

// coordSays is a coordinator holding node at attempt with released bytes.
func coordSays(node string, attempt int, connected bool, released uint64) coordView {
	return coordView{read: true, found: true, status: coordapi.RunStatus{Nodes: map[string]coord.NodeStatus{
		node: {Attempt: attempt, Connected: connected, Ports: []coord.PortStatus{{Name: "output", Released: released}}},
	}}}
}

var coordEmpty = coordView{read: true}

func TestSuperviseCreatesFirstAttempt(t *testing.T) {
	run := runningRun("a", "b")
	d := supervise(run, observation{now: sNow}, testLimits)
	require.Equal(t, []podRef{{"a", 1}, {"b", 1}}, d.creates)
	for _, n := range d.status.Nodes {
		require.EqualValues(t, 1, n.Attempt, "the attempt is recorded before its pod is created")
		require.Equal(t, v1alpha1.NodeRunning, n.Phase)
	}
}

func TestSuperviseAdopts(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase = 1, v1alpha1.NodeBackoff
	n.LastFailure = &v1alpha1.NodeFailure{Attempt: 1}
	n.NextAttemptTime = &metav1.Time{Time: sNow.Add(time.Hour)}

	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow), uPod("a", 2))}, testLimits)
	got := nodeOf(d.status, "a")
	require.EqualValues(t, 2, got.Attempt)
	require.Equal(t, v1alpha1.NodeRunning, got.Phase)
	require.Nil(t, got.NextAttemptTime)
	require.Empty(t, d.creates)
}

func TestSuperviseBackoff(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase = 1, v1alpha1.NodeBackoff
	n.LastFailure = &v1alpha1.NodeFailure{Attempt: 1}
	n.NextAttemptTime = &metav1.Time{Time: sNow.Add(4 * time.Second)}
	pods := podsOf(uExited("a", 1, 3, sNow))

	d := supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Empty(t, d.creates)
	require.Equal(t, 4*time.Second, d.requeue)
	require.Equal(t, run.Status, d.status)

	d = supervise(run, observation{now: sNow.Add(4 * time.Second), pods: pods}, testLimits)
	require.Equal(t, []podRef{{"a", 2}}, d.creates)
	got := nodeOf(d.status, "a")
	require.EqualValues(t, 2, got.Attempt)
	require.Equal(t, v1alpha1.NodeRunning, got.Phase)
	require.Nil(t, got.NextAttemptTime)
}

func TestSuperviseNeedsCoordinator(t *testing.T) {
	run := runningRun("a", "b")
	run.Status.Nodes[0].Attempt, run.Status.Nodes[1].Attempt = 1, 1
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow), uPod("b", 1))}, testLimits)
	require.True(t, d.needCoord)
	require.Equal(t, run.Status, d.status)
	require.Empty(t, d.creates)
}

func TestSuperviseCountedFailure(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	finished := sNow.Add(-2 * time.Second)
	obs := observation{now: sNow, pods: podsOf(uExited("a", 1, 3, finished)), coord: coordSays("a", 1, false, 700)}

	d := supervise(run, obs, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeBackoff, got.Phase)
	require.EqualValues(t, 1, got.ConsecutiveFailures)
	require.EqualValues(t, 700, got.FailureProgress)
	require.EqualValues(t, 0, got.UncountedStreak)
	require.Equal(t, &v1alpha1.NodeFailure{Attempt: 1, ExitCode: 3, Message: "exit 3", Counted: true,
		Progress: 700, Time: metav1.NewTime(finished)}, got.LastFailure)
	require.Equal(t, sNow.Add(time.Second), got.NextAttemptTime.Time)
	require.Equal(t, time.Second, d.requeue)
	require.Equal(t, []runEvent{{corev1.EventTypeWarning, reasonNodeFailed, `node "a" attempt 1 failed: exit 3`}}, d.events)
	require.Empty(t, d.creates)

	// The same observation again: the failure is not counted twice.
	run.Status = d.status
	again := supervise(run, obs, testLimits)
	require.Equal(t, d.status, again.status)
	require.Empty(t, again.events)
}

func TestSuperviseBackoffRoundsUp(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	now := sNow.Add(300 * time.Millisecond)
	d := supervise(run, observation{now: now, pods: podsOf(uExited("a", 1, 3, sNow)), coord: coordEmpty}, testLimits)
	require.Equal(t, sNow.Add(2*time.Second), nodeOf(d.status, "a").NextAttemptTime.Time)
}

func TestSuperviseWaitsForSettle(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.ConsecutiveFailures, n.FailureProgress = 1, 1, 50
	n.Ports = []v1alpha1.PortStatus{{Name: "output", Bytes: 80}}
	pods := podsOf(uExited("a", 1, 3, sNow))

	// Still connected: wait.
	d := supervise(run, observation{now: sNow.Add(time.Second), pods: pods, coord: coordSays("a", 1, true, 90)}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodePending, got.Phase)
	require.Nil(t, got.LastFailure)
	require.Contains(t, got.Message, "settle")
	require.Equal(t, time.Second, d.requeue)
	require.Empty(t, d.events)

	// The coordinator is unavailable: wait as well.
	down := coordView{read: true, err: fmt.Errorf("down: %w", coord.ErrUnavailable)}
	d = supervise(run, observation{now: sNow.Add(29 * time.Second), pods: pods, coord: down}, testLimits)
	require.Nil(t, nodeOf(d.status, "a").LastFailure)

	// Settle time passed, still connected: the value read is used.
	d = supervise(run, observation{now: sNow.Add(31 * time.Second), pods: pods, coord: coordSays("a", 1, true, 90)}, testLimits)
	got = nodeOf(d.status, "a")
	require.EqualValues(t, 90, got.FailureProgress)
	require.EqualValues(t, 1, got.ConsecutiveFailures, "progress grew")

	// Settle time passed, coordinator down: the last value status recorded.
	d = supervise(run, observation{now: sNow.Add(31 * time.Second), pods: pods, coord: down}, testLimits)
	got = nodeOf(d.status, "a")
	require.EqualValues(t, 80, got.FailureProgress)
	require.EqualValues(t, 1, got.ConsecutiveFailures)

	// Without ports in status: the previous failure's progress.
	run.Status.Nodes[0].Ports = nil
	d = supervise(run, observation{now: sNow.Add(31 * time.Second), pods: pods, coord: down}, testLimits)
	got = nodeOf(d.status, "a")
	require.EqualValues(t, 50, got.FailureProgress)
	require.EqualValues(t, 2, got.ConsecutiveFailures)
}

func TestSuperviseSettledReads(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cv      coordView
		known   bool
		settled bool
	}{
		{"error", coordView{read: true, err: errors.New("x")}, false, false},
		{"run not held", coordEmpty, false, true},
		{"node not held", coordSays("other", 1, true, 5), false, true},
		{"other attempt", coordSays("a", 2, true, 5), true, true},
		{"disconnected", coordSays("a", 1, false, 5), true, true},
		{"connected", coordSays("a", 1, true, 5), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, known, settled := readProgress(tc.cv, "a", 1, false)
			require.Equal(t, tc.known, known)
			require.Equal(t, tc.settled, settled)
		})
	}
	// A sink reports its input position, any other node its released bytes.
	cv := coordSays("a", 1, false, 5)
	st := cv.status.Nodes["a"]
	st.InputPosition = 42
	cv.status.Nodes["a"] = st
	v, _, _ := readProgress(cv, "a", 1, true)
	require.EqualValues(t, 42, v)
	v, _, _ = readProgress(cv, "a", 1, false)
	require.EqualValues(t, 5, v)
}

func TestSuperviseGoneWithoutFinishTimeNeedsNoWait(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, coord: coordSays("a", 1, true, 0)}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeBackoff, got.Phase)
	require.Equal(t, ReasonPodGone, got.LastFailure.Reason)
	require.False(t, got.LastFailure.Counted)
	require.EqualValues(t, 1, got.UncountedStreak)
	require.EqualValues(t, 0, got.ConsecutiveFailures)
}

func TestSuperviseUncountedStreak(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.ConsecutiveFailures, n.UncountedStreak, n.FailureProgress = 4, 1, 2, 50
	n.LastFailure = &v1alpha1.NodeFailure{Attempt: 3, Progress: 100}
	n.Phase = v1alpha1.NodeRunning

	d := supervise(run, observation{now: sNow, coord: coordSays("a", 4, false, 100)}, testLimits)
	got := nodeOf(d.status, "a")
	require.EqualValues(t, 3, got.UncountedStreak, "no progress since the previous failure")
	require.EqualValues(t, 1, got.ConsecutiveFailures)
	require.EqualValues(t, 100, got.LastFailure.Progress)
	// Backoff(1 + 3) = 8 s.
	require.Equal(t, sNow.Add(8*time.Second), got.NextAttemptTime.Time)

	// Progress grew since the previous failure: the streak starts again.
	d = supervise(run, observation{now: sNow, coord: coordSays("a", 4, false, 150)}, testLimits)
	got = nodeOf(d.status, "a")
	require.EqualValues(t, 1, got.UncountedStreak)
	require.EqualValues(t, 50, got.FailureProgress, "an uncounted failure leaves the tracker alone")
	require.EqualValues(t, 150, got.LastFailure.Progress)

	// A counted failure clears the streak.
	d = supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 4, 1, sNow)), coord: coordSays("a", 4, false, 100)}, testLimits)
	got = nodeOf(d.status, "a")
	require.EqualValues(t, 0, got.UncountedStreak)
	require.EqualValues(t, 1, got.ConsecutiveFailures, "progress 100 is above the tracker's 50")
}

// TestSuperviseUncountedBackoffGrows: a pod something keeps deleting at a
// constant progress waits longer each time, also after the node made
// progress beyond its last counted failure; new progress brings the
// minimum back.
func TestSuperviseUncountedBackoffGrows(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase = 1, v1alpha1.NodeRunning
	now := sNow
	var delays []time.Duration
	gone := func(progress uint64) time.Duration {
		attempt := int(nodeOf(run.Status, "a").Attempt)
		d := supervise(run, observation{now: now, coord: coordSays("a", attempt, false, progress)}, testLimits)
		run.Status = d.status
		next := nodeOf(run.Status, "a").NextAttemptTime.Time
		delay := next.Sub(now)
		now = next
		d = supervise(run, observation{now: now}, testLimits)
		require.Len(t, d.creates, 1)
		run.Status = d.status
		return delay
	}
	for range 7 {
		delays = append(delays, gone(100))
	}
	// Progress 100 is above failureProgress (0) throughout, which used to
	// reset the streak every time. Backoff(streak): 1 s doubling to 16 s.
	require.Equal(t, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
		16 * time.Second, 16 * time.Second}, delays)
	require.Equal(t, time.Second, gone(200), "progress grew: the minimum again")
}

func TestSuperviseAttemptWithoutPodIsGone(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase = 2, v1alpha1.NodeRunning
	n.LastFailure = &v1alpha1.NodeFailure{Attempt: 1, Counted: true}
	n.ConsecutiveFailures = 1
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow)), coord: coordEmpty}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeBackoff, got.Phase)
	require.EqualValues(t, 2, got.LastFailure.Attempt)
	require.Equal(t, ReasonPodGone, got.LastFailure.Reason)
	require.False(t, got.LastFailure.Counted)
	require.EqualValues(t, 1, got.ConsecutiveFailures)
	require.Empty(t, d.creates, "attempt 2 is never created again")

	run.Status = d.status
	d = supervise(run, observation{now: sNow.Add(time.Minute), pods: podsOf(uExited("a", 1, 3, sNow))}, testLimits)
	require.Equal(t, []podRef{{"a", 3}}, d.creates)
}

func TestSuperviseStuckTerminatingWakeUp(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt, run.Status.Nodes[0].Phase = 1, v1alpha1.NodeRunning
	pod := uPod("a", 1)
	pod.DeletionTimestamp = &metav1.Time{Time: sNow}
	d := supervise(run, observation{now: sNow.Add(10 * time.Second), pods: podsOf(pod)}, testLimits)
	require.Equal(t, run.Status, d.status)
	require.Equal(t, 20*time.Second+time.Millisecond, d.requeue)

	d = supervise(run, observation{now: sNow.Add(31 * time.Second), pods: podsOf(pod), coord: coordEmpty}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, ReasonPodStuckTerminating, got.LastFailure.Reason)
	require.Equal(t, v1alpha1.NodeBackoff, got.Phase)
}

func TestSuperviseCancelNeedsNoCoordinator(t *testing.T) {
	run := runningRun("a", "b")
	run.Spec.Cancel = true
	run.Status.Nodes[0].Attempt, run.Status.Nodes[1].Attempt = 1, 1
	failed, running := uExited("a", 1, 3, sNow), uPod("b", 1)
	d := supervise(run, observation{now: sNow, pods: podsOf(failed, running)}, testLimits)
	require.False(t, d.needCoord)
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.Nil(t, nodeOf(d.status, "a").LastFailure, "the failure is not recorded")
	require.Equal(t, []*corev1.Pod{running}, d.deletes)
}

func TestSuperviseCancelPrecedence(t *testing.T) {
	run := runningRun("a")
	run.Spec.Cancel = true
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 0, sNow))}, testLimits)
	require.Equal(t, v1alpha1.RunSucceeded, d.status.Phase, "completed before the cancel was seen")

	d = supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 86, sNow))}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
}

func TestSuperviseNeedsMaxRestarts(t *testing.T) {
	run := runningRun("a")
	run.Spec.MaxRestarts = nil
	d := supervise(run, observation{now: sNow}, testLimits)
	require.True(t, d.halt)
	require.Contains(t, d.status.Message, "maxRestarts")
	require.Empty(t, d.creates)
	require.Equal(t, run.Status.Nodes, d.status.Nodes)
}

func TestCreateFailures(t *testing.T) {
	run := runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
	}
	other := uPod("b", 1)

	// Transient: an uncounted failure; the next attempt follows the backoff.
	d := afterCreates(run, []createFailure{{ref: podRef{"a", 1}, reason: "the API server answered Forbidden"}},
		observation{now: sNow, pods: podsOf(other)}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeBackoff, got.Phase)
	require.Equal(t, ReasonCreateFailed, got.LastFailure.Reason)
	require.False(t, got.LastFailure.Counted)
	require.Contains(t, got.Message, "Forbidden")
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	require.Empty(t, d.deletes)

	// Invalid: the node and the run fail, naming the fields.
	d = afterCreates(run, []createFailure{{ref: podRef{"a", 1}, invalid: []string{"spec.a", "spec.b"}}},
		observation{now: sNow, pods: podsOf(other)}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, "spec.a, spec.b")
	require.Equal(t, []*corev1.Pod{other}, d.deletes)
}

func TestSuperviseGivesUp(t *testing.T) {
	run := runningRun("a", "b")
	n := &run.Status.Nodes[0]
	n.Attempt, n.ConsecutiveFailures = 3, 2
	run.Status.Nodes[1].Attempt = 1
	other := uPod("b", 1)
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 3, 3, sNow), other), coord: coordEmpty}, testLimits)
	got := nodeOf(d.status, "a")
	require.Equal(t, v1alpha1.NodeFailed, got.Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, `node "a" gave up after 3 attempts (3 in a row without progress); last: exit 3`, d.status.Message)
	require.Equal(t, sNow, d.status.CompletionTime.Time)
	require.Equal(t, []*corev1.Pod{other}, d.deletes)
	require.Empty(t, d.creates)
	require.Zero(t, d.requeue)
	require.Equal(t, reasonRunFailed, d.events[len(d.events)-1].reason)
}

// TestSuperviseMaxRestartsCapped: an old Run whose spec.maxRestarts lies
// above the CRD's maximum (accepted before the maximum existed) behaves as
// that maximum: after 1001 counted failures in a row the node gives up.
func TestSuperviseMaxRestartsCapped(t *testing.T) {
	run := runningRun("a")
	run.Spec.MaxRestarts = ptr(int32(5000))
	n := &run.Status.Nodes[0]
	n.Attempt, n.ConsecutiveFailures = 1001, v1alpha1.MaxRestartsLimit
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1001, 3, sNow)), coord: coordEmpty}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
}

func TestSuperviseProgressResetsCount(t *testing.T) {
	run := runningRun("a")
	var fails []bool
	for i, progress := range []uint64{0, 0, 100, 100, 100} {
		attempt := i + 1
		run.Status.Nodes[0].Attempt = int32(attempt)
		d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", attempt, 3, sNow)),
			coord: coordSays("a", attempt, false, progress)}, testLimits)
		run.Status = d.status
		fails = append(fails, d.status.Phase == v1alpha1.RunFailed)
	}
	require.Equal(t, []bool{false, false, false, false, true}, fails)
}

func TestSupervisePermanent(t *testing.T) {
	for code, word := range map[int32]string{86: "non-deterministic", 89: "fatal"} {
		run := runningRun("a")
		run.Status.Nodes[0].Attempt = 1
		d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, code, sNow))}, testLimits)
		require.False(t, d.needCoord, "a permanent failure needs no progress")
		require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
		require.Contains(t, d.status.Message, `node "a" failed at attempt 1`)
		require.Contains(t, d.status.Message, word)
	}
}

func TestSuperviseSucceeded(t *testing.T) {
	run := runningRun("a", "b")
	run.Status.Nodes[0].Attempt, run.Status.Nodes[1].Attempt = 1, 1
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 0, sNow), uPod("b", 1))}, testLimits)
	require.Equal(t, v1alpha1.NodeSucceeded, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)

	run.Status = d.status
	d = supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 0, sNow), uExited("b", 1, 0, sNow))}, testLimits)
	require.Equal(t, v1alpha1.RunSucceeded, d.status.Phase)
	require.Equal(t, []runEvent{{corev1.EventTypeNormal, reasonRunSucceeded, msgAllNodesSucceeded}}, d.events)
	require.Empty(t, d.deletes)
}

func TestSuperviseCancel(t *testing.T) {
	run := runningRun("a", "b")
	run.Spec.Cancel = true
	run.Status.Nodes[0].Attempt = 1
	running := uPod("a", 1)
	d := supervise(run, observation{now: sNow, pods: podsOf(running)}, testLimits)
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.Empty(t, d.creates, "b gets no pod")
	require.Equal(t, []*corev1.Pod{running}, d.deletes)
}

// pulling is a pod scheduled long ago whose container waits for reason.
func pulling(p *corev1.Pod, reason string) *corev1.Pod {
	p.Status.Phase = corev1.PodPending
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(sNow.Add(-time.Hour))}}
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: names.NodeContainer, Image: "busybox:9",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}}
	return p
}

func TestSupervisePullDeadline(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	pass := func(at time.Time, pod *corev1.Pod) decision {
		d := supervise(run, observation{now: at, pods: podsOf(pod)}, testLimits)
		run.Status = d.status
		return d
	}

	d := pass(sNow, pulling(uPod("a", 1), "ErrImagePull"))
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase, "an hour after the scheduling, but the first failure")
	require.Equal(t, sNow, nodeOf(d.status, "a").PullFailingSince.Time)
	require.Equal(t, 5*time.Minute+time.Millisecond, d.requeue)

	// The kubelet waits between tries: the same failure.
	d = pass(sNow.Add(4*time.Minute), pulling(uPod("a", 1), "ImagePullBackOff"))
	require.Equal(t, sNow, nodeOf(d.status, "a").PullFailingSince.Time)
	require.Equal(t, time.Minute+time.Millisecond, d.requeue)

	// No failure is shown (a kubelet that restarted says ContainerCreating
	// until its first try ends; an ordinary retry keeps the old reason): a
	// later failure is a first one again.
	d = pass(sNow.Add(4*time.Minute+30*time.Second), pulling(uPod("a", 1), "ContainerCreating"))
	require.Nil(t, nodeOf(d.status, "a").PullFailingSince)
	again := sNow.Add(20*time.Minute + 200*time.Millisecond)
	d = pass(again, pulling(uPod("a", 1), "ErrImagePull"))
	since := nodeOf(d.status, "a").PullFailingSince.Time
	require.Equal(t, sNow.Add(20*time.Minute+time.Second), since, "whole seconds, as the API server keeps it")

	d = pass(since.Add(5*time.Minute), pulling(uPod("a", 1), "ErrImagePull"))
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	d = pass(since.Add(5*time.Minute+time.Millisecond), pulling(uPod("a", 1), "ErrImagePull"))
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, "busybox:9")
}

// A pull that recovers ends the failure: the container runs, and the old
// deadline passes without effect.
func TestSupervisePullRecovers(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: podsOf(pulling(uPod("a", 1), "ImagePullBackOff"))}, testLimits)
	require.NotNil(t, nodeOf(d.status, "a").PullFailingSince)
	run.Status = d.status

	pod := pulling(uPod("a", 1), "")
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	for _, after := range []time.Duration{4 * time.Minute, 5*time.Minute + time.Millisecond, time.Hour} {
		d = supervise(run, observation{now: sNow.Add(after), pods: podsOf(pod)}, testLimits)
		run.Status = d.status
		require.Nil(t, nodeOf(d.status, "a").PullFailingSince, after)
		require.Equal(t, v1alpha1.RunRunning, d.status.Phase, after)
		require.Equal(t, v1alpha1.NodeRunning, nodeOf(d.status, "a").Phase, after)
	}
}

// A kubelet alternates the reason of the last try with ImagePullBackOff:
// each counts as the same failure, whatever the runtime calls it.
func TestSupervisePullReasonsAlternate(t *testing.T) {
	for _, reason := range []string{"ErrImagePull", "RegistryUnavailable", "SignatureValidationFailed"} {
		t.Run(reason, func(t *testing.T) {
			run := runningRun("a")
			run.Status.Nodes[0].Attempt = 1
			pass := func(after time.Duration, reason string) decision {
				d := supervise(run, observation{now: sNow.Add(after), pods: podsOf(pulling(uPod("a", 1), reason))}, testLimits)
				run.Status = d.status
				return d
			}
			for m := range 6 {
				r := reason
				if m%2 == 1 {
					r = "ImagePullBackOff"
				}
				d := pass(time.Duration(m)*time.Minute, r)
				require.Equal(t, v1alpha1.RunRunning, d.status.Phase, "minute %d", m)
				require.NotNil(t, nodeOf(d.status, "a").PullFailingSince, "minute %d", m)
				require.Equal(t, sNow, nodeOf(d.status, "a").PullFailingSince.Time, "minute %d", m)
			}
			d := pass(5*time.Minute+time.Millisecond, reason)
			require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
			require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
			require.Contains(t, d.status.Message, reason)
		})
	}
}

// A new attempt's pull starts clean.
func TestPullFailingSinceIsPerAttempt(t *testing.T) {
	since := &metav1.Time{Time: sNow}
	ns := &v1alpha1.NodeStatus{Attempt: 1, PullFailingSince: since}
	markAttempt(ns, 2)
	require.Nil(t, ns.PullFailingSince)

	ns = &v1alpha1.NodeStatus{Slots: []v1alpha1.SlotStatus{{Attempt: 1, PullFailingSince: since}}}
	markSlotAttempt(ns, 0, 2)
	require.Nil(t, ns.Slots[0].PullFailingSince)
}

func TestSupervisePrunes(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 6
	var ps []*corev1.Pod
	for a := 1; a <= 5; a++ {
		ps = append(ps, uExited("a", a, 3, sNow))
	}
	ps = append(ps, uPod("a", 6))
	d := supervise(run, observation{now: sNow, pods: podsOf(ps...)}, testLimits)
	require.Equal(t, []*corev1.Pod{ps[1], ps[0]}, d.deletes)
}

func TestWrapUp(t *testing.T) {
	running, old := uPod("a", 5), uExited("a", 1, 3, sNow)
	going := uPod("b", 1)
	going.DeletionTimestamp = &metav1.Time{Time: sNow}
	pods := podsOf(old, uExited("a", 2, 3, sNow), uExited("a", 3, 3, sNow), uExited("a", 4, 3, sNow), running, going)
	require.Equal(t, []*corev1.Pod{running, old}, wrapUp(pods, testLimits))
}

func TestCeilSecond(t *testing.T) {
	require.Equal(t, sNow, ceilSecond(sNow))
	require.Equal(t, sNow.Add(time.Second), ceilSecond(sNow.Add(time.Nanosecond)))
}

// TestSuperviseDeletesSupersededPods: an unfinished pod of an attempt below
// the recorded one (a create that timed out on the client but was
// persisted, or a slow create by a former leader) is deleted; finished
// ones are left to pruning, terminating ones alone.
func TestSuperviseDeletesSupersededPods(t *testing.T) {
	run := runningRun("a", "b")
	run.Status.Nodes[0].Attempt, run.Status.Nodes[0].Phase = 3, v1alpha1.NodeRunning
	run.Status.Nodes[1].Attempt, run.Status.Nodes[1].Phase = 1, v1alpha1.NodeRunning
	lost := uPod("a", 1)
	older := uPod("a", 2)
	older.DeletionTimestamp = &metav1.Time{Time: sNow}
	pods := podsOf(lost, older, uExited("a", 2, 3, sNow), uPod("a", 3), uPod("b", 1))
	d := supervise(run, observation{now: sNow, pods: pods}, testLimits)
	require.Equal(t, v1alpha1.RunRunning, d.status.Phase)
	require.Equal(t, []*corev1.Pod{lost}, d.deletes)
	require.Equal(t, run.Status, d.status)
}

// TestSuperviseUnknownProgressKeepsBaseline: a failure whose progress is not
// known records at least the previous failure's progress, so the next
// known read does not take the gap for progress and reset the streak.
func TestSuperviseUnknownProgressKeepsBaseline(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase, n.UncountedStreak = 4, v1alpha1.NodeRunning, 1
	n.LastFailure = &v1alpha1.NodeFailure{Attempt: 3, Progress: 100}
	down := coordView{read: true, err: fmt.Errorf("down: %w", coord.ErrUnavailable)}

	// Attempt 4 gone, no finish time to wait from, coordinator down.
	d := supervise(run, observation{now: sNow, coord: down}, testLimits)
	got := nodeOf(d.status, "a")
	require.EqualValues(t, 4, got.LastFailure.Attempt)
	require.EqualValues(t, 100, got.LastFailure.Progress, "an unknown read never lowers the baseline")
	require.EqualValues(t, 2, got.UncountedStreak)

	// Attempt 5 gone at the same progress: no progress, the streak grows.
	run.Status = d.status
	markAttempt(nodeOf(run.Status, "a"), 5)
	d = supervise(run, observation{now: sNow.Add(time.Minute), coord: coordSays("a", 5, false, 100)}, testLimits)
	require.EqualValues(t, 3, nodeOf(d.status, "a").UncountedStreak)
}

// TestUnbuildablePodIsPermanent: a pod that cannot be built from the frozen
// status fails the node and the run with what is wrong.
func TestUnbuildablePodIsPermanent(t *testing.T) {
	f := describeCreateError(podRef{"a", 1}, &buildPodError{errors.New(`node "a" is not in the frozen status`)})
	require.Equal(t, createFailure{ref: podRef{"a", 1}, unbuildable: `node "a" is not in the frozen status`}, f)

	run := runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
	}
	other := uPod("b", 1)
	d := afterCreates(run, []createFailure{f}, observation{now: sNow, pods: podsOf(other)}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, `the pod cannot be built: node "a" is not in the frozen status`)
	require.Equal(t, []*corev1.Pod{other}, d.deletes)
}

// TestSuperviseNoReadPastSettle: a failure whose settle time has passed is
// recorded with the last known progress without asking the coordinator.
func TestSuperviseNoReadPastSettle(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Attempt, n.Phase = 1, v1alpha1.NodeRunning
	n.Ports = []v1alpha1.PortStatus{{Name: "output", Bytes: 80}}
	pods := podsOf(uExited("a", 1, 3, sNow))

	d := supervise(run, observation{now: sNow.Add(29 * time.Second), pods: pods}, testLimits)
	require.True(t, d.needCoord, "within the settle time the coordinator is asked")

	d = supervise(run, observation{now: sNow.Add(30 * time.Second), pods: pods}, testLimits)
	require.False(t, d.needCoord)
	got := nodeOf(d.status, "a")
	require.EqualValues(t, 1, got.LastFailure.Attempt)
	require.EqualValues(t, 80, got.LastFailure.Progress)
}

// TestSupervisePermanentNeedsNoRead: a node failing for good ends the run
// without the progress another node's restart would need.
func TestSupervisePermanentNeedsNoRead(t *testing.T) {
	for _, order := range [][2]string{{"a", "b"}, {"b", "a"}} {
		run := runningRun(order[0], order[1])
		run.Status.Nodes[0].Attempt, run.Status.Nodes[1].Attempt = 1, 1
		d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 86, sNow), uExited("b", 1, 3, sNow))}, testLimits)
		require.False(t, d.needCoord, "order %v", order)
		require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
		require.Nil(t, nodeOf(d.status, "b").LastFailure, "the restart is not recorded")
	}
}

const mib = 1 << 20

// chainRun is a Running run of src -> sink: every node has an output port,
// but nothing reads the sink's.
func chainRun() *v1alpha1.Run {
	run := runningRun("src", "sink")
	run.Status.Resolved[1].Input = &v1alpha1.ResolvedInput{Node: "src", Port: "output"}
	return run
}

// coordSaysInput is a coordinator holding node, disconnected at attempt,
// with released output bytes and input position pos.
func coordSaysInput(node string, attempt int, released, pos uint64) coordView {
	cv := coordSays(node, attempt, false, released)
	ns := cv.status.Nodes[node]
	ns.InputPosition = pos
	cv.status.Nodes[node] = ns
	return cv
}

// failSeries fails node at successive attempts with the coordinator
// reporting released output and the input positions given, and returns
// after each failure whether the run failed.
func failSeries(run *v1alpha1.Run, node string, released uint64, positions []float64) []bool {
	var fails []bool
	for i, pos := range positions {
		attempt := i + 1
		markAttempt(nodeOf(run.Status, node), attempt)
		d := supervise(run, observation{now: sNow, pods: podsOf(uExited(node, attempt, 3, sNow)),
			coord: coordSaysInput(node, attempt, released, uint64(pos*mib))}, testLimits)
		run.Status = d.status
		fails = append(fails, d.status.Phase == v1alpha1.RunFailed)
	}
	return fails
}

// TestSuperviseSinkProgressIsInput: a node no other node reads from writes
// nothing anyone sees, so its progress is its input position: a sink that
// consumes more between crashes never gives up.
func TestSuperviseSinkProgressIsInput(t *testing.T) {
	run := chainRun()
	fails := failSeries(run, "sink", 0, []float64{0, 10, 20, 30, 40})
	require.Equal(t, []bool{false, false, false, false, false}, fails)
	require.EqualValues(t, 1, nodeOf(run.Status, "sink").ConsecutiveFailures)
}

// TestSuperviseSinkJitterGivesUp: a sink crashing on the same record
// confirms slightly different input each time; against the high-water mark
// that is no progress, and it gives up.
func TestSuperviseSinkJitterGivesUp(t *testing.T) {
	run := chainRun()
	fails := failSeries(run, "sink", 0, []float64{10.3, 10.7, 10.2, 10.5, 10.6})
	require.Contains(t, fails, true)
	require.Equal(t, []bool{false, false, false, true}, fails[:4])
}

// TestSuperviseNonSinkProgressIsReleased: a node another node reads from is
// judged by its released output, whatever its input position does.
func TestSuperviseNonSinkProgressIsReleased(t *testing.T) {
	run := chainRun()
	run.Status.Resolved[0].Input = &v1alpha1.ResolvedInput{Node: "sink", Port: "x"} // src has an input too
	fails := failSeries(run, "src", 5, []float64{0, 10, 20, 30, 40})
	require.Equal(t, []bool{false, false, true}, fails[:3])
}

// TestSuperviseUnknownBetweenEqualReads: a counted failure whose progress is
// unknown (and whose last known value in status is stale and lower) does not
// lower the baseline, so the next accurate read at the same value is still
// no progress and the count goes on.
func TestSuperviseUnknownBetweenEqualReads(t *testing.T) {
	run := runningRun("a")
	n := &run.Status.Nodes[0]
	n.Ports = []v1alpha1.PortStatus{{Name: "output", Bytes: 40}}
	run.Spec.MaxRestarts = ptr(int32(5))

	markAttempt(nodeOf(run.Status, "a"), 1)
	d := supervise(run, observation{now: sNow, pods: podsOf(uExited("a", 1, 3, sNow)), coord: coordSays("a", 1, false, 100)}, testLimits)
	run.Status = d.status
	require.EqualValues(t, 1, nodeOf(run.Status, "a").ConsecutiveFailures)

	// Attempt 2 fails; past its settle time the coordinator is not asked.
	markAttempt(nodeOf(run.Status, "a"), 2)
	later := sNow.Add(time.Minute)
	d = supervise(run, observation{now: later.Add(30 * time.Second), pods: podsOf(uExited("a", 2, 3, later))}, testLimits)
	require.False(t, d.needCoord)
	run.Status = d.status
	require.EqualValues(t, 2, nodeOf(run.Status, "a").ConsecutiveFailures)
	require.EqualValues(t, 100, nodeOf(run.Status, "a").FailureProgress)
	require.EqualValues(t, 100, nodeOf(run.Status, "a").LastFailure.Progress)

	markAttempt(nodeOf(run.Status, "a"), 3)
	d = supervise(run, observation{now: later.Add(time.Minute), pods: podsOf(uExited("a", 3, 3, later.Add(time.Minute))),
		coord: coordSays("a", 3, false, 100)}, testLimits)
	require.EqualValues(t, 3, nodeOf(d.status, "a").ConsecutiveFailures)
}

// TestCreateRefusedByPodSecurity: a create refused by Pod Security
// admission can never succeed: the node and the run fail quoting the
// violations. Any other Forbidden (an exceeded quota) stays transient.
func TestCreateRefusedByPodSecurity(t *testing.T) {
	gr := schema.GroupResource{Resource: "pods"}
	psa := apierrors.NewForbidden(gr, "r-a-1", errors.New(`violates PodSecurity "restricted:latest": allowPrivilegeEscalation != false (container "node" must set securityContext.allowPrivilegeEscalation=false)`))
	f := describeCreateError(podRef{"a", 1}, psa)
	require.Equal(t, podRef{"a", 1}, f.ref)
	require.Equal(t, `violates PodSecurity "restricted:latest": allowPrivilegeEscalation != false (container "node" must set securityContext.allowPrivilegeEscalation=false)`, f.policy)
	require.Empty(t, f.reason)

	quota := apierrors.NewForbidden(gr, "r-a-1", errors.New("exceeded quota: q, requested: pods=1, used: pods=10, limited: pods=10"))
	require.Equal(t, createFailure{ref: podRef{"a", 1}, reason: "the API server answered Forbidden"}, describeCreateError(podRef{"a", 1}, quota))

	run := runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
	}
	d := afterCreates(run, []createFailure{f}, observation{now: sNow, pods: podsOf(uPod("b", 1))}, testLimits)
	require.Equal(t, v1alpha1.NodeFailed, nodeOf(d.status, "a").Phase)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, `the pod was refused by Pod Security admission: violates PodSecurity "restricted:latest": allowPrivilegeEscalation != false`)
}
