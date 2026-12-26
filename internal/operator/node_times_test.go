package operator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
)

// timeAt is a node time as the tests compare it.
func timeAt(t time.Time) *metav1.Time {
	m := metav1.NewTime(t)
	return &m
}

func TestNodeStartTimeSetOnFirstAttemptAndKeptOnRestart(t *testing.T) {
	run := runningRun("a")
	d := supervise(run, observation{now: sNow}, testLimits)
	require.Equal(t, []podRef{{"a", 1}}, d.creates)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "a").StartTime, "set when the first attempt starts")
	require.Nil(t, nodeOf(d.status, "a").CompletionTime)

	// Attempt 1 fails and the node restarts later: its start stays.
	run.Status = d.status
	later := sNow.Add(10 * time.Second)
	d = supervise(run, observation{now: later, pods: podsOf(uExited("a", 1, 3, later)), coord: coordEmpty}, testLimits)
	require.Equal(t, v1alpha1.NodeBackoff, nodeOf(d.status, "a").Phase)
	run.Status = d.status
	retry := nodeOf(run.Status, "a").NextAttemptTime.Time
	d = supervise(run, observation{now: retry, pods: podsOf(uExited("a", 1, 3, later))}, testLimits)
	require.Equal(t, []podRef{{"a", 2}}, d.creates)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "a").StartTime, "a restart keeps the first start")
	require.Nil(t, nodeOf(d.status, "a").CompletionTime)
}

func TestNodeStartTimeOfParallelNode(t *testing.T) {
	run := parallelRun("a", "b")
	d := supervise(run, observation{now: sNow}, testLimits)
	require.Equal(t, []slotRef{{"a", 0, 1}}, d.replicaCreates)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "a").StartTime)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "b").StartTime)
}

func TestNodeCompletionTimeOnSuccess(t *testing.T) {
	run := runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
		run.Status.Nodes[i].StartTime = timeAt(sNow)
	}
	at := sNow.Add(time.Minute)
	d := supervise(run, observation{now: at, pods: podsOf(uExited("a", 1, 0, at), uPod("b", 1))}, testLimits)
	require.Equal(t, timeAt(at), nodeOf(d.status, "a").CompletionTime)
	require.Nil(t, nodeOf(d.status, "b").CompletionTime, "b still runs")

	run.Status = d.status
	end := at.Add(time.Minute)
	d = supervise(run, observation{now: end, pods: podsOf(uExited("a", 1, 0, at), uExited("b", 1, 0, end))}, testLimits)
	require.Equal(t, v1alpha1.RunSucceeded, d.status.Phase)
	require.Equal(t, timeAt(at), nodeOf(d.status, "a").CompletionTime, "an end is not moved")
	require.Equal(t, timeAt(end), nodeOf(d.status, "b").CompletionTime)
}

func TestNodeCompletionTimeWhenTheRunFails(t *testing.T) {
	run := runningRun("a", "b", "c")
	for i := range run.Status.Nodes[:2] {
		markAttempt(&run.Status.Nodes[i], 1)
		run.Status.Nodes[i].StartTime = timeAt(sNow)
	}
	at := sNow.Add(time.Minute)
	// a fails for good; b is still running; c never started.
	d := supervise(run, observation{now: at, pods: podsOf(uExited("a", 1, 89, at), uPod("b", 1))}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, timeAt(at), nodeOf(d.status, "a").CompletionTime)
	require.Equal(t, d.status.CompletionTime, nodeOf(d.status, "b").CompletionTime, "a node left running ends with the run")
	require.Nil(t, nodeOf(d.status, "c").StartTime)
	require.Nil(t, nodeOf(d.status, "c").CompletionTime, "a node that never started has no end")
}

func TestNodeCompletionTimeWhenTheRunIsCancelled(t *testing.T) {
	run := runningRun("a", "b")
	run.Spec.Cancel = true
	markAttempt(&run.Status.Nodes[0], 1)
	run.Status.Nodes[0].StartTime = timeAt(sNow)
	at := sNow.Add(time.Minute)
	d := supervise(run, observation{now: at, pods: podsOf(uPod("a", 1))}, testLimits)
	require.Equal(t, v1alpha1.RunCancelled, d.status.Phase)
	require.Equal(t, timeAt(at), nodeOf(d.status, "a").CompletionTime)
	require.Nil(t, nodeOf(d.status, "b").StartTime, "b gets no pod and no start")
	require.Nil(t, nodeOf(d.status, "b").CompletionTime)
}

func TestNodeCompletionTimeAfterFailedCreates(t *testing.T) {
	run := runningRun("a", "b")
	for i := range run.Status.Nodes {
		markAttempt(&run.Status.Nodes[i], 1)
		run.Status.Nodes[i].StartTime = timeAt(sNow)
	}
	d := afterCreates(run, []createFailure{{ref: podRef{"a", 1}, invalid: []string{"spec.a"}}},
		observation{now: sNow, pods: podsOf(uPod("b", 1))}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "a").CompletionTime)
	require.Equal(t, timeAt(sNow), nodeOf(d.status, "b").CompletionTime)
}

func TestNodeCompletionTimeWithoutConfigMap(t *testing.T) {
	run := runningRun("a", "b")
	markAttempt(&run.Status.Nodes[0], 1)
	run.Status.Nodes[0].StartTime = timeAt(sNow)
	// b's first attempt was about to start in this pass.
	d := supervise(run, observation{now: sNow, pods: podsOf(uPod("a", 1))}, testLimits)
	require.Equal(t, []podRef{{"b", 1}}, d.creates)
	at := sNow.Add(time.Second)
	d = withoutConfigMap(run, d, observation{now: at}, "cfg", testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Equal(t, timeAt(at), nodeOf(d.status, "a").CompletionTime)
	require.Nil(t, nodeOf(d.status, "b").StartTime, "b's attempt was never made")
	require.Nil(t, nodeOf(d.status, "b").CompletionTime)
}

func TestNodeEndsOfARunDeletedLive(t *testing.T) {
	// The final record of a run deleted before it ended: a node that
	// started ends at the deletion; one with no start gets none.
	run := runningRun("a", "b")
	markAttempt(&run.Status.Nodes[0], 1)
	run.Status.Nodes[0].StartTime = timeAt(sNow)
	markAttempt(&run.Status.Nodes[1], 1)
	run.Status.Phase = v1alpha1.RunCancelled
	end := sNow.Add(time.Hour)
	run.Status.CompletionTime = timeAt(end)
	stampNodeEnds(&run.Status, end)
	require.Equal(t, timeAt(end), nodeOf(run.Status, "a").CompletionTime)
	require.Nil(t, nodeOf(run.Status, "b").StartTime)
	require.Nil(t, nodeOf(run.Status, "b").CompletionTime)
}

func TestNodeRunningBeforeTheFieldGetsNoStart(t *testing.T) {
	// A node already running when the operator first records node times
	// gets no StartTime rather than a wrong one, and the pass changes
	// nothing.
	run := runningRun("a")
	markAttempt(&run.Status.Nodes[0], 2)
	d := supervise(run, observation{now: sNow, pods: podsOf(uPod("a", 2))}, testLimits)
	require.Nil(t, nodeOf(d.status, "a").StartTime)
	require.Equal(t, run.Status, d.status)
}
