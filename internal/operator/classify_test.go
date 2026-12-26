package operator

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

var (
	t0           = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	pullDeadline = t0.Add(5 * time.Minute)
)

func mt(d time.Duration) metav1.Time { return metav1.NewTime(t0.Add(d)) }

func shimDone() corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: names.ShimInitContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed", FinishedAt: mt(time.Second)}}}
}

func nodeExited(code int32, reason string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: names.NodeContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: code, Reason: reason,
			StartedAt: mt(2 * time.Second), FinishedAt: mt(time.Minute)}}}
}

func nodeWaiting(reason string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: names.NodeContainer, Image: "example.com/fetch:1",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}
}

func podWith(phase corev1.PodPhase, init []corev1.ContainerStatus, node ...corev1.ContainerStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "daily-fetch-1", CreationTimestamp: metav1.NewTime(t0)},
		Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(t0)}},
			InitContainerStatuses: init,
			ContainerStatuses:     node,
		},
	}
}

func failedWith(code int32, reason string) *corev1.Pod {
	return podWith(corev1.PodFailed, []corev1.ContainerStatus{shimDone()}, nodeExited(code, reason))
}

func TestClassifyPodGone(t *testing.T) {
	v := Classify(nil, 1, 1, t0, pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, "PodGone", v.Reason)
	require.NotEmpty(t, v.Message)
}

func TestClassifyPending(t *testing.T) {
	pod := podWith(corev1.PodPending, nil)
	v := Classify(pod, 1, 1, t0.Add(time.Second), pullDeadline)
	require.Equal(t, Verdict{Outcome: Running}, v)
}

func TestClassifyPendingWaitingInit(t *testing.T) {
	pod := podWith(corev1.PodPending,
		[]corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}}},
		nodeWaiting("ContainerCreating"))
	v := Classify(pod, 1, 1, t0.Add(time.Minute), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Equal(t, "PodInitializing", v.Waiting)
}

func TestClassifyRunning(t *testing.T) {
	pod := podWith(corev1.PodRunning, []corev1.ContainerStatus{shimDone()},
		corev1.ContainerStatus{Name: names.NodeContainer, State: corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: mt(2 * time.Second)}}})
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Empty(t, v.Waiting)
	require.Equal(t, t0.Add(time.Second), v.FinishedAt, "latest init container termination")
}

func TestClassifyUnknownIsRunning(t *testing.T) {
	pod := podWith(corev1.PodUnknown, nil)
	require.Equal(t, Running, Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline).Outcome)
}

func TestClassifyImagePull(t *testing.T) {
	for _, reason := range []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull", "CreateContainerConfigError", "CreateContainerError",
		"RegistryUnavailable", "SignatureValidationFailed"} {
		t.Run(reason, func(t *testing.T) {
			pod := podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting(reason))

			v := Classify(pod, 1, 1, t0.Add(4*time.Minute), pullDeadline)
			require.Equal(t, Running, v.Outcome)
			require.Equal(t, reason, v.Waiting)

			v = Classify(pod, 1, 1, t0.Add(6*time.Minute), pullDeadline)
			require.Equal(t, Permanent, v.Outcome)
			require.Equal(t, reason, v.Reason)
			require.Equal(t, reason, v.Waiting)
			require.Contains(t, v.Message, "example.com/fetch:1")
			require.Contains(t, v.Message, reason)
		})
	}
}

func TestClassifyInitImagePull(t *testing.T) {
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{{Name: names.ShimInitContainer, Image: "example.com/shim:1",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}},
		nodeWaiting("PodInitializing"))
	v := Classify(pod, 1, 1, t0.Add(6*time.Minute), pullDeadline)
	require.Equal(t, Permanent, v.Outcome)
	require.Contains(t, v.Message, "example.com/shim:1")
}

func TestClassifyOtherWaitingNeverPermanent(t *testing.T) {
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ContainerCreating"))
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Equal(t, "ContainerCreating", v.Waiting)
}

func TestClassifyDeletingNotTerminalIsRunning(t *testing.T) {
	// Deletion suppresses the pull deadline while the pod goes away.
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ImagePullBackOff"))
	pod.DeletionTimestamp = ptrTime(mt(5*time.Minute + 50*time.Second))
	v := Classify(pod, 1, 1, t0.Add(6*time.Minute), pullDeadline)
	require.Equal(t, Running, v.Outcome)

	pod = podWith(corev1.PodRunning, []corev1.ContainerStatus{shimDone()})
	pod.DeletionTimestamp = ptrTime(mt(time.Minute))
	require.Equal(t, Running, Classify(pod, 1, 1, t0.Add(time.Minute+10*time.Second), pullDeadline).Outcome)
}

func TestClassifyStuckTerminating(t *testing.T) {
	pod := podWith(corev1.PodRunning, []corev1.ContainerStatus{shimDone()},
		corev1.ContainerStatus{Name: names.NodeContainer, State: corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: mt(2 * time.Second)}}})
	pod.DeletionTimestamp = ptrTime(mt(time.Minute))

	v := Classify(pod, 1, 1, t0.Add(time.Minute+30*time.Second), pullDeadline)
	require.Equal(t, Running, v.Outcome, "30 s past the deletion timestamp: still waiting")

	v = Classify(pod, 1, 1, t0.Add(time.Minute+31*time.Second), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, ReasonPodStuckTerminating, v.Reason)
	require.NotEmpty(t, v.Message)
}

func TestClassifySucceeded(t *testing.T) {
	pod := podWith(corev1.PodSucceeded, []corev1.ContainerStatus{shimDone()}, nodeExited(0, "Completed"))
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Done, v.Outcome)
	require.Equal(t, t0.Add(time.Minute), v.FinishedAt)
}

func TestClassifyExitCodes(t *testing.T) {
	cases := []struct {
		name            string
		code            int32
		reason          string
		attempt, newest int
		want            Outcome
		counted         bool
		message         string
	}{
		{"error", 3, "Error", 1, 1, Restart, true, "exit 3"},
		{"oom", 137, "OOMKilled", 1, 1, Restart, true, "OOMKilled"},
		{"non-deterministic", 86, "Error", 1, 1, Permanent, false, "exit 86"},
		{"fatal", 89, "Error", 1, 1, Permanent, false, "exit 89"},
		{"superseded old", 90, "Error", 1, 2, Ignore, false, "exit 90"},
		{"superseded newest", 90, "Error", 2, 2, Permanent, false, "exit 90"},
		// Only a replica's shim exits 93 (a worker that failed before it was
		// ready); an ordinary node's pod that does is a counted failure.
		{"start failed outside a replica", 93, "Error", 1, 1, Restart, true, "exit 93"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := Classify(failedWith(c.code, c.reason), c.attempt, c.newest, t0.Add(time.Hour), pullDeadline)
			require.Equal(t, c.want, v.Outcome)
			require.Equal(t, c.counted, v.Counted)
			require.Equal(t, c.code, v.ExitCode)
			require.Equal(t, c.reason, v.Reason)
			require.Equal(t, c.message, v.Message)
			require.Equal(t, t0.Add(time.Minute), v.FinishedAt)
		})
	}
}

func TestClassifyFailedAfterDeletionNotCounted(t *testing.T) {
	for _, code := range []int32{3, 89} {
		pod := failedWith(code, "Error") // finished at t0+1m
		// Deletion requested at t0+90s-30s = t0+1m: not before the finish.
		pod.DeletionTimestamp = ptrTime(mt(90 * time.Second))
		pod.DeletionGracePeriodSeconds = ptrInt64(30)
		v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
		require.Equal(t, Restart, v.Outcome, "exit %d", code)
		require.False(t, v.Counted)
		require.Equal(t, ReasonPodDeleted, v.Reason)
		require.Equal(t, "pod deleted", v.Message)
		require.Equal(t, code, v.ExitCode)
		require.Equal(t, t0.Add(time.Minute), v.FinishedAt)
	}
	// No grace period: requested at the deletion timestamp.
	pod := failedWith(3, "Error")
	pod.DeletionTimestamp = ptrTime(mt(30 * time.Second))
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.False(t, v.Counted)
}

func TestClassifyFailedBeforeDeletionByExitCode(t *testing.T) {
	pod := failedWith(3, "Error") // finished at t0+1m
	// Deletion requested at t0+2m-30s = t0+90s, after the finish.
	pod.DeletionTimestamp = ptrTime(mt(2 * time.Minute))
	pod.DeletionGracePeriodSeconds = ptrInt64(30)
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.True(t, v.Counted)
	require.Equal(t, "exit 3", v.Message)

	pod = failedWith(89, "Error")
	pod.DeletionTimestamp = ptrTime(mt(2 * time.Minute))
	pod.DeletionGracePeriodSeconds = ptrInt64(30)
	require.Equal(t, Permanent, Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline).Outcome)
}

func TestClassifySucceededWhileDeleted(t *testing.T) {
	pod := podWith(corev1.PodSucceeded, []corev1.ContainerStatus{shimDone()}, nodeExited(0, "Completed"))
	pod.DeletionTimestamp = ptrTime(mt(2 * time.Minute))
	pod.DeletionGracePeriodSeconds = ptrInt64(30)
	require.Equal(t, Done, Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline).Outcome, "finished before deletion")

	pod.DeletionTimestamp = ptrTime(mt(80 * time.Second)) // requested at t0+50s
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
}

func TestClassifyTerminatedExit(t *testing.T) {
	v := Classify(failedWith(shim.ExitTerminated, "Error"), 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, int32(shim.ExitTerminated), v.ExitCode)

	// Whatever else the pod shows: finished before deletion, own-limit eviction.
	pod := failedWith(shim.ExitTerminated, "Error")
	pod.DeletionTimestamp = ptrTime(mt(time.Hour))
	pod.Status.Reason = "Evicted"
	pod.Status.Message = "Container node exceeded its local ephemeral storage limit \"1Gi\". "
	v = Classify(pod, 1, 1, t0.Add(2*time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
}

func TestClassifyZeroFinishedAtNotBeforeDeletion(t *testing.T) {
	pod := failedWith(137, "ContainerStatusUnknown")
	pod.Status.ContainerStatuses[0].State.Terminated.FinishedAt = metav1.Time{}
	pod.DeletionTimestamp = ptrTime(mt(time.Hour))
	pod.DeletionGracePeriodSeconds = ptrInt64(30)
	v := Classify(pod, 1, 1, t0.Add(2*time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, ReasonPodDeleted, v.Reason)

	pod = podWith(corev1.PodSucceeded, []corev1.ContainerStatus{shimDone()}, nodeExited(0, "Completed"))
	pod.Status.ContainerStatuses[0].State.Terminated.FinishedAt = metav1.Time{}
	pod.DeletionTimestamp = ptrTime(mt(time.Hour))
	require.Equal(t, Restart, Classify(pod, 1, 1, t0.Add(2*time.Hour), pullDeadline).Outcome)
}

func TestClassifyContainerStatusUnknown(t *testing.T) {
	v := Classify(failedWith(137, "ContainerStatusUnknown"), 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, "ContainerStatusUnknown", v.Reason)
}

// lostWithRestartedNode is the pod a kubelet reports after its machine died
// and came back within seconds, before the control plane marked the node
// NotReady (measured on kind, Kubernetes v1.35, containerd 2.2): Failed, no
// status reason, no deletion, no DisruptionTarget, the node container
// terminated with reason Unknown and exit 255.
func lostWithRestartedNode() *corev1.Pod {
	pod := failedWith(255, "Unknown")
	pod.Status.Conditions = append(pod.Status.Conditions,
		corev1.PodCondition{Type: corev1.PodReadyToStartContainers, Status: corev1.ConditionFalse},
		corev1.PodCondition{Type: corev1.PodInitialized, Status: corev1.ConditionTrue},
		corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "PodFailed"},
		corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionFalse, Reason: "PodFailed"})
	return pod
}

// TestClassifyLostWithRestartedNode: a node container the kubelet reports
// as terminated with reason Unknown (the runtime could not say how it
// ended) was lost with its node: not counted, cause deleted, as
// ContainerStatusUnknown. A program that itself exits 255 is reported with
// reason Error and counts.
func TestClassifyLostWithRestartedNode(t *testing.T) {
	v := Classify(lostWithRestartedNode(), 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, RestartDeleted, v.Cause)
	require.Equal(t, "container lost with its node", v.Message)
	require.Equal(t, "Unknown", v.Reason)
	require.Equal(t, int32(255), v.ExitCode)
	require.Equal(t, t0.Add(time.Minute), v.FinishedAt)

	v = Classify(failedWith(255, "Error"), 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.True(t, v.Counted, "exit 255 of the program itself counts")
	require.Equal(t, RestartExit, v.Cause)
	require.Equal(t, "exit 255", v.Message)

	// An Unknown ending carries no exit code of the shim's: whatever code it
	// shows, permanent, superseded or stop, it is lost with its node.
	for _, code := range []int32{shim.ExitNonDeterministic, shim.ExitFatal, shim.ExitSuperseded, shim.ExitTerminated} {
		for _, reason := range []string{"Unknown", "ContainerStatusUnknown"} {
			v := Classify(failedWith(code, reason), 1, 1, t0.Add(time.Hour), pullDeadline)
			require.Equal(t, Restart, v.Outcome, "%s %d", reason, code)
			require.False(t, v.Counted, "%s %d", reason, code)
			require.Equal(t, RestartDeleted, v.Cause, "%s %d", reason, code)
			require.Empty(t, v.Detail, "%s %d", reason, code)
		}
	}
}

// TestClassifyLostWithRestartedNodeOlderAttempt: on an older attempt an
// Unknown ending is what any uncounted loss is there, the same as
// ContainerStatusUnknown.
func TestClassifyLostWithRestartedNodeOlderAttempt(t *testing.T) {
	want := Classify(failedWith(137, "ContainerStatusUnknown"), 1, 2, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, want.Outcome)
	require.False(t, want.Counted)
	v := Classify(lostWithRestartedNode(), 1, 2, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, want.Outcome, v.Outcome)
	require.Equal(t, want.Counted, v.Counted)
	require.Equal(t, want.Cause, v.Cause)
	require.Equal(t, want.Message, v.Message)
}

// TestClassifyInitLostWithRestartedNode: an init container the kubelet
// reports as Unknown (or ContainerStatusUnknown) died with its node during
// init: not counted, cause deleted. One that failed on its own still counts
// (TestClassifyInitFailure).
func TestClassifyInitLostWithRestartedNode(t *testing.T) {
	for _, c := range []struct {
		reason string
		code   int32
	}{{"Unknown", 255}, {"ContainerStatusUnknown", 137}} {
		pod := podWith(corev1.PodFailed, []corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: c.code, Reason: c.reason, FinishedAt: mt(3 * time.Second)}}}},
			nodeWaiting("PodInitializing"))
		v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
		require.Equal(t, Restart, v.Outcome, c.reason)
		require.False(t, v.Counted, c.reason)
		require.Equal(t, RestartDeleted, v.Cause, c.reason)
		require.Equal(t, c.code, v.ExitCode, c.reason)
		require.Equal(t, c.reason, v.Reason)
		require.Equal(t, "init container "+names.ShimInitContainer+" lost with its node", v.Message, c.reason)
		require.Equal(t, t0.Add(3*time.Second), v.FinishedAt, c.reason)
	}
}

func TestClassifyEvictedOwnLimitCounted(t *testing.T) {
	for _, msg := range []string{
		"Container node exceeded its local ephemeral storage limit \"1Gi\". ",
		"Usage of EmptyDir volume \"scratch\" exceeds the limit \"1Gi\". ",
		"Pod ephemeral local storage usage exceeds the total limit of containers 2Gi. ",
		"POD EPHEMERAL LOCAL STORAGE USAGE EXCEEDS THE TOTAL LIMIT OF CONTAINERS 2Gi.",
	} {
		pod := failedWith(137, "Error")
		pod.Status.Reason = "Evicted"
		pod.Status.Message = msg
		v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
		require.Equal(t, Restart, v.Outcome, msg)
		require.True(t, v.Counted, msg)
		require.Equal(t, "Evicted", v.Reason)
		require.Equal(t, "evicted: "+msg, v.Message)
	}
	pod := failedWith(137, "Error")
	pod.Status.Reason = "Evicted"
	pod.Status.Message = "The node was low on resource: memory. Threshold quantity: 100Mi, available: 50Mi. "
	require.False(t, Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline).Counted, "node pressure")

	// An eviction for the pod's own limit counts whatever the kubelet says of
	// the container: the pod's reason is judged before "lost with its node".
	for _, c := range []struct {
		code   int32
		reason string
	}{{137, "ContainerStatusUnknown"}, {255, "Unknown"}} {
		pod := failedWith(c.code, c.reason)
		pod.Status.Reason = "Evicted"
		pod.Status.Message = "Container node exceeded its local ephemeral storage limit \"1Gi\". "
		v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
		require.Equal(t, Restart, v.Outcome, c.reason)
		require.True(t, v.Counted, c.reason)
	}
}

// The deadline is a moment the caller gives, whenever the pod was
// scheduled; without one a pull may fail for ever.
func TestClassifyPullBy(t *testing.T) {
	pod := podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ErrImagePull"))
	now := t0.Add(time.Hour)
	require.Equal(t, Running, Classify(pod, 1, 1, now, time.Time{}).Outcome)
	require.Equal(t, Running, Classify(pod, 1, 1, now, now).Outcome)
	require.Equal(t, Permanent, Classify(pod, 1, 1, now, now.Add(-time.Millisecond)).Outcome)
}

func TestClassifyUnschedulable(t *testing.T) {
	pod := podWith(corev1.PodPending, nil)
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: "Unschedulable", Message: "0/3 nodes are available: 3 Insufficient cpu."}}
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Equal(t, "Unschedulable: 0/3 nodes are available: 3 Insufficient cpu.", v.Waiting)

	pod.Status.Conditions[0].Message = strings.Repeat("x", 1000)
	v = Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Len(t, v.Waiting, 256)
	require.True(t, strings.HasPrefix(v.Waiting, "Unschedulable: xxx"))

	// Not scheduled: a pull failure never hits the deadline.
	pod = podWith(corev1.PodPending, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ErrImagePull"))
	pod.Status.Conditions = nil
	require.Equal(t, Running, Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline).Outcome)
}

// An unschedulable pod of a classed node waits for a node however long it
// takes (a cold start of an autoscaled pool): it never fails or restarts.
func TestUnschedulableClassedPodWaits(t *testing.T) {
	pod := podWith(corev1.PodPending, nil)
	pod.Labels = map[string]string{names.LabelNodeClass: "spot"}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: "Unschedulable", Message: "0/3 nodes are available: 3 node(s) didn't match Pod's node affinity/selector."}}
	v := Classify(pod, 1, 1, t0.Add(30*time.Minute), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.True(t, strings.HasPrefix(v.Waiting, `waiting for a node (class "spot")`), v.Waiting)
	require.Equal(t, `waiting for a node (class "spot"): Unschedulable: 0/3 nodes are available: 3 node(s) didn't match Pod's node affinity/selector.`, v.Waiting)

	pod.Status.Conditions[0].Message = strings.Repeat("x", 1000)
	v = Classify(pod, 1, 1, t0.Add(30*time.Minute), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Len(t, v.Waiting, maxWaiting)
	require.True(t, strings.HasPrefix(v.Waiting, `waiting for a node (class "spot"): Unschedulable: xxx`), v.Waiting)
}

func TestUnschedulablePodWithoutClassUnchanged(t *testing.T) {
	pod := podWith(corev1.PodPending, nil)
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: "Unschedulable", Message: "0/3 nodes are available: 3 Insufficient cpu."}}
	v := Classify(pod, 1, 1, t0.Add(30*time.Minute), pullDeadline)
	require.Equal(t, Running, v.Outcome)
	require.Equal(t, "Unschedulable: 0/3 nodes are available: 3 Insufficient cpu.", v.Waiting)
}

func TestClassifyStatusReasons(t *testing.T) {
	for _, reason := range []string{"Evicted", "Preempting", "Shutdown", "NodeLost", "NodeAffinity", "UnexpectedAdmissionError", "Terminated"} {
		t.Run(reason, func(t *testing.T) {
			pod := failedWith(137, "Error")
			pod.Status.Reason = reason
			pod.Status.Message = "the node was low on memory"
			v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
			require.Equal(t, Restart, v.Outcome)
			require.False(t, v.Counted)
			require.Equal(t, reason, v.Reason)
		})
	}
	pod := podWith(corev1.PodFailed, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ContainerCreating"))
	pod.Status.Reason = "Evicted"
	pod.Status.Message = "the node was low on memory"
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, "evicted: the node was low on memory", v.Message)
	require.Equal(t, t0.Add(time.Second), v.FinishedAt)
}

func TestClassifyUnknownStatusReasonCounted(t *testing.T) {
	pod := failedWith(1, "Error")
	pod.Status.Reason = "SomethingElse"
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.True(t, v.Counted)
}

func TestClassifyDisruptionTarget(t *testing.T) {
	pod := failedWith(143, "Error")
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue,
		Reason: "PreemptionByScheduler", Message: "preempted"}}
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
	require.Equal(t, "PreemptionByScheduler", v.Reason)

	pod.Status.Conditions[0].Status = corev1.ConditionFalse
	v = Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.True(t, v.Counted)
}

func TestClassifyNodeNeverRan(t *testing.T) {
	pod := podWith(corev1.PodFailed, []corev1.ContainerStatus{shimDone()}, nodeWaiting("ContainerCreating"))
	v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)

	pod = podWith(corev1.PodFailed, []corev1.ContainerStatus{shimDone()})
	v = Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.False(t, v.Counted)
}

// TestClassifyInitFailure: an init container that failed on its own is a
// counted restart, so maxRestarts ends a node whose shim install keeps
// failing; the message names the init container, its reason and exit code.
func TestClassifyInitFailure(t *testing.T) {
	failedInitPod := func() *corev1.Pod {
		return podWith(corev1.PodFailed, []corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: mt(3 * time.Second)}}}},
			nodeWaiting("PodInitializing"))
	}
	v := Classify(failedInitPod(), 1, 1, t0.Add(time.Hour), pullDeadline)
	require.Equal(t, Restart, v.Outcome)
	require.True(t, v.Counted, "an init failure on its own counts")
	require.Equal(t, int32(1), v.ExitCode)
	require.Equal(t, "init container "+names.ShimInitContainer+": Error, exit 1", v.Message)
	require.Equal(t, t0.Add(3*time.Second), v.FinishedAt)
}

// TestClassifyInitFailureExternal: an init failure with a cause from
// outside (a status reason, a disruption, a deletion) stays uncounted.
func TestClassifyInitFailureExternal(t *testing.T) {
	failedInitPod := func() *corev1.Pod {
		return podWith(corev1.PodFailed, []corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error", FinishedAt: mt(3 * time.Second)}}}},
			nodeWaiting("PodInitializing"))
	}
	reason := failedInitPod()
	reason.Status.Reason = "SomethingExternal"
	disrupted := failedInitPod()
	disrupted.Status.Conditions = append(disrupted.Status.Conditions,
		corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "PreemptionByScheduler"})
	deletedPod := failedInitPod()
	deletedPod.DeletionTimestamp = ptrTime(mt(time.Minute))
	evicted := failedInitPod()
	evicted.Status.Reason = "Evicted"
	for name, pod := range map[string]*corev1.Pod{"reason": reason, "disrupted": disrupted, "deleted": deletedPod, "evicted": evicted} {
		v := Classify(pod, 1, 1, t0.Add(time.Hour), pullDeadline)
		require.Equal(t, Restart, v.Outcome, name)
		require.False(t, v.Counted, name)
	}
}

func ptrTime(t metav1.Time) *metav1.Time { return &t }

func ptrInt64(v int64) *int64 { return &v }

// TestClassifyCause: every restart verdict names its cause, the reason
// label of the restart metric.
func TestClassifyCause(t *testing.T) {
	initFailed := podWith(corev1.PodFailed, []corev1.ContainerStatus{{Name: names.ShimInitContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: mt(3 * time.Second)}}}},
		nodeWaiting("PodInitializing"))
	evicted := failedWith(137, "Error")
	evicted.Status.Reason = "Evicted"
	disrupted := failedWith(137, "Error")
	disrupted.Status.Conditions = append(disrupted.Status.Conditions,
		corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "PreemptionByScheduler"})
	deletedPod := podWith(corev1.PodRunning, []corev1.ContainerStatus{shimDone()}, nodeWaiting(""))
	deletedPod.DeletionTimestamp = ptrTime(mt(0))
	for name, c := range map[string]struct {
		v    Verdict
		want string
	}{
		"exit":         {Classify(failedWith(3, "Error"), 1, 1, t0, pullDeadline), RestartExit},
		"oom":          {Classify(failedWith(137, "OOMKilled"), 1, 1, t0, pullDeadline), RestartOOM},
		"stop":         {Classify(failedWith(shim.ExitTerminated, "Error"), 1, 1, t0, pullDeadline), RestartStop},
		"init":         {Classify(initFailed, 1, 1, t0, pullDeadline), RestartInit},
		"gone":         {Classify(nil, 1, 1, t0, pullDeadline), RestartDeleted},
		"evicted":      {Classify(evicted, 1, 1, t0, pullDeadline), RestartDeleted},
		"disrupted":    {Classify(disrupted, 1, 1, t0, pullDeadline), RestartDeleted},
		"stuck":        {Classify(deletedPod, 1, 1, t0.Add(time.Hour), pullDeadline), RestartDeleted},
		"lost":         {Classify(failedWith(137, "ContainerStatusUnknown"), 1, 1, t0, pullDeadline), RestartDeleted},
		"lost-blip":    {Classify(lostWithRestartedNode(), 1, 1, t0, pullDeadline), RestartDeleted},
		"replica-lost": {classifyReplica(lostWithRestartedNode(), 1, t0, pullDeadline, scaleUp{}), RestartDeleted},
		"replace":      {classifyReplica(failedWith(shim.ExitReplace, "Error"), 1, t0, pullDeadline, scaleUp{}), RestartReplace},
		"replica-oom":  {classifyReplica(failedWith(137, "OOMKilled"), 1, t0, pullDeadline, scaleUp{}), RestartOOM},
		"create":       {createVerdict(createFailure{reason: "the API server answered TooManyRequests"}), RestartDeleted},
	} {
		require.Equal(t, Restart, c.v.Outcome, name)
		require.Equal(t, c.want, c.v.Cause, name)
	}
}
