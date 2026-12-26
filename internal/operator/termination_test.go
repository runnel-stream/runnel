package operator

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	v1alpha1 "runnel.stream/runnel/api/v1alpha1"
)

// exitedWith is uExited with the node container's termination message.
func exitedWith(node string, attempt int, code int32, message string) attemptPod {
	p := uExited(node, attempt, code, sNow)
	p.Status.ContainerStatuses[0].State.Terminated.Message = message
	return attemptPod{attempt: attempt, pod: p}
}

// The reason a node failed for good, which its shim wrote to the
// termination log, reaches the node's and the Run's status.
func TestPermanentFailureCarriesTheTerminationMessage(t *testing.T) {
	msg := "coordinator: lost: input start 0 is below trim point 2048 of src/output: those bytes are deleted"
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 89, msg)}}}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.Contains(t, d.status.Message, "fatal")
	require.Contains(t, d.status.Message, msg)
	n := nodeOf(d.status, "a")
	require.NotNil(t, n.LastFailure)
	require.Contains(t, n.LastFailure.Message, msg)
}

// A termination message is the container's to write: whatever it holds,
// what is appended is one line of at most 1024 bytes of valid UTF-8.
func TestTerminationMessageIsSanitised(t *testing.T) {
	hostile := "first line\nsecond\r\nthird\t" + strings.Repeat("é\x00\x1b[31m", 2<<10) + strings.Repeat("x", 10<<10)
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 89, hostile)}}}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	got := nodeOf(d.status, "a").LastFailure.Message
	require.NotContains(t, got, "\n")
	require.NotContains(t, got, "\r")
	require.NotContains(t, got, "\x00")
	require.NotContains(t, got, "\x1b")
	require.True(t, strings.Contains(got, "first line second third"), got)
	_, appended, ok := strings.Cut(got, "(fatal: authentication or protocol error, a command that cannot start, or data the node needs is gone from the store): ")
	require.True(t, ok, got)
	require.LessOrEqual(t, len(appended), maxTerminationDetail)
	require.True(t, strings.ToValidUTF8(appended, "?") == appended)

	// The sanitising itself.
	require.Equal(t, "", sanitiseTermination(" \n\t "))
	require.Equal(t, "a b", sanitiseTermination("a\n\nb\n"))
}

// A restart (a counted failure, exit 3) carries nothing, nor does an exit
// of a shim that wrote no message.
func TestOnlyPermanentFailuresCarryTheTerminationMessage(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 3, "the process said so")}},
		coord: coordSays("a", 1, false, 0)}, testLimits)
	require.NotContains(t, nodeOf(d.status, "a").LastFailure.Message, "the process said so")

	d = supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 89, "")}}}, testLimits)
	require.True(t, strings.HasSuffix(nodeOf(d.status, "a").LastFailure.Message, "gone from the store)"), nodeOf(d.status, "a").LastFailure.Message)
}

// Exit 90 (superseded) is permanent, but the shim writes no reason for it:
// whatever the file holds is not shown.
func TestSupersededCarriesNoTerminationMessage(t *testing.T) {
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 90, "written by the program")}}}, testLimits)
	require.Equal(t, v1alpha1.RunFailed, d.status.Phase)
	require.NotContains(t, d.status.Message, "written by the program")
}

// A final loss's message with long node names, as the shim writes it, is
// carried whole: the operator's cut (1024 bytes) keeps the facts and the
// names (the cut was 256 bytes, which dropped the marker's epoch).
func TestLostMessageWithLongNamesIsCarriedWhole(t *testing.T) {
	long := strings.Repeat("n", 63)
	msg := "coordinator: lost: epoch 7 starts at 1048576, below the trim marker at 2097152, which was written when the highest epoch was 5: " +
		"stream: the trim marker is contradicted by a later epoch (stream " + long + "/" + long + ") (reading the input at offset 1572864)"
	require.Greater(t, len(msg), 256)
	run := runningRun("a")
	run.Status.Nodes[0].Attempt = 1
	d := supervise(run, observation{now: sNow, pods: map[string][]attemptPod{"a": {exitedWith("a", 1, 89, msg)}}}, testLimits)
	require.Contains(t, d.status.Message, msg)
	require.Contains(t, nodeOf(d.status, "a").LastFailure.Message, msg)
}
