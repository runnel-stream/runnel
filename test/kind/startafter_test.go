//go:build kind

package kind

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// TestStartAfterInputOnKind: node "load" writes a row, works for a while
// and prints the clock as its last act; node "after" prints the clock as
// its first act and then counts its stdin. With startAfterInput on "after"
// its clock is not before load's and its stdin is empty: its program
// started when load's rows had ended, and got none of them. Without it the
// same Pipeline starts "after" at once: its clock is before load's, and it
// reads load's rows.
func TestStartAfterInputOnKind(t *testing.T) {
	ns := newNamespace(t)
	spec := func(startAfter bool) v1.PipelineSpec {
		load := source("load", busybox, v1.RecoveryReplay, "sh", "-c", "echo row; sleep 15; date +%s")
		after := sink("after", busybox, v1.RecoveryReplay, "sh", "-c", "date +%s; wc -c")
		after.StartAfterInput = startAfter
		return chain(nil, load, after)
	}
	// clocks reads load's last line and after's two lines.
	clocks := func(run *v1.Run) (loadEnd, afterStart int64, stdin string) {
		load := strings.Fields(string(streamBytes(t, run, "load", "output")))
		after := strings.Fields(string(streamBytes(t, run, "after", "output")))
		require.Len(t, load, 2, "load's output")
		require.Len(t, after, 2, "after's output")
		loadEnd, err := strconv.ParseInt(load[1], 10, 64)
		require.NoError(t, err)
		afterStart, err = strconv.ParseInt(after[0], 10, 64)
		require.NoError(t, err)
		return loadEnd, afterStart, after[1]
	}

	run := startRun(t, ns, "after-on", spec(true), "", nil)
	r := waitFinished(t, run, 4*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.True(t, nodeOf(r, "after") != nil, "after has a status")
	loadEnd, afterStart, stdin := clocks(run)
	require.GreaterOrEqual(t, afterStart, loadEnd, "after's program started before load ended")
	require.Equal(t, "0", stdin, "after's program was given input")

	run = startRun(t, ns, "after-off", spec(false), "", nil)
	requirePhase(t, v1.RunSucceeded, waitFinished(t, run, 4*time.Minute))
	loadEnd, afterStart, stdin = clocks(run)
	require.Less(t, afterStart, loadEnd, "without startAfterInput the program waits too: the first half proves nothing")
	require.NotEqual(t, "0", stdin)
}

// TestStartAfterInputPodLostWhileWaiting: the pod of a node that waits for
// its input's end is deleted; its replacement waits anew, and the program
// still starts after the node before it has ended, with nothing read.
func TestStartAfterInputPodLostWhileWaiting(t *testing.T) {
	ns := newNamespace(t)
	load := source("load", busybox, v1.RecoveryReplay, "sh", "-c", "echo row; sleep 45; date +%s")
	after := sink("after", busybox, v1.RecoveryReplay, "sh", "-c", "date +%s; wc -c")
	after.StartAfterInput = true
	run := startRun(t, ns, "after-lost", chain(nil, load, after), "", nil)
	pod := waitLivePod(t, run, "after", 1, 2*time.Minute)
	time.Sleep(3 * time.Second) // its shim is connected and waiting
	deletePod(t, ns, pod.Name, false)
	waitLivePod(t, run, "after", 2, 2*time.Minute)
	r := waitFinished(t, run, 4*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)

	loadOut := strings.Fields(string(streamBytes(t, run, "load", "output")))
	afterOut := strings.Fields(string(streamBytes(t, run, "after", "output")))
	require.Len(t, loadOut, 2)
	require.Equal(t, 2, len(afterOut), "after's program ran more or less than once: %q", afterOut)
	loadEnd, err := strconv.ParseInt(loadOut[1], 10, 64)
	require.NoError(t, err)
	afterStart, err := strconv.ParseInt(afterOut[0], 10, 64)
	require.NoError(t, err)
	require.GreaterOrEqual(t, afterStart, loadEnd)
	require.Equal(t, "0", afterOut[1])
}
