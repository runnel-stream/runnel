package e2e

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/test/harness"
)

// Several coordinators, each run owned by one of them by rendezvous hashing
// over the membership (spec section 7, "Coordinator scaling"): membership
// changes under running pipelines lose and corrupt no data and restart no
// node process.

const (
	// A paced run is gen pacedBytes at a rate that lasts pacedFor → tr → cat.
	pacedBytes = 64 << 20
	pacedFor   = 20 * time.Second
	pacedSeed  = 43
	// changeAfter is when, after the runs started, the membership changes.
	changeAfter = 5 * time.Second
	runTimeout  = 3 * time.Minute
	// convergeTimeout bounds waiting for the coordinators to agree on who
	// holds a run.
	convergeTimeout = 30 * time.Second
	// membersPickup is long enough for every coordinator to have read a
	// members file again (they check it every 200 ms). Only setup waits for
	// it; what a test asserts never depends on it.
	membersPickup = time.Second
)

var pipelineNodes = []string{"gen", "upper", "sink"}

// pacedPipeline is gen → tr → cat, gen paced to last pacedFor.
func pacedPipeline(c *harness.Cluster) []harness.Node {
	rate := strconv.FormatInt(int64(pacedBytes/pacedFor.Seconds()), 10)
	return []harness.Node{
		{ID: "gen", Cmd: genCmd(c, pacedBytes, pacedSeed, "-rate", rate)},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	}
}

// pacedReference is the digest of the paced pipeline run undisturbed,
// without Runnel (the pace changes nothing in what gen writes).
func pacedReference(t *testing.T, c *harness.Cluster) harness.Digest {
	t.Helper()
	return pipeDigest(t, genCmd(c, pacedBytes, pacedSeed), []string{"tr", "a-z", "A-Z"}, []string{"cat"})
}

// startPaced starts n paced runs of which at least one satisfies moves: a
// run that does not is stopped and replaced until one does, so that the
// membership change of the test moves at least one run. It returns the
// runs and when the last one started.
func startPaced(t *testing.T, c *harness.Cluster, n int, moves func(*harness.Run) bool) ([]*harness.Run, time.Time) {
	t.Helper()
	runs := make([]*harness.Run, 0, n)
	moving := 0
	for len(runs) < n {
		r := c.Run(pacedPipeline(c))
		switch {
		case moves(r):
			moving++
		case moving == 0 && len(runs) == n-1:
			r.Stop() // the last place is kept for a run that moves
			continue
		}
		runs = append(runs, r)
	}
	return runs, time.Now()
}

// awaitHeldBy waits until each run is held by exactly its owner over ids.
func awaitHeldBy(t *testing.T, c *harness.Cluster, runs []*harness.Run, ids ...int) {
	t.Helper()
	for i, r := range runs {
		awaitHolders(t, c, r, []int{c.OwnerOf(r, ids...)}, fmt.Sprintf("run %d", i))
	}
}

// awaitHolders waits until r is held by exactly want. A coordinator that
// does not answer is asked again. On timeout it reports what it saw last.
func awaitHolders(t *testing.T, c *harness.Cluster, r *harness.Run, want []int, what string) {
	t.Helper()
	deadline := time.Now().Add(convergeTimeout)
	for {
		got, err := c.TryHolder(r)
		if err == nil && slices.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: held by %v (error %v), not %v after %v", what, got, err, want, convergeTimeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// requireInFlight fails unless every run is still producing.
func requireInFlight(t *testing.T, runs []*harness.Run) {
	t.Helper()
	for i, r := range runs {
		require.False(t, r.NodeDone("gen"), "run %d: gen finished before the membership changed", i)
	}
}

// requireLanded: every run succeeds with the undisturbed run's streams,
// every node at attempt 1, and is held only by its owner over ids.
func requireLanded(t *testing.T, c *harness.Cluster, runs []*harness.Run, ids ...int) {
	t.Helper()
	want := pacedReference(t, c)
	for i, r := range runs {
		require.NoError(t, r.Wait(runTimeout), "run %d", i)
		require.Equal(t, want, r.StreamDigest("upper", "output"), "run %d: upper", i)
		require.Equal(t, want, r.StreamDigest("sink", "output"), "run %d: sink", i)
		for _, n := range pipelineNodes {
			require.Equal(t, 1, r.Attempts(n), "run %d: %s", i, n)
		}
		require.Equal(t, []int{c.OwnerOf(r, ids...)}, c.Holder(r), "run %d: holders", i)
	}
}

// TestRunsLandOnTheirOwners: with three coordinators, every run is held by
// exactly the coordinator that owns it by rendezvous hashing, wherever its
// shims connected first.
func TestRunsLandOnTheirOwners(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 3})
	const size = 1 << 20
	nodes := []harness.Node{
		{ID: "gen", Cmd: genCmd(c, size, 5)},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	}
	runs := make([]*harness.Run, 12)
	for i := range runs {
		runs[i] = c.Run(nodes)
	}
	want := pipeDigest(t, genCmd(c, size, 5), []string{"tr", "a-z", "A-Z"}, []string{"cat"})
	owners := map[int]int{}
	for i, r := range runs {
		require.NoError(t, r.Wait(time.Minute), "run %d", i)
		require.Equal(t, want, r.StreamDigest("sink", "output"), "run %d", i)
		owner := c.OwnerOf(r, 0, 1, 2)
		require.Equal(t, []int{owner}, c.Holder(r), "run %d", i)
		owners[owner]++
	}
	t.Logf("runs per owner: %v", owners)
}

// TestReplicaAddedMidRun: a third coordinator joins the membership while
// runs are in flight; the runs that hash to it move there.
func TestReplicaAddedMidRun(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 3})
	c.SetMembersAll(0, 1)
	time.Sleep(membersPickup)
	runs, started := startPaced(t, c, 6, func(r *harness.Run) bool { return c.OwnerOf(r, 0, 1, 2) == 2 })
	awaitHeldBy(t, c, runs, 0, 1)

	time.Sleep(time.Until(started.Add(changeAfter)))
	requireInFlight(t, runs)
	c.SetMembersAll(0, 1, 2)

	requireLanded(t, c, runs, 0, 1, 2)
}

// TestReplicaRemovedMidRun: a coordinator leaves the membership while runs
// are in flight, hands its runs over and is then killed.
func TestReplicaRemovedMidRun(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 3})
	runs, started := startPaced(t, c, 6, func(r *harness.Run) bool { return c.OwnerOf(r, 0, 1, 2) == 2 })
	awaitHeldBy(t, c, runs, 0, 1, 2)

	time.Sleep(time.Until(started.Add(changeAfter)))
	requireInFlight(t, runs)
	c.SetMembersAll(0, 1)
	awaitHeldBy(t, c, runs, 0, 1)
	c.KillCoordinatorN(2)

	requireLanded(t, c, runs, 0, 1)
}

// TestOwnerKilledMidRun: the owner of a run in flight dies by SIGKILL and
// is removed from the membership only 2 s later; meanwhile the shims find
// no owner and keep trying. The owner is never coordinator 0, the shims'
// home, which a Service would replace by a live replica.
func TestOwnerKilledMidRun(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 3})
	runs, _ := startPaced(t, c, 1, func(r *harness.Run) bool { return c.OwnerOf(r, 0, 1, 2) != 0 })
	r := runs[0]
	owner := c.OwnerOf(r, 0, 1, 2)
	awaitHeldBy(t, c, runs, 0, 1, 2)
	require.Eventually(t, func() bool { return durable(r, "sink") > 0 }, convergeTimeout, 20*time.Millisecond,
		"data reaches the sink")
	requireInFlight(t, runs)

	c.KillCoordinatorN(owner)
	time.Sleep(2 * time.Second)
	rest := []int{0, 3 - owner}
	c.SetMembersAll(rest...)

	requireLanded(t, c, runs, rest...)
}

// TestStaleViewConverges (Review Focus 3): coordinator 0 learns that it
// alone is a member before coordinator 1 does, so for a while both believe
// they own the run and both hold it: the source's next attempt lands on 0
// while the other nodes stay on 1. Once 1 sees the new membership it hands
// the rest over; the views converge without restarting the other nodes,
// and the output is identical to an undisturbed run's. It forces no write
// conflict: after the kill only 0 writes the source's stream and only 1
// the others, so the two never write the same object (see
// TestLateWriteOfOldOwnerIsRefused for that).
func TestStaleViewConverges(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 2})
	runs, _ := startPaced(t, c, 1, func(r *harness.Run) bool { return c.OwnerOf(r, 0, 1) == 1 })
	r := runs[0]
	awaitHeldBy(t, c, runs, 0, 1)
	require.Eventually(t, func() bool { return durable(r, "sink") > 0 }, convergeTimeout, 20*time.Millisecond,
		"data reaches the sink")

	c.SetMembers(0, 0)
	time.Sleep(membersPickup)
	requireInFlight(t, runs)
	require.True(t, r.Kill("gen"), "gen runs")
	awaitHolders(t, c, r, []int{0, 1}, "both coordinators hold the run")
	require.Equal(t, 2, r.Attempts("gen"))
	time.Sleep(4 * time.Second)
	c.SetMembers(1, 0)

	require.NoError(t, r.Wait(runTimeout))
	want := pacedReference(t, c)
	require.Equal(t, want, r.StreamDigest("upper", "output"), "upper")
	require.Equal(t, want, r.StreamDigest("sink", "output"), "sink")
	require.Equal(t, 2, r.Attempts("gen"), "gen")
	require.Equal(t, 1, r.Attempts("upper"), "upper")
	require.Equal(t, 1, r.Attempts("sink"), "sink")
	require.Equal(t, []int{0}, c.Holder(r))
}

// TestMembershipUnknownIsRetried: the shims' home coordinator starts with
// an empty members file and answers every HELLO with a temporary error;
// once the file is written, the waiting run goes through, no node
// restarted.
func TestMembershipUnknownIsRetried(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 2})
	c.KillCoordinatorN(0)
	c.SetMembers(0)
	c.StartCoordinatorN(0)
	const size = 1 << 20
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: genCmd(c, size, 9)},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	})

	time.Sleep(2 * time.Second)
	require.Empty(t, c.Holder(r), "a coordinator took the run without a membership")
	for _, n := range pipelineNodes {
		require.False(t, r.NodeDone(n), n)
	}
	c.SetMembers(0, 0, 1)

	require.NoError(t, r.Wait(time.Minute))
	want := pipeDigest(t, genCmd(c, size, 9), []string{"tr", "a-z", "A-Z"}, []string{"cat"})
	require.Equal(t, want, r.StreamDigest("sink", "output"))
	for _, n := range pipelineNodes {
		require.Equal(t, 1, r.Attempts(n), n)
	}
	require.Equal(t, []int{c.OwnerOf(r, 0, 1)}, c.Holder(r))
}

// TestLateWriteOfOldOwnerIsRefused: two coordinators write the same
// object. The run's owner, coordinator 1, has a segment write of the
// source's stream in flight (held by its store gate) when ownership moves
// to coordinator 0. The shims reconnect to 0 in the same attempt and resend
// what was not acknowledged; 0 writes the stream onward from the same
// offset in the same epoch, so its segment has the very key of 1's held
// write. Then 1's write reaches the store, late, as a network would deliver
// it: the conditional create refuses it, and 0's object stays.
func TestLateWriteOfOldOwnerIsRefused(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 2, StoreGate: true})
	runs, _ := startPaced(t, c, 1, func(r *harness.Run) bool { return c.OwnerOf(r, 0, 1) == 1 })
	r := runs[0]
	awaitHeldBy(t, c, runs, 0, 1)
	require.Eventually(t, func() bool { return durable(r, "sink") > 0 }, convergeTimeout, 20*time.Millisecond,
		"data reaches the sink")

	genPrefix := r.StreamPrefix("gen", "output")
	held, release := c.DelayWritesN(1, genPrefix)
	defer release()
	var contested string
	require.Eventually(t, func() bool {
		for _, k := range held() {
			if strings.HasSuffix(k, ".seg") {
				contested = k
				return true
			}
		}
		return false
	}, convergeTimeout, 20*time.Millisecond, "coordinator 1 writes a segment of gen")
	_, found := c.ObjectDigest(contested)
	require.False(t, found, "%s is in the store before the move", contested)
	requireInFlight(t, runs)

	c.SetMembersAll(0)
	awaitHolders(t, c, r, []int{0}, "after the move")
	var written harness.Digest
	var readErr error
	require.Eventually(t, func() bool {
		written, found, readErr = c.TryObjectDigest(contested)
		return found || readErr != nil
	}, convergeTimeout, 20*time.Millisecond, "coordinator 0 writes %s", contested)
	require.NoError(t, readErr)

	release()
	require.Contains(t, c.RefusedCreatesN(1), contested, "the store refused coordinator 1's late write")
	after, _ := c.ObjectDigest(contested)
	require.Equal(t, written, after, "%s holds what coordinator 0 wrote", contested)
	t.Logf("late writes %v; refused %v; %s holds %d bytes", held(), c.RefusedCreatesN(1), contested, after.Len)

	require.NoError(t, r.Wait(runTimeout))
	require.Equal(t, pipeDigest(t, genCmd(c, pacedBytes, pacedSeed)), r.StreamDigest("gen", "output"), "gen")
	want := pacedReference(t, c)
	require.Equal(t, want, r.StreamDigest("upper", "output"), "upper")
	require.Equal(t, want, r.StreamDigest("sink", "output"), "sink")
	for _, n := range pipelineNodes {
		require.Equal(t, 1, r.Attempts(n), n)
	}
	require.Equal(t, []int{0}, c.Holder(r))
}

// durable is the durable length of node's first output port, 0 when no
// coordinator holds it.
func durable(r *harness.Run, node string) uint64 {
	st, found, err := r.Status(node)
	if err != nil || !found || len(st.Ports) == 0 {
		return 0
	}
	return st.Ports[0].Durable
}
