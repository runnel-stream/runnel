package parallel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/harness"
)

// Parallel nodes (node replicas with batching) end to end: real coordinator
// and shim binaries, MinIO, the harness as operator. The middle node of
// gen → par → cat runs as replicas that lease byte-range batches of its
// input, commit each batch's output by one conditional create and have it
// released in input order. Kills, hand-over and two owners must not change
// the output.

const (
	// parLine is the length of gen's lines (the records), LF included. It
	// does not divide parBatch, so records straddle cuts.
	parLine = 100
	// parBytes (64 MiB less 64 bytes: whole lines) for the scenarios
	// compared with an undisturbed run; parSmall (8 MiB less) for those
	// about counts.
	parBytes = (64 << 20) / parLine * parLine
	parSmall = (8 << 20) / parLine * parLine
	parBatch = 256 << 10
	// parReplicas run from the start; parMax is the node's maxReplicas.
	parReplicas = 4
	parMax      = 4
	// parPace is how long gen takes to write parBytes in a disturbed run,
	// so that the disturbances land while batches are flowing; parWindow
	// is where they land.
	parPace   = 20 * time.Second
	parWindow = 15 * time.Second
	parSeed   = 61
)

var upper = []string{"tr", "a-z", "A-Z"}

// parSpec is the parallel block of the scenarios.
func parSpec(process string) *coord.ParallelSpec {
	return &coord.ParallelSpec{MaxReplicas: parMax, BatchBytes: parBatch, Process: process}
}

// parPipeline describes gen → par → cat.
type parPipeline struct {
	size  int64
	seed  int
	pace  time.Duration // 0: gen writes as fast as it can
	cmd   []string
	spec  *coord.ParallelSpec // nil: par is an ordinary replay node
	ports []string            // par's outputs; nil: "output", read by cat
	env   []string
	// noSink leaves out cat.
	noSink bool
	// announcesReady: par's worker announces ready (parallel.announcesReady).
	announcesReady bool
}

func (p parPipeline) gen(c *harness.Cluster) []string {
	cmd := genCmd(c, p.size, p.seed)
	cmd = append(cmd, "-line", strconv.Itoa(parLine))
	if p.pace > 0 {
		cmd = append(cmd, "-rate", strconv.FormatInt(int64(float64(p.size)/p.pace.Seconds()), 10))
	}
	return cmd
}

func (p parPipeline) nodes(c *harness.Cluster) []harness.Node {
	par := harness.Node{ID: "par", Cmd: p.cmd, Input: edge("gen"), Outputs: p.ports, Env: p.env, Parallel: p.spec,
		AnnouncesReady: p.announcesReady}
	if p.spec != nil {
		par.Replicas = parReplicas
	}
	nodes := []harness.Node{{ID: "gen", Cmd: p.gen(c)}, par}
	if !p.noSink && p.ports == nil {
		nodes = append(nodes, harness.Node{ID: "cat", Cmd: []string{"cat"}, Input: edge("par")})
	}
	return nodes
}

// undisturbed runs p as an ordinary pipeline, unpaced and without
// parallel, and returns the digests of par's and cat's outputs.
func (p parPipeline) undisturbed(t *testing.T, c *harness.Cluster) (par, cat harness.Digest) {
	t.Helper()
	p.spec, p.pace = nil, 0
	began := time.Now()
	r := c.Run(p.nodes(c))
	require.NoError(t, r.Wait(waitTimeout(p.size)), "undisturbed run without parallel")
	t.Logf("undisturbed run without parallel: %v", time.Since(began).Round(time.Millisecond))
	par, cat = r.StreamDigest("par", "output"), r.StreamDigest("cat", "output")
	require.NotZero(t, par.Len)
	require.Equal(t, par, cat)
	return par, cat
}

// requireSameOutput: par's and cat's outputs of r are want, and sealed.
func requireSameOutput(t *testing.T, r *harness.Run, want harness.Digest) {
	t.Helper()
	require.Equal(t, want, r.StreamDigest("par", "output"), "par")
	require.Equal(t, want, r.StreamDigest("cat", "output"), "cat")
	require.True(t, r.Sealed("par", "output"), "par sealed")
	require.True(t, r.Sealed("cat", "output"), "cat sealed")
}

// disturbance is one kind of chaos in a parallel run.
type disturbance struct {
	replicaKills, coordinatorKills int
	window                         time.Duration
}

// disturbed is what disturb did.
type disturbed struct {
	replicaKills, coordinatorKills int
	// busyKills are the replica kills of a slot the coordinator showed
	// holding a batch right before the kill.
	busyKills int
}

// busyWait bounds how long disturb looks for a busy slot to kill.
const busyWait = 5 * time.Second

// disturb performs d's kills at random instants within d.window from now,
// in random order. A replica kill hits a random slot of node among
// replicas that the coordinator shows holding a batch (Parallel.Busy),
// looked for every 10 ms for up to busyWait, then any running slot; a
// coordinator kill kills coordinator 0 and starts it again at once. The
// kills fall short only when the run finished first. Call it from the test
// goroutine.
func disturb(t *testing.T, r *harness.Run, c *harness.Cluster, rng *rand.Rand, node string, replicas int, d disturbance) disturbed {
	t.Helper()
	kinds := slices.Repeat([]string{"replica"}, d.replicaKills)
	kinds = append(kinds, slices.Repeat([]string{coordinatorTarget}, d.coordinatorKills)...)
	rng.Shuffle(len(kinds), func(i, j int) { kinds[i], kinds[j] = kinds[j], kinds[i] })
	at := make([]time.Duration, len(kinds))
	for i := range at {
		at[i] = time.Duration(rng.Int64N(int64(d.window)))
	}
	slices.Sort(at)
	start := time.Now()
	var out disturbed
	for i, kind := range kinds {
		select {
		case <-r.Done():
			return out
		case <-time.After(time.Until(start.Add(at[i]))):
		}
		if kind == coordinatorTarget {
			c.KillCoordinator()
			c.StartCoordinator()
			out.coordinatorKills++
			t.Logf("chaos: killed the coordinator at %v", time.Since(start).Round(time.Millisecond))
			continue
		}
		look := time.Now().Add(busyWait)
		for {
			var busy []int
			if st, found, err := r.Status(node); err == nil && found && st.Parallel != nil {
				busy = slices.DeleteFunc(slices.Clone(st.Parallel.Busy), func(s int) bool { return s >= replicas })
			}
			slot, isBusy := -1, false
			switch {
			case len(busy) > 0:
				slot, isBusy = busy[rng.IntN(len(busy))], true
			case time.Now().After(look):
				slot = rng.IntN(replicas)
			}
			if slot >= 0 && r.KillReplica(node, slot) {
				out.replicaKills++
				if isBusy {
					out.busyKills++
				}
				t.Logf("chaos: killed %s/r%d (busy %v) at %v", node, slot, isBusy, time.Since(start).Round(time.Millisecond))
				break
			}
			select {
			case <-r.Done():
				return out
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	return out
}

// requireBusyKills: at least half of the replica kills hit a slot that held
// a batch.
func requireBusyKills(t *testing.T, d disturbed) {
	t.Helper()
	t.Logf("%d of %d replica kills hit a slot holding a batch", d.busyKills, d.replicaKills)
	require.GreaterOrEqual(t, 2*d.busyKills, d.replicaKills, "too few kills hit a busy replica")
}

// TestParallelIdenticalOutput (done criterion 1): tr as a parallel node
// with four replicas produces output byte-identical to the same pipeline
// without parallel, and to the pipe without Runnel.
func TestParallelIdenticalOutput(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	p := parPipeline{size: parBytes, seed: parSeed, cmd: upper, spec: parSpec(names.ProcessBatch)}
	want, _ := p.undisturbed(t, c)
	require.Equal(t, pipeDigest(t, p.gen(c), upper), want, "the run without parallel differs from the pipe")

	began := time.Now()
	r := c.Run(p.nodes(c))
	require.NoError(t, r.Wait(waitTimeout(parBytes)))
	t.Logf("parallel run: %v", time.Since(began).Round(time.Millisecond))
	requireSameOutput(t, r, want)
	require.Equal(t, parReplicas, r.ReplicaStarts("par"))
	st, err := batch.Load(context.Background(), c.Store(), r.BatchKey("par"))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(st.Cuts), parBytes/parBatch, "batches")
	t.Logf("%d batches", len(st.Cuts))
	requireStraddlingCut(t, c, r, "par")
}

// TestParallelReplicaKills (done criterion 2): replicas killed at random,
// ten times, while batches flow: the output is identical to the undisturbed
// run's, and every kill started the slot's next attempt.
func TestParallelReplicaKills(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, cmd: upper, spec: parSpec(names.ProcessBatch)}
	want, _ := p.undisturbed(t, c)

	rng := chaosRNG(t)
	r := c.Run(p.nodes(c))
	d := disturb(t, r, c, rng, "par", parReplicas, disturbance{replicaKills: 10, window: parWindow})
	require.NoError(t, r.Wait(waitTimeout(parBytes)), "kills %+v", d)
	require.Equal(t, 10, d.replicaKills, "the run finished before every kill")
	requireBusyKills(t, d)
	requireSameOutput(t, r, want)
	require.Equal(t, parReplicas+d.replicaKills, r.ReplicaStarts("par"), "replica processes started")
}

// TestParallelCoordinatorKills (done criterion 2): the coordinator killed
// five times while batches flow: the output is identical to the
// undisturbed run's and no replica process was restarted.
func TestParallelCoordinatorKills(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, cmd: upper, spec: parSpec(names.ProcessBatch)}
	want, _ := p.undisturbed(t, c)

	rng := chaosRNG(t)
	r := c.Run(p.nodes(c))
	d := disturb(t, r, c, rng, "par", parReplicas, disturbance{coordinatorKills: 5, window: parWindow})
	require.NoError(t, r.Wait(waitTimeout(parBytes)), "kills %+v", d)
	require.Equal(t, 5, d.coordinatorKills, "the run finished before every kill")
	require.Equal(t, 5, c.CoordinatorRestarts())
	requireSameOutput(t, r, want)
	require.Equal(t, parReplicas, r.ReplicaStarts("par"), "a replica process was restarted")
}

// TestParallelHandOver (done criterion 6): two coordinators; ownership of
// the run moves twice through the membership while a worker-mode node runs
// (the SDK worker upper-cases, as tr does). The output is identical to the
// undisturbed run's, and no worker was restarted: the coordinator that
// takes over holds every cut, uncommitted batch back for
// --batch-lease-grace (its default here), whether or not anything of it is
// stored yet, so that their workers reconnect and claim them.
func TestParallelHandOver(t *testing.T) {
	c := harness.Start(t, harness.Options{Coordinators: 2, BatchLeaseGrace: 30 * time.Second})
	calls := filepath.Join(t.TempDir(), "calls")
	worker := []string{c.Prog("worker"), "-calls", calls, "-load", "200ms"}
	ref := parPipeline{size: parBytes, seed: parSeed, cmd: upper}
	want, _ := ref.undisturbed(t, c)

	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, cmd: worker, spec: parSpec(names.ProcessWorker)}
	r := c.Run(p.nodes(c))
	first := c.OwnerOf(r, 0, 1)
	other := 1 - first
	awaitHolders(t, c, r, []int{first}, "before the moves")
	waitFor(t, convergeTimeout, "batches committed", func() bool { return committed(r, "par") > 0 })

	time.Sleep(4 * time.Second)
	requireParInFlight(t, r)
	c.SetMembersAll(other)
	awaitHolders(t, c, r, []int{other}, "after the first move")
	time.Sleep(4 * time.Second)
	requireParInFlight(t, r)
	c.SetMembersAll(0, 1)
	awaitHolders(t, c, r, []int{first}, "after the second move")

	require.NoError(t, r.Wait(waitTimeout(parBytes)))
	requireSameOutput(t, r, want)
	require.Equal(t, parReplicas, r.ReplicaStarts("par"), "a worker was restarted")
	for _, n := range []string{"gen", "cat"} {
		require.Equal(t, 1, r.Attempts(n), n)
	}
	n, repeated := callCounts(t, calls)
	t.Logf("model calls %d for %d records, %d records called more than once", n, parBytes/parLine, repeated)
	require.GreaterOrEqual(t, n, parBytes/parLine)
}

// TestParallelTwoOwners: two coordinators whose views disagree for 3 s, so
// that both believe they own the run, while a store gate delays the commit
// markers of the run's owner, coordinator 1, and gen is still writing
// through it. Replicas killed meanwhile come back to coordinator 0, which
// takes the run over from the store and hands out the batches held back by
// 1's stalled replicas once their grace lapses; both commit some of them.
// The views then converge on one of the two: on 0, which loaded its state
// fresh at the split (gen and cat move there, onto the logs 0 opened for
// par's input), or on 1, which kept its state through the split and missed
// 0's commits. Either way the output is identical to the undisturbed run's,
// every release names the committed execution, and the store refused at
// least one commit marker. After the views converge, cat's output is never
// frozen for longer than --batch-refresh plus 5 s: the owner reads the
// batches the other committed instead of waiting for replicas to work
// through them again.
func TestParallelTwoOwners(t *testing.T) {
	for _, tc := range []struct {
		name string
		on   int
	}{{"converge-on-taker", 0}, {"converge-on-holder", 1}} {
		t.Run(tc.name, func(t *testing.T) { runTwoOwners(t, tc.on) })
	}
}

func runTwoOwners(t *testing.T, convergeOn int) {
	c := harness.Start(t, harness.Options{Coordinators: 2, StoreGate: true, BatchLeaseGrace: time.Second})
	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, cmd: upper, spec: parSpec(names.ProcessBatch)}
	want, _ := p.undisturbed(t, c)

	var r *harness.Run
	for r == nil {
		r = c.Run(p.nodes(c))
		if c.OwnerOf(r, 0, 1) != 1 {
			r.Stop()
			r = nil
		}
	}
	awaitHolders(t, c, r, []int{1}, "before the split")
	waitFor(t, convergeTimeout, "batches committed", func() bool { return committed(r, "par") > 0 })
	requireParInFlight(t, r)

	commits := r.BatchesPrefix("par") + "commit/"
	held, release := c.DelayWritesN(1, commits)
	defer release()
	c.SetMembers(0, 0)
	time.Sleep(membersPickup)
	split := time.Now()
	for slot := range 2 {
		waitFor(t, convergeTimeout, fmt.Sprintf("par/r%d runs", slot), func() bool { return r.KillReplica("par", slot) })
	}
	awaitHolders(t, c, r, []int{0, 1}, "both coordinators hold the run")
	time.Sleep(time.Until(split.Add(3 * time.Second)))
	requireParInFlight(t, r)
	release()
	if convergeOn == 0 {
		c.SetMembers(1, 0)
	} else {
		c.SetMembers(0, 0, 1)
	}
	awaitHolders(t, c, r, []int{convergeOn}, "after the views converge")
	frozen := longestFreeze(r, "cat")

	require.NoError(t, r.Wait(waitTimeout(parBytes)))
	longest := <-frozen
	t.Logf("cat's output froze for at most %v after the views converged", longest)
	require.LessOrEqual(t, longest, batchRefresh+5*time.Second, "downstream output frozen")
	requireSameOutput(t, r, want)
	require.Equal(t, 1, r.Attempts("gen"), "gen was restarted")
	requireReleasesMatchCommits(t, c, r, "par", []string{"output"})
	refused := append(c.RefusedCreatesN(0), c.RefusedCreatesN(1)...)
	t.Logf("delayed commit markers of coordinator 1: %v; refused creates: %v", held(), refused)
	require.NotEmpty(t, held(), "coordinator 1 wrote no commit marker during the split")
	require.True(t, slices.ContainsFunc(refused, func(k string) bool { return strings.HasPrefix(k, commits) }),
		"no commit marker was refused")
}

// batchRefresh is the coordinators' --batch-refresh: the harness leaves it
// at its default.
const batchRefresh = 15 * time.Second

// longestFreeze samples the durable length of node's output port every
// 200 ms until r is done and then sends the longest time it stayed the
// same before it grew (from now to its first growth included).
func longestFreeze(r *harness.Run, node string) <-chan time.Duration {
	out := make(chan time.Duration, 1)
	go func() {
		var (
			last    uint64
			since   = time.Now()
			longest time.Duration
		)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
	sample:
		for {
			select {
			case <-r.Done():
				break sample
			case <-tick.C:
			}
			st, found, err := r.Status(node)
			if err != nil || !found || len(st.Ports) == 0 || st.Ports[0].Durable <= last {
				continue
			}
			last = st.Ports[0].Durable
			longest = max(longest, time.Since(since))
			since = time.Now()
		}
		out <- longest
	}()
	return out
}

// TestParallelExactlyOnce (done criterion 2): a step that is not
// deterministic (stamp appends a random value to every line, and a token
// of its process), with replicas and the coordinator killed: every input
// line appears in the output exactly once, in input order, whatever its
// stamp, and the lines of one released batch all come from one process, so
// output of two executions is never mixed in a batch.
func TestParallelExactlyOnce(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, cmd: []string{c.Prog("stamp")}, spec: parSpec(names.ProcessBatch)}
	rng := chaosRNG(t)
	r := c.Run(p.nodes(c))
	d := disturb(t, r, c, rng, "par", parReplicas, disturbance{replicaKills: 8, coordinatorKills: 2, window: parWindow})
	require.NoError(t, r.Wait(waitTimeout(parBytes)), "kills %+v", d)
	require.Equal(t, 8, d.replicaKills)
	require.Equal(t, 2, d.coordinatorKills)
	requireBusyKills(t, d)

	in := genOutput(t, c, parBytes, parSeed)
	out := r.Stream("par", "output")
	requireStampedOnce(t, in, out)
	requireOneProcessPerBatch(t, c, r, out)
	require.Equal(t, r.StreamDigest("par", "output"), r.StreamDigest("cat", "output"), "cat copies par")
	requireReleasesMatchCommits(t, c, r, "par", []string{"output"})
	requireStraddlingCut(t, c, r, "par")
	require.Greater(t, r.ReplicaStarts("par"), parReplicas)
}

// stampSuffix is what stamp appends to a line: a tab and 8 hex digits of
// the line, a tab and 8 hex digits of the process.
var stampSuffix = regexp.MustCompile(`^\t[0-9a-f]{8}\t([0-9a-f]{8})$`)

// stampLen is the length of stamp's suffix.
const stampLen = 18

// requireStampedOnce fails unless out is in with every line stamped once:
// line i of out is line i of in followed by stamp's suffix.
func requireStampedOnce(t *testing.T, in, out []byte) {
	t.Helper()
	lines := 0
	for len(in) > 0 {
		nl := bytes.IndexByte(in, '\n')
		require.GreaterOrEqual(t, nl, 0, "gen ends in a partial line")
		want := in[:nl]
		onl := bytes.IndexByte(out, '\n')
		if onl < 0 || !bytes.HasPrefix(out[:onl], want) || !stampSuffix.Match(out[len(want):onl]) {
			got := out[:min(len(out), 80)]
			if onl >= 0 {
				got = out[:onl]
			}
			t.Fatalf("output line %d is %q, want %q followed by stamps", lines+1, got, want)
		}
		in, out = in[nl+1:], out[onl+1:]
		lines++
	}
	require.Empty(t, out, "output beyond the %d input lines", lines)
	t.Logf("%d input lines, each exactly once", lines)
}

// requireOneProcessPerBatch fails unless the lines of every batch released
// in out (par's output, placed by its release records) carry one process
// token of stamp.
func requireOneProcessPerBatch(t *testing.T, c *harness.Cluster, r *harness.Run, out []byte) {
	t.Helper()
	ctx := context.Background()
	objs, err := c.Store().List(ctx, batch.ReleasedPrefix(r.BatchKey("par"), "output"))
	require.NoError(t, err)
	batches := 0
	for _, o := range objs {
		outStart, inStart, ok := batch.ParseReleaseKey(o.Key)
		require.True(t, ok, o.Key)
		data, _, err := c.Store().Get(ctx, o.Key)
		require.NoError(t, err)
		var rec struct {
			Bytes uint64 `json:"bytes"`
		}
		require.NoError(t, json.Unmarshal(data, &rec), o.Key)
		if rec.Bytes == 0 {
			continue
		}
		require.LessOrEqual(t, outStart+rec.Bytes, uint64(len(out)), o.Key)
		tokens := map[string]bool{}
		for line := range bytes.Lines(out[outStart : outStart+rec.Bytes]) {
			body := bytes.TrimSuffix(line, []byte("\n"))
			require.GreaterOrEqual(t, len(body), stampLen, "batch %d: line %q", inStart, line)
			m := stampSuffix.FindSubmatch(body[len(body)-stampLen:])
			require.NotNil(t, m, "batch %d: line %q", inStart, line)
			tokens[string(m[1])] = true
		}
		require.Len(t, tokens, 1, "batch %d holds lines of %d processes", inStart, len(tokens))
		batches++
	}
	t.Logf("%d released batches, each written by one process", batches)
	require.Positive(t, batches)
}

// TestParallelRouter (done criterion 7): a router as a parallel node splits
// records across three ports, with replicas and the coordinator killed:
// per port, the lines are exactly those the rule sends there, in input
// order; so no line is on two ports and none is missing.
func TestParallelRouter(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	p := parPipeline{size: parBytes, seed: parSeed, pace: parPace, ports: routePorts, spec: parSpec(names.ProcessBatch),
		cmd: []string{c.Prog("ctl"), "route=a-h:eu,i-r:us,s-z:error"}}
	rng := chaosRNG(t)
	r := c.Run(p.nodes(c))
	d := disturb(t, r, c, rng, "par", parReplicas, disturbance{replicaKills: 8, coordinatorKills: 2, window: parWindow})
	require.NoError(t, r.Wait(waitTimeout(parBytes)), "kills %+v", d)
	require.Equal(t, 8, d.replicaKills)
	require.Equal(t, 2, d.coordinatorKills)
	requireBusyKills(t, d)
	requireStraddlingCut(t, c, r, "par")

	in := genOutput(t, c, parBytes, parSeed)
	want := map[string][]byte{}
	for line := range bytes.Lines(in) {
		port := "error"
		switch {
		case line[0] <= 'h':
			port = "eu"
		case line[0] <= 'r':
			port = "us"
		}
		want[port] = append(want[port], line...)
	}
	var total int
	for _, port := range routePorts {
		got := r.Stream("par", port)
		requireSameBytes(t, want[port], got, "port "+port)
		require.True(t, r.Sealed("par", port), port)
		total += len(got)
	}
	require.Equal(t, len(in), total)
	requireReleasesMatchCommits(t, c, r, "par", routePorts)
}

// poisonLine returns the line of gen's output (size bytes, seed) that
// begins at or after off, without its LF, and its offset.
func poisonLine(t *testing.T, c *harness.Cluster, size int64, seed int, off int) (string, uint64) {
	t.Helper()
	in := genOutput(t, c, size, seed)
	start := off + (parLine-off%parLine)%parLine
	return string(in[start : start+parLine-1]), uint64(start)
}

// failedBatchMessage matches the harness's failure for a batch that failed
// too often, capturing its input offset and failure count.
var failedBatchMessage = regexp.MustCompile(`node par: the batch at input offset (\d+) failed (\d+) times, more than (\d+); last error: (".*")$`)

// requirePoisonedBatch checks a run with maxRestarts that failed on the
// batch holding the line at lineOff: the failure names that batch's input
// offset and exactly maxRestarts+1 failures, the node's maxFailures, at
// which the coordinator stopped leasing the node; its failure records
// confirm the number, and other batches after it were committed meanwhile.
// It returns the quoted last error.
func requirePoisonedBatch(t *testing.T, c *harness.Cluster, r *harness.Run, err error, lineOff uint64, maxRestarts int) string {
	t.Helper()
	require.Error(t, err)
	t.Logf("run failed: %v", err)
	m := failedBatchMessage.FindStringSubmatch(err.Error())
	require.NotNil(t, m, "unexpected failure: %v", err)
	start, _ := strconv.ParseUint(m[1], 10, 64)
	failures, _ := strconv.Atoi(m[2])
	require.Equal(t, strconv.Itoa(maxRestarts), m[3])
	require.Equal(t, maxRestarts+1, failures, "failures when the run failed")

	st, lerr := batch.Load(context.Background(), c.Store(), r.BatchKey("par"))
	require.NoError(t, lerr)
	i := slices.IndexFunc(st.Cuts, func(b batch.Range) bool { return b.Start <= lineOff && lineOff < b.End })
	require.GreaterOrEqual(t, i, 0, "no cut holds the poisonous line")
	require.Equal(t, st.Cuts[i].Start, start, "the failure names the batch holding the poisonous line, %v", st.Cuts[i])
	require.False(t, st.Committed[start], "the poisoned batch was committed")
	require.Len(t, st.Failures[start], maxRestarts+1, "failure records")
	later := 0
	for s := range st.Committed {
		if s > start {
			later++
		}
	}
	t.Logf("poisoned batch %v: %d failure records; %d batches committed, %d of them after it",
		st.Cuts[i], len(st.Failures[start]), len(st.Committed), later)
	require.Positive(t, later, "no batch after the poisoned one was committed")
	return m[4]
}

// TestParallelPoisonBatch (done criterion 5; operations readiness, done
// criterion 9): a step that exits 1 on one record fails the run after
// exactly maxRestarts+1 failures of that batch, with 4 replicas and
// maxRestarts 2, 20 runs in a row, with a message naming the batch's input
// offset and quoting the last error, while other batches were committed.
func TestParallelPoisonBatch(t *testing.T) {
	const maxRestarts = 2
	c := harness.Start(t, harness.Options{MaxRestarts: harness.Restarts(maxRestarts)})
	line, off := poisonLine(t, c, parSmall, parSeed, 3<<20+1000)
	p := parPipeline{size: parSmall, seed: parSeed, cmd: []string{c.Prog("poison"), "-line", line},
		spec: parSpec(names.ProcessBatch), noSink: true}
	require.Equal(t, 4, parReplicas)
	for i := range 20 {
		r := c.Run(p.nodes(c))
		msg := requirePoisonedBatch(t, c, r, r.Wait(5*time.Minute), off, maxRestarts)
		require.Contains(t, msg, "poison: "+line, "run %d: the last error quotes the step's stderr", i)
	}
}

// TestWorkerNeverReadyFailsTheNode (operations readiness, done criterion 9,
// second half): 4 replicas of a worker that exits 3 before it is ready, on
// a node that declares announcesReady, with maxRestarts 2: every replica
// exits 93, the harness (as the operator) reports each with start set and
// counts it against the node, and the run fails through the node's counter
// with the node's message; no batch has a failure record. The same when
// every GIVE_BACK is lost on the way: the report of the pod's end releases
// the batch all the same.
func TestWorkerNeverReadyFailsTheNode(t *testing.T) {
	const maxRestarts = 2
	for name, drop := range map[string][]wire.Type{"give-back delivered": nil, "give-back dropped": {wire.TGiveBack}} {
		t.Run(name, func(t *testing.T) {
			c := harness.Start(t, harness.Options{MaxRestarts: harness.Restarts(maxRestarts), DropShimFrames: drop})
			calls := filepath.Join(t.TempDir(), "calls")
			p := parPipeline{size: parSmall, seed: parSeed, spec: parSpec(names.ProcessWorker), noSink: true, announcesReady: true,
				cmd: []string{c.Prog("worker"), "-calls", calls, "-load", "200ms", "-fail-before-ready", "3"}}
			r := c.Run(p.nodes(c))
			err := r.Wait(5 * time.Minute)
			require.Error(t, err)
			t.Logf("run failed: %v", err)
			require.Contains(t, err.Error(), fmt.Sprintf("node par gave up after %d failures", maxRestarts+1))
			ended := 0
			for slot := range parReplicas {
				if code, exited := r.ReplicaExit("par", slot); exited {
					ended++
					require.Equal(t, 93, code, "slot %d: a worker that failed before it was ready", slot)
				}
			}
			require.GreaterOrEqual(t, ended, maxRestarts+1)
			for _, k := range c.BatchObjects(r, "par") {
				require.NotContains(t, k, "batches/fail/", "a batch was charged")
			}
			if drop != nil {
				require.Positive(t, c.DroppedShimFrames(), "GIVE_BACK frames were dropped")
			}
			b, err := os.ReadFile(calls)
			if !os.IsNotExist(err) {
				require.NoError(t, err)
			}
			require.Empty(t, b, "no record reached a model")
		})
	}
}

// TestParallelHang (done criterion 5): a step that hangs on one record,
// with batchTimeout 2 s, fails the same way.
func TestParallelHang(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	line, off := poisonLine(t, c, parSmall, parSeed, 3<<20+1000)
	spec := parSpec(names.ProcessBatch)
	spec.BatchTimeout = 2 * time.Second
	p := parPipeline{size: parSmall, seed: parSeed, cmd: []string{c.Prog("poison"), "-hang", "-line", line}, spec: spec, noSink: true}
	r := c.Run(p.nodes(c))
	msg := requirePoisonedBatch(t, c, r, r.Wait(5*time.Minute), off, harness.DefaultMaxRestarts)
	t.Logf("last error %s", msg)
}

// TestParallelStop (done criterion 6): a busy worker replica told to stop
// finishes its batch within RUNNEL_DRAIN_SECONDS and exits ExitTerminated;
// no record is processed twice, none is missed, and the run finishes on the
// remaining replicas.
func TestParallelStop(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	const size = (4 << 20) / parLine * parLine
	calls := filepath.Join(t.TempDir(), "calls")
	p := parPipeline{size: size, seed: parSeed, spec: parSpec(names.ProcessWorker),
		cmd: []string{c.Prog("worker"), "-calls", calls, "-per-record", "300us"},
		env: []string{names.EnvDrainSeconds + "=30"}}
	want := pipeDigest(t, p.gen(c), upper)
	r := c.Run(p.nodes(c))
	waitFor(t, time.Minute, "slot 0 holds a batch after a commit", func() bool {
		st, found, err := r.Status("par")
		return err == nil && found && st.Parallel != nil && st.Parallel.Committed > 0 && slices.Contains(st.Parallel.Busy, 0)
	})
	require.True(t, r.StopReplica("par", 0))
	stopped := time.Now()
	waitFor(t, time.Minute, "slot 0 ends", func() bool { return !r.ReplicaRunning("par", 0) })
	t.Logf("slot 0 ended %v after the stop", time.Since(stopped).Round(time.Millisecond))
	code, exited := r.ReplicaExit("par", 0)
	require.True(t, exited)
	require.Equal(t, 91, code, "the stopped replica's exit")

	require.NoError(t, r.Wait(5*time.Minute))
	requireSameOutput(t, r, want)
	require.Equal(t, parReplicas, r.ReplicaStarts("par"), "a replica was restarted")
	n, repeated := callCounts(t, calls)
	require.Zero(t, repeated, "records processed twice")
	require.Equal(t, size/parLine, n, "model calls")
}

// TestParallelCleanup (done criterion 8): after a run whose replicas were
// killed while their batches had output, the coordinator deletes every part
// of an execution that did not win: once cleanup has caught up, every part
// under batches/out/ belongs to the execution its batch's commit marker
// names, and every cut has a commit marker.
func TestParallelCleanup(t *testing.T) {
	// Parts are written once their oldest byte is --segment-age old, here
	// 100 ms; the sleep after tr keeps a batch's output durable while its
	// process still runs, so that a kill leaves parts of an execution
	// behind.
	c := harness.Start(t, harness.Options{Segment: stream.Options{SegmentAge: 100 * time.Millisecond}})
	const size = (16 << 20) / parLine * parLine
	p := parPipeline{size: size, seed: parSeed, pace: 10 * time.Second, spec: parSpec(names.ProcessBatch),
		cmd: []string{"sh", "-c", "tr a-z A-Z && sleep 0.5"}}
	rng := chaosRNG(t)
	r := c.Run(p.nodes(c))
	seen := sampleExecutions(c, r)
	d := disturb(t, r, c, rng, "par", parReplicas, disturbance{replicaKills: 6, window: 8 * time.Second})
	require.NoError(t, r.Wait(5*time.Minute), "kills %+v", d)
	executions := seen()
	require.Equal(t, pipeDigest(t, p.gen(c), upper), r.StreamDigest("par", "output"))
	t.Logf("right after the run: %d parts of executions that did not win", len(foreignParts(t, c, r)))
	// Evidence that there was something to clean up: executions seen with
	// parts during the run that did not win their batch.
	losers := 0
	for start, execs := range executions {
		w, err := batch.LoadCommit(context.Background(), c.Store(), r.BatchKey("par"), start)
		require.NoError(t, err)
		require.NotNil(t, w, "batch %d has parts but no commit marker", start)
		for e := range execs {
			if e != w.Execution {
				losers++
			}
		}
	}
	t.Logf("executions seen with parts during the run that did not win: %d", losers)
	require.Positive(t, losers, "no killed execution left parts behind; the scenario did not exercise cleanup")

	deadline := time.Now().Add(time.Minute)
	for {
		foreign := foreignParts(t, c, r)
		if len(foreign) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("parts of executions that did not win remain after a minute: %v", foreign)
		}
		time.Sleep(200 * time.Millisecond)
	}
	st, err := batch.Load(context.Background(), c.Store(), r.BatchKey("par"))
	require.NoError(t, err)
	require.NotEmpty(t, st.Cuts)
	for _, cut := range st.Cuts {
		require.True(t, st.Committed[cut.Start], "batch %v has no commit marker", cut)
	}
	require.Empty(t, st.Started, "uncommitted batches with parts")
	require.Empty(t, st.Losers)
}

// foreignParts returns the part keys under r's par batches/out/ whose
// execution is not the one its batch's commit marker names (or whose batch
// has no commit marker).
func foreignParts(t *testing.T, c *harness.Cluster, r *harness.Run) []string {
	t.Helper()
	out := r.BatchesPrefix("par") + "out/"
	winners := map[uint64]*batch.Commit{}
	var foreign []string
	parts := 0
	for _, k := range c.BatchObjects(r, "par") {
		if !strings.HasPrefix(k, out) {
			continue
		}
		parts++
		start, e, ok := partOf(out, k)
		require.True(t, ok, "malformed part key %s", k)
		w, seen := winners[start]
		if !seen {
			var err error
			w, err = batch.LoadCommit(context.Background(), c.Store(), r.BatchKey("par"), start)
			require.NoError(t, err)
			winners[start] = w
		}
		if w == nil || w.Execution != e {
			foreign = append(foreign, k)
		}
	}
	require.Positive(t, parts, "no parts at all")
	return foreign
}

// partOf parses a part key under out (a batches/out/ prefix):
// <start>/<execution>/<port>/<seq>.part.
func partOf(out, key string) (start uint64, e batch.Execution, ok bool) {
	rel, ok := strings.CutPrefix(key, out)
	f := strings.Split(rel, "/")
	if !ok || len(f) != 4 {
		return 0, e, false
	}
	start, err := strconv.ParseUint(f[0], 10, 64)
	if err != nil {
		return 0, e, false
	}
	e, ok = batch.ParseExecution(f[1])
	return start, e, ok
}

// sampleExecutions lists r's par parts every 100 ms until the returned
// function is called, which returns every execution seen with parts, by
// batch start. Listing errors are skipped: the samples are evidence, not
// the assertion.
func sampleExecutions(c *harness.Cluster, r *harness.Run) func() map[uint64]map[batch.Execution]bool {
	out := r.BatchesPrefix("par") + "out/"
	seen := map[uint64]map[batch.Execution]bool{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			objs, err := c.Store().List(context.Background(), out)
			for _, o := range objs {
				if start, e, ok := partOf(out, o.Key); ok && err == nil {
					if seen[start] == nil {
						seen[start] = map[batch.Execution]bool{}
					}
					seen[start][e] = true
				}
			}
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	return func() map[uint64]map[batch.Execution]bool {
		close(stop)
		<-done
		return seen
	}
}

// TestParallelDownstreamModes: a parallel node feeds a replay node, killed
// once while it reads, and a checkpoint node; both finish with the
// parallel node's output.
func TestParallelDownstreamModes(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	const size = (16 << 20) / parLine * parLine
	p := parPipeline{size: size, seed: parSeed, pace: 8 * time.Second, cmd: upper, spec: parSpec(names.ProcessBatch), noSink: true}
	nodes := append(p.nodes(c),
		harness.Node{ID: "rep", Cmd: []string{"cat"}, Mode: stream.ModeReplay, Input: edge("par")},
		harness.Node{ID: "ck", Cmd: []string{c.Prog("ctl"), "ckpt-every=5000"}, Mode: stream.ModeCheckpoint, Input: edge("par")})
	want := pipeDigest(t, p.gen(c), upper)
	r := c.Run(nodes)
	waitFor(t, time.Minute, "rep reads", func() bool {
		st, found, err := r.Status("rep")
		return err == nil && found && st.InputPosition > 0
	})
	require.False(t, r.NodeDone("par"), "par finished before the kill")
	require.True(t, r.Kill("rep"))
	require.NoError(t, r.Wait(5*time.Minute))
	require.Equal(t, want, r.StreamDigest("par", "output"), "par")
	require.Equal(t, want, r.StreamDigest("rep", "output"), "rep")
	require.Equal(t, want, r.StreamDigest("ck", "output"), "ck")
	require.Equal(t, 2, r.Attempts("rep"))
	require.Equal(t, 1, r.Attempts("ck"))
}

// requireReleasesMatchCommits fails unless every release record of node's
// ports names the execution that its batch's commit marker names: what was
// released is the output that won, and nothing else.
func requireReleasesMatchCommits(t *testing.T, c *harness.Cluster, r *harness.Run, node string, ports []string) {
	t.Helper()
	ctx := context.Background()
	k := r.BatchKey(node)
	records := 0
	for _, port := range ports {
		objs, err := c.Store().List(ctx, batch.ReleasedPrefix(k, port))
		require.NoError(t, err)
		for _, o := range objs {
			_, inStart, ok := batch.ParseReleaseKey(o.Key)
			require.True(t, ok, o.Key)
			data, _, err := c.Store().Get(ctx, o.Key)
			require.NoError(t, err)
			var rec struct {
				Execution batch.Execution `json:"execution"`
			}
			require.NoError(t, json.Unmarshal(data, &rec), o.Key)
			w, err := batch.LoadCommit(ctx, c.Store(), k, inStart)
			require.NoError(t, err)
			require.NotNil(t, w, "batch %d released without a commit marker", inStart)
			require.Equal(t, w.Execution, rec.Execution, "batch %d: released execution is not the committed one", inStart)
			records++
		}
	}
	require.Positive(t, records, "no release records")
}

// genCmd is gen writing size bytes of lines of parLine bytes from seed.
func genCmd(c *harness.Cluster, size int64, seed int) []string {
	return []string{c.Prog("gen"), "-bytes", strconv.FormatInt(size, 10), "-seed", strconv.Itoa(seed)}
}

// genOutput is what gen writes for size and seed, with lines of parLine.
func genOutput(t *testing.T, c *harness.Cluster, size int64, seed int) []byte {
	t.Helper()
	in, err := exec.Command(c.Prog("gen"), "-bytes", strconv.FormatInt(size, 10), "-seed", strconv.Itoa(seed),
		"-line", strconv.Itoa(parLine)).Output()
	require.NoError(t, err)
	return in
}

// requireStraddlingCut fails unless a cut of node starts inside a record:
// at an offset that is not a multiple of parLine, so that the record that
// begins in one batch ends in the next.
func requireStraddlingCut(t *testing.T, c *harness.Cluster, r *harness.Run, node string) {
	t.Helper()
	st, err := batch.Load(context.Background(), c.Store(), r.BatchKey(node))
	require.NoError(t, err)
	straddling := 0
	for _, cut := range st.Cuts {
		if cut.Start%parLine != 0 {
			straddling++
		}
	}
	t.Logf("%d of %d cuts start inside a record", straddling, len(st.Cuts))
	require.Positive(t, straddling, "no record straddles a cut")
}

// committed is the number of par's committed batches the coordinator
// reports, 0 while unknown.
func committed(r *harness.Run, node string) int64 {
	st, found, err := r.Status(node)
	if err != nil || !found || st.Parallel == nil {
		return 0
	}
	return st.Parallel.Committed
}

// requireParInFlight fails unless gen still writes and par is not done.
func requireParInFlight(t *testing.T, r *harness.Run) {
	t.Helper()
	require.False(t, r.NodeDone("gen"), "gen finished too early")
	require.False(t, r.NodeDone("par"), "par finished too early")
}

// callCounts reads a worker's calls file: the records called, and how many
// distinct records were called more than once.
func callCounts(t *testing.T, path string) (calls, repeated int) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	seen := map[string]int{}
	for line := range bytes.Lines(data) {
		calls++
		seen[string(line)]++
		if seen[string(line)] == 2 {
			repeated++
		}
	}
	return calls, repeated
}
