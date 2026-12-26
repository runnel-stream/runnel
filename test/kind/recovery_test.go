//go:build kind

package kind

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/test/harness"
)

const out = pipeline.DefaultPort

// TestCountedFailuresFailRun: a node that always exits 3 with
// maxRestarts 2 runs three times and fails the run, which names it; no pod
// of the run is left running.
func TestCountedFailuresFailRun(t *testing.T) {
	ns := newNamespace(t)
	run := startRun(t, ns, "fails", v1.PipelineSpec{Nodes: []v1.Node{
		source("fail", busybox, v1.RecoveryReplay, "sh", "-c", "exit 3"),
	}}, "", restarts(2))
	r := waitFinished(t, run, 3*time.Minute)
	requirePhase(t, v1.RunFailed, r)
	require.Contains(t, r.Status.Message, `node "fail"`)
	require.Equal(t, 3, attempt(r, "fail"))
	n := nodeOf(r, "fail")
	require.NotNil(t, n.LastFailure)
	require.Equal(t, int32(3), n.LastFailure.ExitCode)
	require.True(t, n.LastFailure.Counted)

	waitNoPodRunning(t, run, time.Minute)
	// The operator keeps three finished pods per node by default.
	var attempts []int
	for _, p := range nodePods(t, run, "fail") {
		attempts = append(attempts, podAttempt(&p))
	}
	slices.Sort(attempts)
	require.Equal(t, []int{1, 2, 3}, attempts)
}

// TestUncountedDeletions: with maxRestarts 1, the pod of a slow source is
// deleted five times. Deletions do not count, so the run still succeeds
// and the source's stream is complete.
func TestUncountedDeletions(t *testing.T) {
	const lines = 1000
	ns := newNamespace(t)
	run := startRun(t, ns, "deletions", chain(nil,
		source("tick", testprogs, v1.RecoveryReplay,
			"ticker", "-interval", "20ms", "-count", strconv.Itoa(lines), "-checkpoints=false"),
		sink("cat", testprogs, v1.RecoveryReplay, "cat"),
	), "", restarts(1))
	for i := 1; i <= 5; i++ {
		pod := waitLivePod(t, run, "tick", i, 2*time.Minute)
		time.Sleep(2 * time.Second)
		deletePod(t, ns, pod.Name, false)
		t.Logf("deleted %s (attempt %d)", pod.Name, i)
	}
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)
	require.Equal(t, 6, attempt(r, "tick"))

	for _, node := range []string{"tick", "cat"} {
		n, err := Consecutive(streamBytes(t, run, node, out))
		require.NoError(t, err, "%s's stream", node)
		require.Equal(t, lines, n, "%s's lines", node)
	}
}

// TestNonDeterministicReplay (done-criterion 3): a source with random
// output in replay mode loses its pod after it released output. Its
// replacement writes different bytes, so the run fails, saying why.
func TestNonDeterministicReplay(t *testing.T) {
	ns := newNamespace(t)
	run := startRun(t, ns, "nondet", chain(nil,
		// -seed 0 seeds from the clock; 4 GiB never finishes before the kill.
		source("gen", testprogs, v1.RecoveryReplay, "gen", "-bytes", strconv.FormatInt(4<<30, 10), "-seed", "0"),
		sink("cat", testprogs, v1.RecoveryReplay, "cat"),
	), "", nil)
	pod := waitLivePod(t, run, "gen", 1, 2*time.Minute)
	deadline := time.Now().Add(2 * time.Minute)
	for streamLen(t, run, "gen", out) < 1<<20 {
		require.True(t, time.Now().Before(deadline), "gen stored less than 1 MiB within 2 minutes")
		time.Sleep(200 * time.Millisecond)
	}
	deletePod(t, ns, pod.Name, true)
	r := waitFinished(t, run, 3*time.Minute)
	requirePhase(t, v1.RunFailed, r)
	require.Contains(t, r.Status.Message, "non-deterministic")
	require.Equal(t, 2, attempt(r, "gen"))
	waitNoPodRunning(t, run, time.Minute)
}

// endlessTicker is a checkpointing source writing one line per 200 ms
// forever, feeding cat.
func endlessTicker(graceful bool) v1.PipelineSpec {
	cmd := []string{"ticker", "-interval", "200ms", "-count", "0"}
	if graceful {
		cmd = append(cmd, "-graceful")
	}
	return chain(nil,
		source("tick", testprogs, v1.RecoveryCheckpoint, cmd...),
		sink("cat", testprogs, v1.RecoveryReplay, "cat"),
	)
}

// requireTickerStreams checks an endless ticker run after it ended: the
// ticker's released lines (upTo bytes, read from status before the end)
// are consecutive from 0 without gap or duplicate, at least minLines of
// them, and cat's stream is consecutive and a prefix of the ticker's.
func requireTickerStreams(t *testing.T, run *v1.Run, upTo int64, minLines int) {
	t.Helper()
	tick := streamBytes(t, run, "tick", out)
	require.GreaterOrEqual(t, int64(len(tick)), upTo)
	n, err := Consecutive(tick[:upTo])
	require.NoError(t, err, "the ticker's released stream")
	require.GreaterOrEqual(t, n, minLines, "released lines")
	got := WholeLines(streamBytes(t, run, "cat", out))
	_, err = Consecutive(got)
	require.NoError(t, err, "cat's stream")
	require.True(t, bytes.HasPrefix(tick, got), "cat's stream is not a prefix of the ticker's")
	t.Logf("%d lines released, %d consumed", n, bytes.Count(got, []byte("\n")))
}

// waitAttemptProgress waits until the ticker runs attempt want, has
// stored a checkpoint, and status shows more released than when the
// attempt was first seen running.
func waitAttemptProgress(t *testing.T, run *v1.Run, want int) *v1.Run {
	t.Helper()
	waitLivePod(t, run, "tick", want, 2*time.Minute)
	from := released(getRun(t, run), "tick")
	return waitRun(t, run, time.Minute, fmt.Sprintf("attempt %d's checkpoints in status", want), func(r *v1.Run) bool {
		return attempt(r, "tick") == want && nodeOf(r, "tick").LastCheckpoint != nil && released(r, "tick") > from
	})
}

// cancelAndWait cancels run and waits until it is Cancelled and its pods
// have stopped.
func cancelAndWait(t *testing.T, run *v1.Run) {
	t.Helper()
	cancel(t, run)
	r := waitFinished(t, run, 2*time.Minute)
	requirePhase(t, v1.RunCancelled, r)
	waitNoPodRunning(t, run, 2*time.Minute)
}

// TestEndlessCheckpointResume (done-criterion 5, cluster form): an endless
// checkpointing ticker loses its pod twice. Each replacement resumes from
// the last checkpoint: the released lines are consecutive with no gap or
// duplicate. The run is then cancelled.
func TestEndlessCheckpointResume(t *testing.T) {
	ns := newNamespace(t)
	run := startRun(t, ns, "endless", endlessTicker(false), "", nil)
	for i := 1; i <= 2; i++ {
		pod := waitLivePod(t, run, "tick", i, 2*time.Minute)
		time.Sleep(3 * time.Second)
		deletePod(t, ns, pod.Name, true)
		t.Logf("killed %s (attempt %d)", pod.Name, i)
	}
	r := waitAttemptProgress(t, run, 3)
	require.Equal(t, 3, attempt(r, "tick"))
	upTo := released(r, "tick")
	cancelAndWait(t, run)
	requireTickerStreams(t, run, upTo, 20)
}

// TestStoppedPodIsReplaced: the pod of an endless checkpointing source
// whose program exits 0 on SIGTERM is deleted gracefully twice. Neither
// stop ends its stream: the run stays Running, each stop is replaced, the
// stream is not sealed, and the lines are consecutive. Then cancel.
func TestStoppedPodIsReplaced(t *testing.T) {
	ns := newNamespace(t)
	run := startRun(t, ns, "stopped", endlessTicker(true), "", nil)
	for i := 1; i <= 2; i++ {
		pod := waitLivePod(t, run, "tick", i, 2*time.Minute)
		time.Sleep(3 * time.Second)
		deletePod(t, ns, pod.Name, false)
		t.Logf("stopped %s (attempt %d)", pod.Name, i)
	}
	r := waitAttemptProgress(t, run, 3)
	requirePhase(t, v1.RunRunning, r)
	n := nodeOf(r, "tick")
	require.Equal(t, v1.NodeRunning, n.Phase)
	require.Equal(t, 3, attempt(r, "tick"))
	require.False(t, portOf(r, "tick", out).Sealed, "status shows the ticker's port sealed")
	require.False(t, sealed(t, run, "tick", out), "the ticker's stream is sealed")
	upTo := released(r, "tick")
	cancelAndWait(t, run)
	requireTickerStreams(t, run, upTo, 20)
}

// TestOperatorRestart: the operator's pod is deleted while a run is in
// flight. The new operator carries on: the run succeeds and no node was
// restarted.
func TestOperatorRestart(t *testing.T) {
	size := sizeFromEnv(t)
	ns := newNamespace(t)
	nodes := []string{"gen", "tr", "cat"}
	run := startRun(t, ns, "operator", replaySpec(size, 21), "", nil)
	waitRun(t, run, 2*time.Minute, "every node to run", func(r *v1.Run) bool {
		for _, n := range nodes {
			if livePod(t, r, n) == nil {
				return false
			}
		}
		return true
	})
	op := systemPod(t, operatorApp)
	require.NotNil(t, op, "no ready operator pod")
	deletePod(t, names.SystemNamespace, op.Name, false)
	if r := getRun(t, run); terminal(r) {
		t.Fatalf("the run finished before the operator was deleted; raise %s (now %d): %s", envKindBytes, size, summary(r))
	}
	t.Logf("deleted operator pod %s", op.Name)
	waitSystemPod(t, operatorApp, op.UID, 3*time.Minute)

	r := waitFinished(t, run, waitTimeout(size))
	requirePhase(t, v1.RunSucceeded, r)
	for _, n := range nodes {
		require.Equal(t, 1, attempt(r, n), "%s's attempt", n)
	}
	upper := bytes.ToUpper(streamBytes(t, run, "gen", out))
	require.Equal(t, uint64(size), uint64(len(upper)))
	want := harness.Digest{Len: uint64(len(upper)), SHA256: sha256.Sum256(upper)}
	require.Equal(t, want, streamDigest(t, run, "tr", out), "tr's stream")
	require.Equal(t, want, streamDigest(t, run, "cat", out), "cat's stream")
}

// Chaos.

// Environment overrides of the chaos test.
var envChaosSeed = names.EnvPrefix + "KIND_CHAOS_SEED" // pins the chaos RNG

const (
	chaosKills = 10
	// coordinatorTarget is the chaos target that kills a coordinator pod.
	coordinatorTarget = "coordinator"
	// settleTimeout bounds waiting, before a coordinator kill, for every
	// unfinished node to run its newest attempt in a live pod.
	settleTimeout = time.Minute
	// coordinatorQuiet is how long after the new coordinator is ready the
	// attempts are compared again.
	coordinatorQuiet = 5 * time.Second
)

// waitTimeout bounds a run of size bytes on kind: generous, as each replay
// restart re-reads its input from the start and a restarted gen writes
// again at its limited rate.
func waitTimeout(size int64) time.Duration {
	return 5*time.Minute + 4*genRunTime + time.Duration(size>>20)*500*time.Millisecond
}

// genRunTime is how long a gen takes to write its bytes in the tests that
// disturb a run in flight: without a limit a fast machine finishes the run
// before the first kill lands.
const genRunTime = 30 * time.Second

// genCmdOver is a gen that writes size bytes evenly over d, or as fast as
// it can when d is under a second. The bytes depend on size and seed only.
func genCmdOver(size int64, seed int, d time.Duration) []string {
	cmd := []string{"gen", "-bytes", strconv.FormatInt(size, 10), "-seed", strconv.Itoa(seed)}
	if d < time.Second {
		return cmd
	}
	rate := max(1, size/int64(d/time.Second))
	return append(cmd, "-rate", strconv.FormatInt(rate, 10))
}

// replaySpec is gen → tr → cat in replay mode. A small lag limit keeps gen
// running, and killable, while tr works.
func replaySpec(size int64, seed int) v1.PipelineSpec { return replaySpecOver(size, seed, genRunTime) }

// replaySpecOver is replaySpec with gen writing over d.
func replaySpecOver(size int64, seed int, d time.Duration) v1.PipelineSpec {
	return chain(map[string]string{"gen": "8Mi"},
		source("gen", testprogs, v1.RecoveryReplay, genCmdOver(size, seed, d)...),
		sink("tr", testprogs, v1.RecoveryReplay, "tr", "a-z", "A-Z"),
		sink("cat", testprogs, v1.RecoveryReplay, "cat"),
	)
}

// chaosCase is a pipeline whose streams must come out of a chaos run
// exactly as out of an undisturbed run.
type chaosCase struct {
	name string
	// specOver is the pipeline with its gen writing size bytes evenly over
	// d; the bytes depend on size and the case's seed only.
	specOver func(size int64, d time.Duration) v1.PipelineSpec
	nodes    []string // every node: compared and killed
}

// spec is the pipeline with its gen writing over genRunTime.
func (cc chaosCase) spec(size int64) v1.PipelineSpec { return cc.specOver(size, genRunTime) }

var chaosCases = []chaosCase{
	{name: "replay", specOver: func(size int64, d time.Duration) v1.PipelineSpec { return replaySpecOver(size, 11, d) }, nodes: []string{"gen", "tr", "cat"}},
	{name: "checkpoint", specOver: func(size int64, d time.Duration) v1.PipelineSpec {
		return chain(nil,
			source("gen", testprogs, v1.RecoveryReplay, genCmdOver(size, 12, d)...),
			sink("ctl", testprogs, v1.RecoveryCheckpoint, "ctl", "ckpt-every=5000"),
			sink("cat", testprogs, v1.RecoveryReplay, "cat"),
		)
	}, nodes: []string{"gen", "ctl", "cat"}},
	// A deterministic gen, so that its released stream can be compared
	// with the undisturbed run's; atomic mode releases only the output of
	// an attempt that finished.
	{name: "atomic", specOver: func(size int64, d time.Duration) v1.PipelineSpec {
		return chain(nil,
			source("gen", testprogs, v1.RecoveryAtomic, genCmdOver(size, 13, d)...),
			sink("cat", testprogs, v1.RecoveryReplay, "cat"),
		)
	}, nodes: []string{"gen", "cat"}},
}

// TestPodKillChaos: each pipeline runs undisturbed, then again while ten
// kills land at random among its node pods and a coordinator pod
// (--grace-period=0 --force). The disturbed run succeeds with streams
// equal to the undisturbed run's by length and SHA-256, at least one node
// was restarted, and no node pod was restarted because the coordinator
// pod died.
func TestPodKillChaos(t *testing.T) {
	size := sizeFromEnv(t)
	for _, cc := range chaosCases {
		t.Run(cc.name, func(t *testing.T) {
			ns := newNamespace(t)
			began := time.Now()
			ref := startRun(t, ns, "undisturbed", cc.spec(size), "", nil)
			r := waitFinished(t, ref, waitTimeout(size))
			requirePhase(t, v1.RunSucceeded, r)
			undisturbed := time.Since(began)
			t.Logf("undisturbed run: %v", undisturbed.Round(time.Millisecond))
			want := map[string]harness.Digest{}
			for _, n := range cc.nodes {
				want[n] = streamDigest(t, ref, n, out)
				require.NotZero(t, want[n].Len, "undisturbed %s's stream is empty", n)
			}
			require.Equal(t, uint64(size), want["gen"].Len)

			rng := chaosRNG(t)
			began = time.Now()
			run := startRun(t, ns, "chaos", cc.spec(size), "", nil)
			kills := chaos(t, run, rng, append(slices.Clone(cc.nodes), coordinatorTarget), max(undisturbed*8/10, 10*time.Second))
			r = waitFinished(t, run, waitTimeout(size))
			requirePhase(t, v1.RunSucceeded, r)
			t.Logf("chaos run: %v, kills %v", time.Since(began).Round(time.Millisecond), kills)

			restarted := false
			for _, n := range cc.nodes {
				require.Equal(t, want[n], streamDigest(t, run, n, out), "%s's stream after chaos", n)
				require.True(t, sealed(t, run, n, out), "%s's stream sealed", n)
				restarted = restarted || attempt(r, n) > 1
			}
			t.Logf("attempts %v", attemptsOf(r, cc.nodes))
			require.True(t, restarted, "no node was restarted")
			require.GreaterOrEqual(t, kills[coordinatorTarget], 1, "the coordinator was not killed")
		})
	}
}

// chaosRNG returns the chaos RNG, seeded from $RUNNEL_KIND_CHAOS_SEED or
// the clock; the seed is logged so that a failure can be reproduced.
func chaosRNG(t *testing.T) *rand.Rand {
	t.Helper()
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv(envChaosSeed); s != "" {
		var err error
		seed, err = strconv.ParseUint(s, 10, 64)
		require.NoError(t, err, envChaosSeed)
	}
	t.Logf("chaos seed %d (pin with %s=%d)", seed, envChaosSeed, seed)
	return rand.New(rand.NewPCG(seed, seed))
}

func attemptsOf(r *v1.Run, nodes []string) map[string]int {
	m := map[string]int{}
	for _, n := range nodes {
		m[n] = attempt(r, n)
	}
	return m
}

// chaos performs chaosKills kills at random instants within window from
// now, each on a random target: a node pod of run, or coordinatorTarget.
// Every target is hit once first, in random order, while it can be. A kill
// drawn for a node without a live pod is re-drawn. It returns early once
// the run has finished, and returns the kills per target.
func chaos(t *testing.T, run *v1.Run, rng *rand.Rand, targets []string, window time.Duration) map[string]int {
	t.Helper()
	start := time.Now()
	at := make([]time.Duration, chaosKills)
	for i := range at {
		at[i] = time.Duration(rng.Int64N(int64(window)))
	}
	slices.Sort(at)
	var pending []string // targets not hit yet, in random order
	for _, i := range rng.Perm(len(targets)) {
		pending = append(pending, targets[i])
	}
	kills := map[string]int{}
	for _, d := range at {
		time.Sleep(time.Until(start.Add(d)))
		for killed := false; !killed; {
			r := getRun(t, run)
			if terminal(r) {
				return kills
			}
			cands := slices.Clone(pending)
			if len(cands) == 0 {
				cands = []string{targets[rng.IntN(len(targets))]}
			}
			for _, tgt := range cands {
				if killTarget(t, run, r, tgt) {
					kills[tgt]++
					t.Logf("chaos: killed %s at %v", tgt, time.Since(start).Round(time.Millisecond))
					pending = slices.DeleteFunc(pending, func(s string) bool { return s == tgt })
					killed = true
					break
				}
				// A node that finished can no longer be hit.
				if n := nodeOf(r, tgt); n != nil && n.Phase == v1.NodeSucceeded {
					pending = slices.DeleteFunc(pending, func(s string) bool { return s == tgt })
				}
			}
			if !killed {
				time.Sleep(200 * time.Millisecond)
			}
		}
	}
	return kills
}

// killTarget kills one chaos target as r shows the run; false means the
// node had no live pod.
func killTarget(t *testing.T, run, r *v1.Run, target string) bool {
	t.Helper()
	if target == coordinatorTarget {
		killCoordinator(t, run)
		return true
	}
	pod := livePod(t, r, target)
	if pod == nil {
		return false
	}
	deletePod(t, run.Namespace, pod.Name, true)
	return true
}

// killCoordinator force-deletes a ready coordinator pod, chosen at random,
// and waits for its replacement. When the run was settled before (every
// unfinished node running its newest attempt in a live pod), no node's
// attempt may change until a while after the new coordinator is ready: a
// coordinator's death must not restart node pods.
func killCoordinator(t *testing.T, run *v1.Run) {
	t.Helper()
	before, settled := settledAttempts(t, run)
	if !settled {
		t.Logf("chaos: the run did not settle within %v; this coordinator kill does not check attempts", settleTimeout)
	}
	pod := systemPod(t, coordinatorApp)
	require.NotNil(t, pod, "no ready coordinator pod")
	deletePod(t, names.SystemNamespace, pod.Name, true)
	waitSystemPod(t, coordinatorApp, pod.UID, 5*time.Minute)
	time.Sleep(coordinatorQuiet)
	if settled {
		after := attemptsOf(getRun(t, run), mapKeys(before))
		require.Equal(t, before, after, "node attempts changed across a coordinator-only kill")
	}
}

// settledAttempts waits until every unfinished node of run runs its newest
// attempt in a live pod, and returns every node's attempt then.
func settledAttempts(t *testing.T, run *v1.Run) (map[string]int, bool) {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		r := getRun(t, run)
		ok := !terminal(r)
		attempts := map[string]int{}
		for _, n := range r.Status.Nodes {
			attempts[n.ID] = int(n.Attempt)
			if n.Phase != v1.NodeSucceeded && livePod(t, r, n.ID) == nil {
				ok = false
			}
		}
		if ok {
			return attempts, true
		}
		if terminal(r) || time.Now().After(deadline) {
			return attempts, false
		}
		time.Sleep(pollEvery)
	}
}

func mapKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
