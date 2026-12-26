package e2e

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// Environment overrides of the chaos tests.
var (
	envChaosSeed  = names.EnvPrefix + "CHAOS_SEED"  // pins the chaos RNG
	envChaosBytes = names.EnvPrefix + "CHAOS_BYTES" // data size of the default chaos tests
	envChaosLarge = names.EnvPrefix + "CHAOS_LARGE" // "1" runs TestChaosLarge
)

const (
	defaultChaosBytes = 256 << 20
	largeChaosBytes   = 2 << 30
	chaosBudget       = 12
	// coordinatorTarget is the chaos target that kills and restarts the
	// coordinator.
	coordinatorTarget = "coordinator"
)

// chaosRNG returns the chaos RNG, seeded from $RUNNEL_CHAOS_SEED or the
// clock; the seed is logged so that a failure can be reproduced.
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

// chaosPlan says where chaos strikes.
type chaosPlan struct {
	budget  int
	window  time.Duration
	targets []string
	// resumeNode, if set, is a checkpoint-mode node of which at least one
	// kill must land after it stored a checkpoint (its Released is above
	// 0), and whose next attempt must then be given checkpoint state.
	resumeNode string
	// resumeState matches the state resumeNode's next attempt must be
	// given; nil selects ctl's resumedState.
	resumeState *regexp.Regexp
	// minKills raises the kills a target gets first, in random order with
	// the others, from 1 to the given number, while it runs.
	minKills map[string]int
}

// chaosOutcome is what chaos did.
type chaosOutcome struct {
	kills map[string]int
	// resumed: after a kill of plan.resumeNode that landed after a
	// checkpoint, its next attempt was given non-empty state.
	resumed bool
}

// chaos performs exactly plan.budget kills at random instants within
// plan.window from now, each on a random target: a node of r, or
// coordinatorTarget, which kills the coordinator and starts a new one at
// once. Every target is hit at least once, or plan.minKills times (in
// random order, first), unless it has finished by then. A kill drawn for a node that is not running is
// re-drawn; a node that has finished is no longer drawn. plan.resumeNode
// is not killed until it has stored a checkpoint; after the first such
// kill chaos waits for its next attempt and checks the state it was given.
// It returns early once the run has finished. Call it from the test
// goroutine.
func chaos(t *testing.T, r *harness.Run, c *harness.Cluster, rng *rand.Rand, plan chaosPlan) chaosOutcome {
	t.Helper()
	start := time.Now()
	at := make([]time.Duration, plan.budget)
	for i := range at {
		at[i] = time.Duration(rng.Int64N(int64(plan.window)))
	}
	slices.Sort(at)
	live := slices.Clone(plan.targets)
	var draws []string // each target once, or minKills times
	for _, tgt := range plan.targets {
		for range max(1, plan.minKills[tgt]) {
			draws = append(draws, tgt)
		}
	}
	var pending []string // kills owed to targets, one entry per kill
	for _, i := range rng.Perm(len(draws)) {
		pending = append(pending, draws[i])
	}
	out := chaosOutcome{kills: map[string]int{}}
	// killable reports whether tgt may be killed now; it says nothing about
	// whether the node runs.
	killable := func(tgt string) bool {
		return tgt != plan.resumeNode || out.resumed || releasedTotal(r, tgt) > 0
	}
	for _, d := range at {
		select {
		case <-r.Done():
			return out
		case <-time.After(time.Until(start.Add(d))):
		}
		for killed := false; !killed; {
			// A copy: dropping a finished node below rewrites pending.
			cands := slices.Clone(pending)
			if len(cands) == 0 {
				cands = []string{live[rng.IntN(len(live))]}
			}
			for _, tgt := range cands {
				if !killable(tgt) {
					continue
				}
				resumeKill := tgt == plan.resumeNode && !out.resumed
				if killTarget(r, c, tgt) {
					out.kills[tgt]++
					t.Logf("chaos: killed %s at %v", tgt, time.Since(start).Round(time.Millisecond))
					if i := slices.Index(pending, tgt); i >= 0 {
						pending = slices.Delete(pending, i, i+1)
					}
					if resumeKill {
						want := plan.resumeState
						if want == nil {
							want = resumedState
						}
						out.resumed = awaitResumedState(t, r, tgt, want)
					}
					killed = true
					break
				}
				if r.NodeDone(tgt) {
					drop := func(s string) bool { return s == tgt }
					live, pending = slices.DeleteFunc(live, drop), slices.DeleteFunc(pending, drop)
				}
			}
			if killed {
				break
			}
			if len(live) == 0 {
				return out
			}
			select {
			case <-r.Done():
				return out
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	return out
}

// awaitResumedState is called right after node, a checkpoint-mode node
// with a stored checkpoint, was killed. It removes the state file the
// killed attempt was given and waits for the next attempt's shim to write
// one, reporting whether it matches want.
func awaitResumedState(t *testing.T, r *harness.Run, node string, want *regexp.Regexp) bool {
	t.Helper()
	path := r.StateFile(node)
	// The killed shim writes nothing more, and the next attempt starts
	// only after the restart backoff.
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		t.Logf("chaos: removing %s: %v", path, err)
		return false
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(path); err == nil {
			ok := want.Match(bytes.TrimSpace(data))
			t.Logf("chaos: %s's next attempt got state %s", node, bytes.TrimSpace(data))
			return ok
		}
		select {
		case <-r.Done():
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Logf("chaos: %s's next attempt got no state within 30s", node)
	return false
}

// resumedState is ctl's checkpoint state after at least one line.
var resumedState = regexp.MustCompile(`^\{"lines":[1-9][0-9]*\}$`)

// releasedTotal is the sum of Released over node's ports, 0 while unknown.
func releasedTotal(r *harness.Run, node string) uint64 {
	st, found, err := r.Status(node)
	if err != nil || !found {
		return 0
	}
	var n uint64
	for _, p := range st.Ports {
		n += p.Released
	}
	return n
}

// killTarget kills one chaos target; false means the node had no running
// attempt.
func killTarget(r *harness.Run, c *harness.Cluster, target string) bool {
	if target == coordinatorTarget {
		c.KillCoordinator()
		c.StartCoordinator()
		return true
	}
	return r.Kill(target)
}

// chaosBytes is the data size of the default chaos tests.
func chaosBytes(t *testing.T) int64 {
	t.Helper()
	s := os.Getenv(envChaosBytes)
	if s == "" {
		return defaultChaosBytes
	}
	n, err := strconv.ParseInt(s, 10, 64)
	require.NoError(t, err, envChaosBytes)
	return n
}

// port names one output port stream.
type port struct{ node, name string }

// chaosCase is a pipeline whose streams must come out of a chaos run
// exactly as out of an undisturbed run.
type chaosCase struct {
	nodes   func(c *harness.Cluster, size int64) []harness.Node
	compare []port
	targets []string
	// reference, if set, computes some streams' digests without Runnel, as
	// an independent check of the undisturbed run.
	reference func(t *testing.T, c *harness.Cluster, size int64) map[port]harness.Digest
	// restarted lists nodes that must have had more than one attempt.
	restarted []string
	// resumeNode: see chaosPlan.
	resumeNode string
}

// chaosResult is what a chaos run did, for the measurements.
type chaosResult struct {
	undisturbed, disturbed time.Duration
	kills                  map[string]int
	attempts               map[string]int
	coordinatorRestarts    int
}

// waitTimeout bounds a run of size bytes: generous, as each replay restart
// re-reads its input from the start.
func waitTimeout(size int64) time.Duration {
	return 5*time.Minute + time.Duration(size>>20)*500*time.Millisecond
}

// runUndisturbed runs nodes without interference and returns how long the
// run took.
func runUndisturbed(t *testing.T, c *harness.Cluster, nodes []harness.Node, size int64) (*harness.Run, time.Duration) {
	t.Helper()
	began := time.Now()
	r := c.Run(nodes)
	require.NoError(t, r.Wait(waitTimeout(size)), "undisturbed run")
	d := time.Since(began)
	t.Logf("undisturbed run: %v", d.Round(time.Millisecond))
	return r, d
}

// chaosWindow is where the kills land: while data is flowing.
func chaosWindow(undisturbed time.Duration) time.Duration {
	return undisturbed * 8 / 10
}

// runChaosCase runs cc undisturbed and then under chaos on one cluster,
// and compares every listed stream by length and SHA-256 with the
// undisturbed run, and with cc.reference where it has one.
func runChaosCase(t *testing.T, cc chaosCase, size int64) chaosResult {
	c := harness.Start(t, harness.Options{})
	ref, undisturbed := runUndisturbed(t, c, cc.nodes(c, size), size)
	want := map[port]harness.Digest{}
	for _, p := range cc.compare {
		want[p] = ref.StreamDigest(p.node, p.name)
		require.NotZero(t, want[p].Len, "undisturbed %s/%s is empty", p.node, p.name)
	}
	if cc.reference != nil {
		for p, d := range cc.reference(t, c, size) {
			require.Contains(t, want, p, "reference for an uncompared stream")
			require.Equal(t, d, want[p], "undisturbed %s/%s differs from the run without runnel", p.node, p.name)
		}
	}

	rng := chaosRNG(t)
	began := time.Now()
	r := c.Run(cc.nodes(c, size))
	out := chaos(t, r, c, rng, chaosPlan{budget: chaosBudget, window: chaosWindow(undisturbed),
		targets: cc.targets, resumeNode: cc.resumeNode})
	require.NoError(t, r.Wait(waitTimeout(size)), "chaos run; kills %v", out.kills)
	res := chaosResult{undisturbed: undisturbed, disturbed: time.Since(began), kills: out.kills,
		attempts: map[string]int{}, coordinatorRestarts: c.CoordinatorRestarts()}
	t.Logf("chaos run: %v, kills %v", res.disturbed.Round(time.Millisecond), out.kills)

	for _, p := range cc.compare {
		require.Equal(t, want[p], r.StreamDigest(p.node, p.name), "%s/%s after chaos", p.node, p.name)
		require.True(t, r.Sealed(p.node, p.name), "%s/%s sealed", p.node, p.name)
	}
	restarted := false
	for _, tgt := range cc.targets {
		if tgt != coordinatorTarget {
			res.attempts[tgt] = r.Attempts(tgt)
			restarted = restarted || res.attempts[tgt] > 1
		}
	}
	t.Logf("attempts %v, coordinator restarts %d", res.attempts, res.coordinatorRestarts)
	require.True(t, restarted, "no node was restarted")
	require.GreaterOrEqual(t, res.coordinatorRestarts, 1, "the coordinator was not restarted")
	for _, n := range cc.restarted {
		require.Greater(t, res.attempts[n], 1, "%s was not restarted", n)
	}
	if cc.resumeNode != "" {
		require.True(t, out.resumed,
			"no restart of %s after a stored checkpoint was given checkpoint state", cc.resumeNode)
	}
	return res
}

// pipeDigest runs cmds joined by OS pipes, without Runnel, and returns the
// Digest of the last one's stdout.
func pipeDigest(t *testing.T, cmds ...[]string) harness.Digest {
	t.Helper()
	var procs []*exec.Cmd
	var prev io.Reader
	for _, args := range cmds {
		cmd := exec.Command(args[0], args[1:]...)
		cmd.Stdin = prev
		out, err := cmd.StdoutPipe()
		require.NoError(t, err)
		prev = out
		procs = append(procs, cmd)
	}
	for _, p := range procs {
		require.NoError(t, p.Start())
	}
	h := sha256.New()
	n, err := io.Copy(h, prev)
	require.NoError(t, err)
	for _, p := range procs {
		require.NoError(t, p.Wait())
	}
	d := harness.Digest{Len: uint64(n)}
	h.Sum(d.SHA256[:0])
	return d
}

func genCmd(c *harness.Cluster, size int64, seed int, extra ...string) []string {
	return append([]string{c.Prog("gen"), "-bytes", strconv.FormatInt(size, 10), "-seed", strconv.Itoa(seed)}, extra...)
}

var replayLagLimit uint64 = 8 << 20

func replayCase() chaosCase {
	return chaosCase{
		nodes: func(c *harness.Cluster, size int64) []harness.Node {
			return []harness.Node{
				{ID: "gen", Cmd: genCmd(c, size, 11)},
				// A small lag limit keeps gen running, and killable,
				// while tr works through the kill window.
				{ID: "tr", Cmd: []string{"tr", "a-z", "A-Z"},
					Input: &coord.EdgeRef{Node: "gen", Port: "output", LagLimit: &replayLagLimit}},
				{ID: "cat", Cmd: []string{"cat"}, Input: edge("tr")},
			}
		},
		compare: []port{{"gen", "output"}, {"tr", "output"}, {"cat", "output"}},
		targets: []string{"gen", "tr", "cat", coordinatorTarget},
		reference: func(t *testing.T, c *harness.Cluster, size int64) map[port]harness.Digest {
			gen := genCmd(c, size, 11)
			upper := pipeDigest(t, gen, []string{"tr", "a-z", "A-Z"})
			return map[port]harness.Digest{
				{"gen", "output"}: pipeDigest(t, gen),
				{"tr", "output"}:  upper,
				{"cat", "output"}: upper,
			}
		},
		restarted: []string{"gen"},
	}
}

func checkpointCase() chaosCase {
	return chaosCase{
		nodes: func(c *harness.Cluster, size int64) []harness.Node {
			return []harness.Node{
				{ID: "gen", Cmd: genCmd(c, size, 12)},
				{ID: "ctl", Cmd: []string{c.Prog("ctl"), "ckpt-every=5000"}, Mode: stream.ModeCheckpoint, Input: edge("gen")},
				{ID: "cat", Cmd: []string{"cat"}, Input: edge("ctl")},
			}
		},
		compare: []port{{"gen", "output"}, {"ctl", "output"}, {"cat", "output"}},
		targets: []string{"gen", "ctl", "cat", coordinatorTarget},
		// ctl and cat copy their input unchanged.
		reference: func(t *testing.T, c *harness.Cluster, size int64) map[port]harness.Digest {
			d := pipeDigest(t, genCmd(c, size, 12))
			return map[port]harness.Digest{{"gen", "output"}: d, {"ctl", "output"}: d, {"cat", "output"}: d}
		},
		resumeNode: "ctl",
	}
}

var routePorts = []string{"eu", "us", "error"}

func routerCase() chaosCase {
	cc := chaosCase{
		nodes: func(c *harness.Cluster, size int64) []harness.Node {
			nodes := []harness.Node{
				{ID: "gen", Cmd: genCmd(c, size, 13)},
				{ID: "router", Cmd: []string{c.Prog("ctl"), "route=a-h:eu,i-r:us,s-z:error", "ckpt-every=5000"},
					Mode: stream.ModeCheckpoint, Outputs: routePorts, Input: edge("gen")},
			}
			for _, p := range routePorts {
				nodes = append(nodes, harness.Node{ID: "cat-" + p, Cmd: []string{"cat"},
					Input: &coord.EdgeRef{Node: "router", Port: p}})
			}
			return nodes
		},
		targets: []string{"gen", "router", coordinatorTarget},
		reference: func(t *testing.T, c *harness.Cluster, size int64) map[port]harness.Digest {
			return map[port]harness.Digest{{"gen", "output"}: pipeDigest(t, genCmd(c, size, 13))}
		},
		resumeNode: "router",
	}
	cc.compare = append(cc.compare, port{"gen", "output"})
	for _, p := range routePorts {
		cc.compare = append(cc.compare, port{"router", p}, port{"cat-" + p, "output"})
		cc.targets = append(cc.targets, "cat-"+p)
	}
	return cc
}

func TestChaosReplay(t *testing.T) { runChaosCase(t, replayCase(), chaosBytes(t)) }

func TestChaosCheckpoint(t *testing.T) { runChaosCase(t, checkpointCase(), chaosBytes(t)) }

func TestChaosRouter(t *testing.T) { runChaosCase(t, routerCase(), chaosBytes(t)) }

func TestChaosAtomic(t *testing.T) { runChaosAtomic(t, chaosBytes(t)) }

// runChaosAtomic: a non-deterministic extractor (gen -seed 0) in atomic
// mode, killed at random. Its released stream must be exactly one of its
// attempts' complete outputs, the last one, and the consumer must have
// received only that. Sampling during the run checks that nothing is
// released before gen's final attempt finished.
func runChaosAtomic(t *testing.T, size int64) chaosResult {
	c := harness.Start(t, harness.Options{})
	nodes := func(dir string) []harness.Node {
		return []harness.Node{
			{ID: "gen", Cmd: genCmd(c, size, 0, "-record-dir", dir), Mode: stream.ModeAtomic},
			{ID: "cat", Cmd: []string{"cat"}, Input: edge("gen")},
		}
	}
	_, undisturbed := runUndisturbed(t, c, nodes(t.TempDir()), size)

	rng := chaosRNG(t)
	dir := t.TempDir()
	began := time.Now()
	r := c.Run(nodes(dir))
	smp := startAtomicSampler(r, uint64(size))
	out := chaos(t, r, c, rng, chaosPlan{budget: chaosBudget, window: chaosWindow(undisturbed),
		targets: []string{"gen", coordinatorTarget}})
	require.NoError(t, r.Wait(waitTimeout(size)), "chaos run; kills %v", out.kills)
	smp.stop()
	res := chaosResult{undisturbed: undisturbed, disturbed: time.Since(began), kills: out.kills,
		attempts: map[string]int{"gen": r.Attempts("gen")}, coordinatorRestarts: c.CoordinatorRestarts()}
	t.Logf("chaos run: %v, kills %v, attempts %v, coordinator restarts %d",
		res.disturbed.Round(time.Millisecond), out.kills, res.attempts, res.coordinatorRestarts)
	t.Logf("release samples: %d valid, %d before gen's release", smp.valid, smp.unreleased)
	require.Empty(t, smp.violations, "released before gen's final attempt finished")
	require.GreaterOrEqual(t, smp.unreleased, 20, "too few valid samples while gen was running")
	require.Greater(t, res.attempts["gen"], 1, "gen was not restarted")
	require.GreaterOrEqual(t, res.coordinatorRestarts, 1, "the coordinator was not restarted")

	copies := attemptCopies(t, dir)
	// An attempt killed before its process started saved no copy.
	require.NotEmpty(t, copies)
	require.LessOrEqual(t, len(copies), res.attempts["gen"], "at most one recorded copy per attempt")
	got := r.StreamDigest("gen", "output")
	require.Equal(t, uint64(size), got.Len)
	var matches []int
	for i, cp := range copies {
		if cp.digest == got {
			matches = append(matches, i)
		}
	}
	require.Equal(t, []int{len(copies) - 1}, matches,
		"gen's stream must equal exactly one attempt's output, the last one")
	require.Equal(t, got, r.StreamDigest("cat", "output"), "cat received something other than gen's last attempt")
	return res
}

// atomicSampler watches an atomic gen → cat run through the coordinator's
// status. It never fails the test itself; violations are asserted after
// the run.
type atomicSampler struct {
	done chan struct{}
	quit chan struct{}
	// Written by the sampling goroutine, read after stop.
	valid      int // samples where both statuses were read
	unreleased int // valid samples with gen's Released at 0
	violations []string
}

// startAtomicSampler samples every 20 ms that gen's Released is 0 or
// size; that cat's InputPosition is 0 while gen's Released is 0; and that
// gen's port is not sealed while its Released is 0.
//
// Cat is read before gen: Released never goes back, so cat having read
// something implies gen's Released is above 0 when gen is read after. The
// status reads Released and Sealed under separate locks while Seal sets
// both at once, so "sealed with Released 0" can show in one sample around
// the real seal; it counts as a violation only when two samples in a row
// show it.
func startAtomicSampler(r *harness.Run, size uint64) *atomicSampler {
	s := &atomicSampler{done: make(chan struct{}), quit: make(chan struct{})}
	go func() {
		defer close(s.done)
		sealedUnreleased := false
		for {
			select {
			case <-s.quit:
				return
			case <-time.After(20 * time.Millisecond):
			}
			cat, cf, cerr := r.Status("cat")
			gen, gf, gerr := r.Status("gen")
			if cerr != nil || gerr != nil || !cf || !gf || len(gen.Ports) != 1 {
				sealedUnreleased = false
				continue
			}
			s.valid++
			rel, sealed := gen.Ports[0].Released, gen.Ports[0].Sealed
			if rel != 0 && rel != size {
				s.violations = append(s.violations, fmt.Sprintf("gen released %d of %d (attempt %d)", rel, size, gen.Attempt))
			}
			if rel != 0 {
				sealedUnreleased = false
				continue
			}
			s.unreleased++
			if cat.InputPosition != 0 {
				s.violations = append(s.violations, fmt.Sprintf("cat at %d while gen released nothing (gen attempt %d)", cat.InputPosition, gen.Attempt))
			}
			if sealed && sealedUnreleased {
				s.violations = append(s.violations, fmt.Sprintf("gen sealed while released 0 (attempt %d)", gen.Attempt))
			}
			sealedUnreleased = sealed
		}
	}()
	return s
}

func (s *atomicSampler) stop() {
	close(s.quit)
	<-s.done
}

// attemptCopy is one attempt's output as gen -record-dir saved it.
type attemptCopy struct {
	path   string
	mtime  time.Time
	digest harness.Digest
}

// attemptCopies returns the copies in dir, oldest last write first: the
// attempts in order, as each starts after the previous one has died.
func attemptCopies(t *testing.T, dir string) []attemptCopy {
	t.Helper()
	ents, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []attemptCopy
	for _, e := range ents {
		path := filepath.Join(dir, e.Name())
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		info, err := os.Stat(path)
		require.NoError(t, err)
		out = append(out, attemptCopy{path: path, mtime: info.ModTime(),
			digest: harness.Digest{Len: uint64(len(data)), SHA256: sha256.Sum256(data)}})
	}
	slices.SortFunc(out, func(a, b attemptCopy) int { return a.mtime.Compare(b.mtime) })
	return out
}

// TestChaosLarge is the recorded multi-gigabyte chaos run of each recovery
// mode; it runs only with RUNNEL_CHAOS_LARGE=1.
func TestChaosLarge(t *testing.T) {
	if os.Getenv(envChaosLarge) != "1" {
		t.Skipf("%s not set to 1", envChaosLarge)
	}
	report := func(t *testing.T, res chaosResult) {
		t.Logf("LARGE %s: undisturbed %v, chaos %v, kills %v, attempts %v, coordinator restarts %d",
			t.Name(), res.undisturbed.Round(time.Second), res.disturbed.Round(time.Second),
			res.kills, res.attempts, res.coordinatorRestarts)
	}
	t.Run("replay", func(t *testing.T) { report(t, runChaosCase(t, replayCase(), largeChaosBytes)) })
	t.Run("checkpoint", func(t *testing.T) { report(t, runChaosCase(t, checkpointCase(), largeChaosBytes)) })
	t.Run("atomic", func(t *testing.T) { report(t, runChaosAtomic(t, largeChaosBytes)) })
	t.Run("nondeterministic-checkpoint", func(t *testing.T) { report(t, runChaosNDCheckpoint(t, largeChaosBytes)) })
}
