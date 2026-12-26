package e2e

import (
	"bytes"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/test/harness"
)

// waitFor polls cond every 50 ms until it holds, failing after timeout.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// released returns the released offset of node's port as the coordinator
// reports it, or 0 while it is unknown.
func released(r *harness.Run, node, port string) uint64 {
	st, found, err := r.Status(node)
	if err != nil || !found {
		return 0
	}
	for _, p := range st.Ports {
		if p.Name == port {
			return p.Released
		}
	}
	return 0
}

// TestNonDeterministicReplayFailsLoudly: a non-deterministic extractor in
// replay mode is killed after it released output. Its replacement produces
// different bytes, so the run fails with the specific error, and nothing
// the replacement wrote reaches the consumer.
func TestNonDeterministicReplayFailsLoudly(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	dir := t.TempDir()
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: genCmd(c, 1<<30, 0, "-record-dir", dir)},
		{ID: "cat", Cmd: []string{"cat"}, Input: edge("gen")},
	})
	waitFor(t, time.Minute, "gen to release 1 MiB", func() bool { return released(r, "gen", "output") >= 1<<20 })
	require.True(t, r.Kill("gen"))
	err := r.Wait(2 * time.Minute)
	require.Error(t, err)
	require.Contains(t, err.Error(), wire.KindNonDeterministic)
	require.Contains(t, err.Error(), "node gen attempt 2")
	st, found, serr := r.Status("gen")
	require.NoError(t, serr)
	require.True(t, found)
	require.NotNil(t, st.LastError)
	require.Equal(t, wire.KindNonDeterministic, st.LastError.Kind)

	copies := attemptCopies(t, dir)
	require.Len(t, copies, 2)
	first, err := os.ReadFile(copies[0].path)
	require.NoError(t, err)
	second, err := os.ReadFile(copies[1].path)
	require.NoError(t, err)
	require.False(t, bytes.HasPrefix(second, first[:64]), "the two attempts wrote the same first line")
	genStream := r.Stream("gen", "output")
	require.GreaterOrEqual(t, len(genStream), 1<<20)
	require.True(t, bytes.HasPrefix(first, genStream), "gen's stream is not attempt 1's output")
	catStream := r.Stream("cat", "output")
	require.True(t, bytes.HasPrefix(first, catStream), "the consumer received bytes that attempt 1 did not write")
	require.True(t, bytes.HasPrefix(genStream, catStream), "the consumer received bytes beyond gen's stream")
	t.Logf("released by attempt 1: %d bytes; consumed: %d bytes", len(genStream), len(catStream))
}

// TestEndlessTicker: an endless checkpointing source is killed five times
// and the coordinator once. The released lines are consecutive from 0,
// without gap or repeat.
func TestEndlessTicker(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	r := c.Run([]harness.Node{
		{ID: "ticker", Cmd: []string{c.Prog("ticker"), "-interval", "200ms", "-count", "0"}, Mode: stream.ModeCheckpoint},
		{ID: "cat", Cmd: []string{"cat"}, Input: edge("ticker")},
	})
	start := time.Now()
	kill := func(at time.Duration, target string) {
		time.Sleep(time.Until(start.Add(at)))
		waitFor(t, 10*time.Second, target+" to be killable", func() bool { return killTarget(r, c, target) })
		t.Logf("killed %s at %v", target, time.Since(start).Round(time.Millisecond))
	}
	for i, at := range []time.Duration{3, 6, 9, 12, 15} {
		kill(at*time.Second, "ticker")
		if i == 2 {
			kill(at*time.Second+1500*time.Millisecond, coordinatorTarget)
		}
	}
	time.Sleep(time.Until(start.Add(20 * time.Second)))
	upTo := released(r, "ticker", "output")
	r.Stop()

	require.Equal(t, 6, r.Attempts("ticker"))
	require.Equal(t, 1, c.CoordinatorRestarts())
	tick := r.Stream("ticker", "output")
	require.GreaterOrEqual(t, uint64(len(tick)), upTo)
	n := requireConsecutive(t, tick[:upTo], "ticker's released stream")
	require.GreaterOrEqual(t, n, 50, "released lines")
	got := r.Stream("cat", "output")
	got = got[:bytes.LastIndexByte(got, '\n')+1] // a dead attempt may leave half a line
	requireConsecutive(t, got, "the consumer's stream")
	require.True(t, bytes.HasPrefix(tick, got), "the consumer's stream is not a prefix of the ticker's")
	t.Logf("%d lines released, %d consumed", n, bytes.Count(got, []byte("\n")))
}

// TestStoppedSourceIsNotAnEnd (R12): the shim of an endless checkpointing
// source whose program exits 0 on SIGTERM is stopped twice, as an evicted
// pod is. Neither stop ends the source's stream: the run never finishes,
// each stop is replaced by a new attempt, and the released lines are
// consecutive from 0, without gap or repeat.
func TestStoppedSourceIsNotAnEnd(t *testing.T) {
	c := harness.Start(t, harness.Options{})
	r := c.Run([]harness.Node{
		{ID: "ticker", Cmd: []string{c.Prog("ticker"), "-interval", "200ms", "-count", "0", "-graceful"}, Mode: stream.ModeCheckpoint},
		{ID: "cat", Cmd: []string{"cat"}, Input: edge("ticker")},
	})
	start := time.Now()
	for i, at := range []time.Duration{3, 7} {
		time.Sleep(time.Until(start.Add(at * time.Second)))
		waitFor(t, 10*time.Second, "ticker attempt "+strconv.Itoa(i+1)+" to run", func() bool {
			return r.Attempts("ticker") == i+1 && r.PID("ticker") != 0
		})
		require.True(t, r.Terminate("ticker"))
		t.Logf("stopped ticker attempt %d at %v", i+1, time.Since(start).Round(time.Millisecond))
	}
	waitFor(t, 10*time.Second, "ticker attempt 3 to run", func() bool { return r.Attempts("ticker") == 3 && r.PID("ticker") != 0 })
	time.Sleep(time.Until(start.Add(12 * time.Second)))
	select {
	case <-r.Done():
		t.Fatal("the run finished although nothing may end it")
	default:
	}
	require.False(t, r.NodeDone("ticker"))
	require.False(t, r.Sealed("ticker", "output"))
	upTo := released(r, "ticker", "output")
	r.Stop()

	require.Equal(t, 3, r.Attempts("ticker"))
	tick := r.Stream("ticker", "output")
	require.GreaterOrEqual(t, uint64(len(tick)), upTo)
	n := requireConsecutive(t, tick[:upTo], "ticker's released stream")
	require.GreaterOrEqual(t, n, 30, "released lines")
	got := r.Stream("cat", "output")
	got = got[:bytes.LastIndexByte(got, '\n')+1] // a dead attempt may leave half a line
	requireConsecutive(t, got, "the consumer's stream")
	require.True(t, bytes.HasPrefix(tick, got), "the consumer's stream is not a prefix of the ticker's")
	t.Logf("%d lines released, %d consumed", n, bytes.Count(got, []byte("\n")))
}

// requireConsecutive asserts that b is the lines "0\n1\n2\n..." and returns
// how many there are.
func requireConsecutive(t *testing.T, b []byte, what string) int {
	t.Helper()
	lines := bytes.Split(b, []byte("\n"))
	require.Empty(t, lines[len(lines)-1], "%s ends in a partial line", what)
	lines = lines[:len(lines)-1]
	for i, l := range lines {
		require.Equal(t, strconv.Itoa(i), string(l), "%s: line %d", what, i)
	}
	return len(lines)
}

// TestSlowLoaderThrottles: a slow loader holds a fast extractor back
// through the lag limit, and memory stays bounded everywhere.
func TestSlowLoaderThrottles(t *testing.T) {
	const (
		size           = 512 << 20
		lagLimit       = 8 << 20
		producerWindow = 16 << 20 // coord's default
		segment        = 8 << 20  // stream's default segment size
		maxRSS         = 256 << 20
		duration       = 60 * time.Second
	)
	c := harness.Start(t, harness.Options{})
	limit := uint64(lagLimit)
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: genCmd(c, size, 21)},
		{ID: "load", Cmd: []string{c.Prog("ctl"), "discard", "sleep-per-line=1ms"}, NoOutputs: true,
			Input: &coord.EdgeRef{Node: "gen", Port: "output", LagLimit: &limit}},
	})
	var maxLag, maxCoordRSS, maxShimRSS uint64
	samples := 0 // samples where both statuses were read
	for start := time.Now(); time.Since(start) < duration; time.Sleep(200 * time.Millisecond) {
		// The consumer first: sampling it before the producer can only
		// overstate the lag.
		ld, found, err := r.Status("load")
		if err != nil || !found {
			continue
		}
		gen, found, err := r.Status("gen")
		if err != nil || !found || len(gen.Ports) != 1 {
			continue
		}
		rel := gen.Ports[0].Released
		if rel > ld.InputPosition {
			maxLag = max(maxLag, rel-ld.InputPosition)
		}
		require.LessOrEqual(t, rel-min(rel, ld.InputPosition), uint64(lagLimit+producerWindow+segment),
			"lag at %v", time.Since(start))
		if pid := c.CoordinatorPID(); pid != 0 {
			rss, err := harness.RSS(pid)
			require.NoError(t, err)
			maxCoordRSS = max(maxCoordRSS, rss)
		}
		for _, node := range []string{"gen", "load"} {
			if pid := r.PID(node); pid != 0 {
				if rss, err := harness.RSS(pid); err == nil { // it may just have exited
					maxShimRSS = max(maxShimRSS, rss)
				}
			}
		}
		samples++
	}
	final := released(r, "gen", "output")
	ld, _, err := r.Status("load")
	require.NoError(t, err)
	r.Stop()
	t.Logf("%d samples: max lag %d MiB, gen released %d MiB, load at %d MiB, max RSS coordinator %d MiB, shim %d MiB",
		samples, maxLag>>20, final>>20, ld.InputPosition>>20, maxCoordRSS>>20, maxShimRSS>>20)
	require.Greater(t, samples, 100, "valid samples")
	require.Less(t, maxCoordRSS, uint64(maxRSS), "coordinator RSS")
	require.Less(t, maxShimRSS, uint64(maxRSS), "shim RSS")
	require.Less(t, final, uint64(size/4), "gen was not throttled")
	require.Greater(t, ld.InputPosition, uint64(0), "the loader read nothing")
}

// TestRepeatedCrashGivesUp: a transformer that crashes at the same place
// every time fails the run after MaxRestarts restarts.
func TestRepeatedCrashGivesUp(t *testing.T) {
	c := harness.Start(t, harness.Options{MaxRestarts: harness.Restarts(3)})
	r := c.Run([]harness.Node{
		{ID: "gen", Cmd: genCmd(c, 1<<20, 22)},
		{ID: "crash", Cmd: []string{c.Prog("ctl"), "exit-after=10:1"}, Input: edge("gen")},
	})
	err := r.Wait(2 * time.Minute)
	require.Error(t, err)
	require.Contains(t, err.Error(), "node crash gave up after 4 attempts")
	require.Equal(t, 4, r.Attempts("crash"))
}
