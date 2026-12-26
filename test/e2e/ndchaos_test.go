package e2e

import (
	"bytes"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
)

// genLine is gen's default line length, LF included.
const genLine = 64

// ndckptState is ndckpt's checkpoint state after at least one line.
var ndckptState = regexp.MustCompile(`^\{"line":[1-9][0-9]*\}$`)

func TestChaosNonDeterministicCheckpoint(t *testing.T) {
	runChaosNDCheckpoint(t, chaosBytes(t))
}

// runChaosNDCheckpoint (F4): gen → ndckpt (checkpoint mode) → cat, with
// ndckpt killed at least three times, at least once after a checkpoint, and
// the coordinator at least once. ndckpt writes random lines tagged with its
// process instance, so bytes released from a dead attempt beyond its last
// stored checkpoint, or resumed over by another attempt, show as an input
// index with missing, repeated or mixed lines. Both ndckpt's stream and
// what cat received must hold every input index once, from 0, each with
// the lines 1/k … k/k of one attempt.
func runChaosNDCheckpoint(t *testing.T, size int64) chaosResult {
	c := harness.Start(t, harness.Options{})
	nodes := []harness.Node{
		{ID: "gen", Cmd: genCmd(c, size, 14)},
		{ID: "ndckpt", Cmd: []string{c.Prog("ndckpt"), "-every", "5000"}, Mode: stream.ModeCheckpoint, Input: edge("gen")},
		{ID: "cat", Cmd: []string{"cat"}, Input: edge("ndckpt")},
	}
	inputs := uint64(size) / genLine
	ref, undisturbed := runUndisturbed(t, c, nodes, size)
	got := checkND(t, ref, "ndckpt", "output")
	require.Equal(t, ndResult{inputs: inputs, attempts: 1}, got, "undisturbed ndckpt")

	rng := chaosRNG(t)
	began := time.Now()
	r := c.Run(nodes)
	out := chaos(t, r, c, rng, chaosPlan{budget: chaosBudget, window: chaosWindow(undisturbed),
		targets: []string{"gen", "ndckpt", "cat", coordinatorTarget}, minKills: map[string]int{"ndckpt": 3},
		resumeNode: "ndckpt", resumeState: ndckptState})
	require.NoError(t, r.Wait(waitTimeout(size)), "chaos run; kills %v", out.kills)
	res := chaosResult{undisturbed: undisturbed, disturbed: time.Since(began), kills: out.kills,
		attempts: map[string]int{}, coordinatorRestarts: c.CoordinatorRestarts()}
	for _, n := range []string{"gen", "ndckpt", "cat"} {
		res.attempts[n] = r.Attempts(n)
	}
	t.Logf("chaos run: %v, kills %v, attempts %v, coordinator restarts %d",
		res.disturbed.Round(time.Millisecond), out.kills, res.attempts, res.coordinatorRestarts)
	require.GreaterOrEqual(t, out.kills["ndckpt"], 3, "ndckpt kills")
	require.GreaterOrEqual(t, res.coordinatorRestarts, 1, "the coordinator was not restarted")
	require.True(t, out.resumed, "no restart of ndckpt after a stored checkpoint was given checkpoint state")

	nd := checkND(t, r, "ndckpt", "output")
	cat := checkND(t, r, "cat", "output")
	t.Logf("ndckpt: %d input lines, %d attempts in its stream", nd.inputs, nd.attempts)
	require.Equal(t, inputs, nd.inputs, "ndckpt's input lines")
	require.Greater(t, nd.attempts, 1, "one attempt wrote all of ndckpt's stream")
	require.Equal(t, nd, cat, "cat's stream")
	require.Equal(t, r.StreamDigest("ndckpt", "output"), r.StreamDigest("cat", "output"), "cat copies ndckpt")
	return res
}

// ndResult is what checkND found in a stream of ndckpt's lines.
type ndResult struct {
	inputs   uint64 // input indices, 0 to inputs-1, each exactly once
	attempts int    // distinct attempt ids
}

// checkND streams node's port and fails the test unless it is ndckpt's
// output for consecutive input indices from 0: per index the lines
// "<i> <id> 1/k" … "<i> <id> k/k" in order, one id.
func checkND(t *testing.T, r *harness.Run, node, port string) ndResult {
	t.Helper()
	v := &ndVerifier{ids: map[string]bool{}}
	r.StreamChunks(node, port, v.write)
	require.NoError(t, v.err, "%s/%s", node, port)
	require.Empty(t, v.partial, "%s/%s ends in a partial line", node, port)
	require.False(t, v.open, "%s/%s ends inside index %d's lines", node, port, v.i)
	return ndResult{inputs: v.next, attempts: len(v.ids)}
}

// checkNDPorts streams node's ports, which ndckpt -ports routed to, and
// fails the test unless each holds ndckpt's lines for increasing input
// indices and every index from 0 to inputs-1 is on exactly one port.
func checkNDPorts(t *testing.T, r *harness.Run, node string, ports []string, inputs uint64) {
	t.Helper()
	count := make([]int, inputs)
	for _, port := range ports {
		v := &ndVerifier{ids: map[string]bool{}, sparse: true}
		r.StreamChunks(node, port, v.write)
		require.NoError(t, v.err, "%s/%s", node, port)
		require.Empty(t, v.partial, "%s/%s ends in a partial line", node, port)
		require.False(t, v.open, "%s/%s ends inside index %d's lines", node, port, v.i)
		for _, i := range v.indices {
			require.Less(t, i, inputs, "%s/%s: input index beyond the input", node, port)
			count[i]++
		}
		t.Logf("%s/%s: %d input lines from %d attempts", node, port, len(v.indices), len(v.ids))
	}
	var missing, repeated []uint64
	for i, n := range count {
		switch {
		case n == 0:
			missing = append(missing, uint64(i))
		case n > 1:
			repeated = append(repeated, uint64(i))
		}
	}
	first := func(xs []uint64) []uint64 { return xs[:min(len(xs), 10)] }
	require.Zero(t, len(missing), "%d of %d input lines on no port, first %v", len(missing), inputs, first(missing))
	require.Zero(t, len(repeated), "%d of %d input lines on more than one port, first %v", len(repeated), inputs, first(repeated))
}

// ndVerifier checks ndckpt's lines as they stream past; err holds the
// first violation.
type ndVerifier struct {
	partial []byte
	line    uint64 // lines seen
	next    uint64 // next input index expected
	open    bool   // inside index i's lines
	i       uint64
	id      string
	j, k    int
	ids     map[string]bool
	err     error
	// sparse: input indices may skip (a port of ndckpt -ports); each one
	// completed is appended to indices.
	sparse  bool
	indices []uint64
}

func (v *ndVerifier) write(b []byte) {
	for v.err == nil && len(b) > 0 {
		nl := bytes.IndexByte(b, '\n')
		if nl < 0 {
			v.partial = append(v.partial, b...)
			return
		}
		l := b[:nl]
		if len(v.partial) > 0 {
			l = append(v.partial, l...)
			v.partial = nil
		}
		v.check(l)
		b = b[nl+1:]
	}
}

func (v *ndVerifier) check(l []byte) {
	v.line++
	fail := func(format string, args ...any) {
		v.err = fmt.Errorf("line %d %q: %s", v.line, l, fmt.Sprintf(format, args...))
	}
	f := bytes.Fields(l)
	if len(f) != 3 {
		fail("want 3 fields")
		return
	}
	i, err := strconv.ParseUint(string(f[0]), 10, 64)
	js, ks, ok := bytes.Cut(f[2], []byte("/"))
	j, jerr := strconv.Atoi(string(js))
	k, kerr := strconv.Atoi(string(ks))
	if err != nil || !ok || jerr != nil || kerr != nil || k < 1 || k > 3 {
		fail("malformed")
		return
	}
	id := string(f[1])
	switch {
	case v.open && (i != v.i || id != v.id || j != v.j+1 || k != v.k):
		fail("want %d %s %d/%d", v.i, v.id, v.j+1, v.k)
		return
	case !v.open && !v.sparse && (i != v.next || j != 1):
		fail("want index %d, line 1/k", v.next)
		return
	case !v.open && v.sparse && (i < v.next || j != 1):
		fail("want index %d or above, line 1/k", v.next)
		return
	}
	v.open, v.i, v.id, v.j, v.k = true, i, id, j, k
	v.ids[id] = true
	if j == k {
		v.open = false
		v.next = i + 1
		if v.sparse {
			v.indices = append(v.indices, i)
		}
	}
}
