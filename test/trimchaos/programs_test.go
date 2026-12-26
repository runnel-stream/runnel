package trimchaos

import (
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/test/harness"
	"runnel.stream/runnel/test/progs/soak"
)

// TestSoakProgramsKilled (Task 11 step 1): soaksrc → digest, both in
// checkpoint mode, untrimmed, each killed at random points and resumed
// from its last checkpoint. Over all attempts and after the coordinator's
// truncation, soaksrc's stream is exactly the bytes of an undisturbed run
// (soak.Digest), and digest, resumed with its hash state, writes the digest
// of the whole input. Every checkpoint's state is under 256 KiB.
func TestSoakProgramsKilled(t *testing.T) {
	const (
		n    = 48 << 20
		rate = 8 << 20 // about 6 s
		ckpt = 1 << 20
	)
	c := harness.Start(t, harness.Options{Segment: stream.Options{SegmentBytes: segment, SegmentAge: 100 * time.Millisecond}})
	ck := "-ckpt-bytes=" + strconv.Itoa(ckpt)
	r := c.Run([]harness.Node{
		{ID: "soaksrc", Mode: stream.ModeCheckpoint, Cmd: []string{c.Prog("soaksrc"),
			"-bytes=" + strconv.Itoa(n), "-seed=" + strconv.Itoa(soakSeed), "-rate=" + strconv.Itoa(rate), ck}},
		{ID: "digest", Mode: stream.ModeCheckpoint, Cmd: []string{c.Prog("digest"), ck},
			Input: &coord.EdgeRef{Node: "soaksrc", Port: "output"}},
	})
	rng := chaosRNG(t)
	kills := map[string]int{}
	for i := range 6 {
		time.Sleep(300*time.Millisecond + time.Duration(rng.Int64N(int64(500*time.Millisecond))))
		node := []string{"soaksrc", "digest"}[i%2]
		if r.Kill(node) {
			kills[node]++
			t.Logf("chaos: killed %s", node)
		}
	}
	require.NoError(t, r.Wait(2*time.Minute))
	require.Positive(t, kills["soaksrc"], "soaksrc was killed")
	require.Positive(t, kills["digest"], "digest was killed")
	require.GreaterOrEqual(t, r.Attempts("soaksrc"), 2)
	require.GreaterOrEqual(t, r.Attempts("digest"), 2)

	got := r.StreamDigest("soaksrc", "output")
	require.Equal(t, uint64(n), got.Len)
	require.Equal(t, soak.Digest(soakSeed, n), hex.EncodeToString(got.SHA256[:]), "soaksrc's stream is an undisturbed run's")
	require.Equal(t, wantLine(n), digestLine(r), "digest wrote the digest of its whole input")
	requireCheckpointStates(t, c, r, "soaksrc")
	requireCheckpointStates(t, c, r, "digest")
	requireNoFatalExit(t, r)
}
