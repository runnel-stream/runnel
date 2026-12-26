// Package parallel runs pipelines with parallel nodes (node replicas with
// batching) as OS processes against MinIO, apart from test/e2e so that the
// two suites run side by side, each within go test's default timeout. The
// tests skip unless RUNNEL_TEST_S3_ENDPOINT is set.
package parallel

// Helpers copied from test/e2e (a test package cannot import another's
// test files); they are small and stable.

import (
	"crypto/sha256"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/harness"
)

func TestMain(m *testing.M) { harness.Main(m) }

var envChaosSeed = names.EnvPrefix + "CHAOS_SEED" // pins the chaos RNG

const (
	coordinatorTarget = "coordinator"
	// membersPickup is long enough for every coordinator to have read a
	// members file again (they check it every 200 ms).
	membersPickup   = time.Second
	convergeTimeout = 30 * time.Second
)

var routePorts = []string{"eu", "us", "error"}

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

func edge(node string) *coord.EdgeRef { return &coord.EdgeRef{Node: node, Port: "output"} }

// requireSameBytes compares by length and SHA-256.
func requireSameBytes(t *testing.T, want, got []byte, what string) {
	t.Helper()
	require.Equal(t, len(want), len(got), "%s: length", what)
	require.Equal(t, sha256.Sum256(want), sha256.Sum256(got), "%s: sha256", what)
}

// waitTimeout bounds a run of size bytes.
func waitTimeout(size int64) time.Duration {
	return 5*time.Minute + time.Duration(size>>20)*500*time.Millisecond
}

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

// awaitHolders waits until r is held by exactly want.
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
