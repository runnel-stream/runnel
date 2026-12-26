package e2e

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/test/harness"
)

// tlsPipeline is gen → tr → cat; gen is paced at rate bytes per second
// when rate is positive.
func tlsPipeline(c *harness.Cluster, size int64, rate int64) []harness.Node {
	gen := genCmd(c, size, 41)
	if rate > 0 {
		gen = genCmd(c, size, 41, "-rate", strconv.FormatInt(rate, 10))
	}
	return []harness.Node{
		{ID: "gen", Cmd: gen},
		{ID: "upper", Cmd: []string{"tr", "a-z", "A-Z"}, Input: edge("gen")},
		{ID: "sink", Cmd: []string{"cat"}, Input: edge("upper")},
	}
}

// tlsReference is the digest of the pipeline run without Runnel.
func tlsReference(t *testing.T, c *harness.Cluster, size int64) harness.Digest {
	t.Helper()
	return pipeDigest(t, genCmd(c, size, 41), []string{"tr", "a-z", "A-Z"}, []string{"cat"})
}

// TestPipelineOverTLS: every shim talks to the coordinator over TLS, and
// the streams come out as from a plaintext run, and as without Runnel.
func TestPipelineOverTLS(t *testing.T) {
	const size = 64 << 20
	plain := harness.Start(t, harness.Options{})
	pr := plain.Run(tlsPipeline(plain, size, 0))
	require.NoError(t, pr.Wait(2*time.Minute), "plaintext run")
	want := pr.StreamDigest("sink", "output")
	require.Equal(t, tlsReference(t, plain, size), want, "plaintext run")

	c := harness.Start(t, harness.Options{TLS: true})
	r := c.Run(tlsPipeline(c, size, 0))
	require.NoError(t, r.Wait(2*time.Minute))
	require.Equal(t, want, r.StreamDigest("upper", "output"), "upper")
	require.Equal(t, want, r.StreamDigest("sink", "output"), "sink")
	for _, n := range []string{"gen", "upper", "sink"} {
		require.Equal(t, 1, r.Attempts(n), n)
	}
}

// TestCARotationMidRun: the CA rotates while a run is in flight and the
// coordinator restarts with the new certificate; every shim reconnects,
// verifying it against the bundle it reads again, without a restart.
func TestCARotationMidRun(t *testing.T) {
	c := harness.Start(t, harness.Options{TLS: true})
	const (
		size    = 8 << 20
		seconds = 4
	)
	r := c.Run(tlsPipeline(c, size, size/seconds))
	require.Eventually(t, func() bool {
		st, found, err := r.Status("sink")
		return err == nil && found && len(st.Ports) > 0 && st.Ports[0].Durable > 0
	}, 30*time.Second, 20*time.Millisecond, "data reaches the sink")
	require.False(t, r.NodeDone("gen"), "gen finished before the rotation")

	c.RotateCA()
	c.KillCoordinator()
	c.StartCoordinator()

	require.NoError(t, r.Wait(2*time.Minute))
	require.Equal(t, 1, c.CoordinatorRestarts())
	want := tlsReference(t, c, size)
	require.Equal(t, want, r.StreamDigest("upper", "output"), "upper")
	require.Equal(t, want, r.StreamDigest("sink", "output"), "sink")
	for _, n := range []string{"gen", "upper", "sink"} {
		require.Equal(t, 1, r.Attempts(n), n)
	}
}
