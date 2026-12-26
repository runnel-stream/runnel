package operator

import (
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/shim"
)

// TestExit93CountsOnTheNode (envtest): every one of 4 replicas exits 93 (its
// worker failed before it was ready), two and then two, maxRestarts 2. Each pod is reported
// to the coordinator with Start set, which charges nothing, and counted
// against the node, which commits nothing: the run fails with the node's
// message after maxRestarts+1 such endings, no batch is named as failed,
// and the restarts carry the reason start.
func TestExit93CountsOnTheNode(t *testing.T) {
	t.Parallel()
	m, collect := testOperatorMetrics(t)
	spec := inlineSpec()
	dst := &spec.Nodes[1]
	dst.Recovery = ""
	dst.Parallel = &v1alpha1.Parallel{MaxReplicas: 4}
	s := newSupEnvOf(t, spec, "", func(e *testEnv) { e.cfg.Metrics = m },
		func(r *v1alpha1.Run) { r.Spec.MaxRestarts = ptr(int32(2)) })
	s.passOK()
	s.passOK()
	sab := parallelOf(s.getRun(runName).Status, dstNode).ScaleAtBacklog
	s.coordParallel(coord.ParallelStatus{Backlog: uint64(4 * sab)})
	s.wakeUntil(func() bool {
		n := s.node(dstNode)
		return n.Replicas != nil && *n.Replicas == 4 && liveSlots(&n) == 4 && len(s.pods()) == 5
	})
	// Two replicas fail first and are replaced; then the other two, of
	// which the first is the node's third failure in a row.
	for slot := range 2 {
		s.finishReplica(slot, 1, shim.ExitStartFailed)
	}
	s.wakeUntil(func() bool {
		n := s.node(dstNode)
		return n.Slots[0].Attempt == 2 && n.Slots[1].Attempt == 2
	})
	for slot := 2; slot < 4; slot++ {
		s.finishReplica(slot, 1, shim.ExitStartFailed)
	}
	s.wakeUntil(func() bool { return s.getRun(runName).Status.Phase == v1alpha1.RunFailed })

	run := s.getRun(runName)
	n := s.node(dstNode)
	require.Equal(t, v1alpha1.NodeFailed, n.Phase)
	require.Contains(t, n.Message, "gave up after 3 failures in a row without progress")
	require.Contains(t, n.Message, "before it was ready")
	require.Contains(t, run.Status.Message, n.Message)
	require.Nil(t, n.FailedBatch, "no batch is named")
	reports := s.coord.replicaFailures()
	require.GreaterOrEqual(t, len(reports), 3, "every counted ending is reported")
	for _, f := range reports {
		require.True(t, f.Start, "%+v", f)
		require.Equal(t, shim.ExitStartFailed, f.ExitCode)
	}
	// The two replaced endings are restarts; the third ending fails the
	// node and the run, and the fourth, judged in the pass that concludes
	// the run, gets no new attempt: neither is a restart.
	v, _ := intValue(collect(), names.NodeRestartsMetric, names.MetricLabelNode, dstNode,
		names.MetricLabelCounted, "true", names.MetricLabelReason, RestartStart)
	require.EqualValues(t, 2, v, "a restart for each ending answered with a new attempt, and no other")
}
