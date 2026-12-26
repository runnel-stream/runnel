package coord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/wire"
)

// failureMemory returns the sizes of the node's in-memory failure state:
// the records kept (recs), their per-pod index, the failure records the
// retained batch state lists, and the batches not yet released.
func (e *testEnv) failureMemory() (recs, indexed, stateRecs, unreleased, forgotten int) {
	e.t.Helper()
	run := e.srv.lookupRun(testNS, testRun)
	p := run.nodes[parNode].par
	run.mu.Lock()
	defer run.mu.Unlock()
	for _, m := range p.recsByPod {
		indexed += len(m.execs)
	}
	return len(p.recs), indexed, len(p.state.FailedExecs), len(p.cuts), len(p.forgotten)
}

// TestFailureMemoryFollowsTheUnreleasedWindow: a long run of batches that
// each fail once (the shim's own report) and then commit leaves the
// in-memory failure state no larger than the batches not yet released plus
// one record per pod (its newest, which answers a repeat). The record of a
// pod's death report, of a batch released long ago, still answers the
// operator's repeat; a repeated BATCH_FAILED of a released batch is still
// acknowledged, not dropped.
func TestFailureMemoryFollowsTheUnreleasedWindow(t *testing.T) {
	t.Run("no refresh", func(t *testing.T) { failureMemory(t, 0) })
	// Refreshes run all along, also while batches are released: what they
	// list again of batches released meanwhile does not come back.
	t.Run("refreshing", func(t *testing.T) { failureMemory(t, time.Millisecond) })
}

func failureMemory(t *testing.T, refresh time.Duration) {
	const n = 60
	e := parEnv(t, parNodes(3, 100), func(c *Config) {
		if refresh > 0 {
			c.BatchRefresh = refresh
		}
	})
	source(t, e, payload(100*(n+2), 5), false)

	// Slot 2's pod dies holding the first batch; its report is charged.
	r2 := dialReplica(t, e, 2, 1)
	first := r2.take()
	r2.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "slot 2 gone")
	charged, err := e.replicaFailed(2, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)

	r0, r1 := dialReplicaAck(t, e, 0, 1), dialReplica(t, e, 1, 1)
	var last *wire.Batch
	for i := range n {
		b := r0.take()
		if i == 0 {
			require.Equal(t, first.Start, b.Start)
		}
		r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "flaky"})
		require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
		b1 := r1.take()
		require.Equal(t, b.Start, b1.Start)
		r1.run(b1)
		last = b
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == n*100 }, "every batch released")
	if refresh > 0 {
		// The retained state is reduced when a refresh begins (retainLocked)
		// and then holds what that refresh lists until the next one begins:
		// measured before, it may still hold records of batches long
		// released (those the last refresh listed, maybe of batch 0 if no
		// refresh ran since: none is due while commits keep the node busy).
		// So it is measured after a refresh that began after the last
		// release has ended: the second to end from now.
		refreshes := func() int {
			run := e.srv.lookupRun(testNS, testRun)
			run.mu.Lock()
			defer run.mu.Unlock()
			return run.nodes[parNode].par.refreshes
		}
		before := refreshes()
		e.eventually(func() bool { return refreshes() >= before+2 }, "a refresh begun after the last release")
		t.Logf("%d refreshes ran before the last batch was released, %d by now", before, refreshes())
	}
	recs, indexed, stateRecs, unreleased, forgotten := e.failureMemory()
	t.Logf("after %d failed batches: recs %d, indexed %d, state %d, unreleased %d, forgotten %d",
		n, recs, indexed, stateRecs, unreleased, forgotten)
	const pods = 2 // slot 0's newest record, slot 2's death report
	require.LessOrEqual(t, recs, unreleased+pods)
	require.Equal(t, recs, indexed, "the per-pod index holds exactly the kept records")
	require.LessOrEqual(t, stateRecs, unreleased+1, "the retained state keeps the newest released batch at most")
	require.Zero(t, forgotten, "nothing is released now, so no refresh needs to know what was forgotten")

	// Every record is in the store, once.
	require.Len(t, e.failures(), n)

	// The death report's record answers, nothing more is stored.
	charged, err = e.replicaFailed(2, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged, "the pod's record of a released batch answers")
	require.Len(t, e.failures(), n)

	// Slot 0's records are its own reports: its death is not charged.
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 1 }, "slot 0 gone")
	charged, err = e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.False(t, charged)

	// A repeat of slot 0's newest report, whose batch is released, is
	// acknowledged and counted once.
	r0 = dialReplicaAck(t, e, 0, 1)
	r0.send(&wire.BatchFailed{Seq: last.Seq, ExitCode: 4, Message: "again"})
	require.Equal(t, last.Seq, expect[wire.BatchFailedAck](r0).Seq)
	require.Equal(t, "flaky", e.failure(last.Start, batch.Execution{Slot: 0, Attempt: 1, Seq: last.Seq}).Message)
	require.Len(t, e.failures(), n)
}

// TestAnotherOwnersPodRecordOfAReleasedBatchAnswers: a refresh lists a
// record of a batch this process released while the refresh ran: another
// coordinator's record of a pod's death (the two-owner window). It is
// kept, unread: the operator's retry of that report here finds it and is
// answered charged, nothing is stored and nothing goes to the node.
func TestAnotherOwnersPodRecordOfAReleasedBatchAnswers(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 3), true)
	r1 := dialReplica(t, e, 1, 1)
	b := r1.take()
	r1.run(b)
	e.eventually(func() bool { return e.parStatus().InputPosition == 100 }, "batch 0 released")

	pod := batch.Execution{Slot: 0, Attempt: 1, Seq: 4}
	require.NoError(t, batch.RecordFailure(context.Background(), e.mem, e.parKey(), b.Start,
		batch.Failure{Execution: pod, ExitCode: 137, Message: "OOMKilled", Pod: true}))
	run := e.srv.lookupRun(testNS, testRun)
	p := run.nodes[parNode].par
	run.mu.Lock()
	p.mergeLocked(&batch.State{FailedExecs: map[batch.Execution]uint64{pod: b.Start}}, e.srv.cfg.Segment.Now())
	run.mu.Unlock()

	before := e.failures()
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged, "the other owner's record answers")
	require.Equal(t, before, e.failures())
}
