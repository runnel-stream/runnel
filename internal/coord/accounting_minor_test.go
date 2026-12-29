package coord

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/wire"
)

// TestLateDeathReportGoesToTheNode: limit 2. r0 fails b (one record). r1
// takes b and vanishes; its grace lapses and r2 takes b. The operator's
// report of r1's death, which arrives only now, finds b leased to another
// execution: it is not charged through r1's remembered Seq (charged ==
// false: the operator counts it on the node). r2 then fails b: b never has
// more than MaxFailures records.
func TestLateDeathReportGoesToTheNode(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(3, 2), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0, r1, r2 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1), dialReplica(t, e, 2, 1)
	b := r0.take()
	r1.waitingReady()
	r0.failWith(b, 1, "boom 0")
	b1 := r1.expectBatch()
	require.Equal(t, b.Start, b1.Start)
	r1.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 2 }, "r1 gone")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "r1's lease lapsed")
	b2 := r2.take()
	require.Equal(t, b.Start, b2.Start)

	charged, err := e.replicaFailed(1, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.False(t, charged, "the late report is counted on the node")
	require.Nil(t, e.exhausted())
	require.Len(t, e.failures()[b.Start], 1)

	r2.failWith(b2, 1, "boom 2")
	e.eventually(func() bool { return e.exhausted() != nil }, "exhausted by r2's failure")
	require.Equal(t, 2, e.exhausted().Failures)
	// The node is exhausted by a failure that is still being written.
	e.eventually(func() bool { return len(e.failures()[b.Start]) == 2 }, "r2's failure stored")
	require.ElementsMatch(t, []batch.Execution{exec(0, 1, b.Seq), exec(2, 1, b2.Seq)}, e.failures()[b.Start])
}

// TestBatchFailedRacingACommitElsewhereIsDropped: a refresh learned that
// another owner committed the batch a replica runs and marked its lease
// for DROP, but the replica's BATCH_FAILED is acted on before that DROP is
// sent: nothing is charged (the batch is committed) and the replica, which
// listed failed-ack and waits for an answer, gets DROP{Seq}, once.
func TestBatchFailedRacingACommitElsewhereIsDropped(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r1 := dialReplica(t, e, 1, 1)
	r1.take() // batch 0 stays uncommitted, so nothing is released
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	require.Equal(t, uint64(100), b.Start)
	r0.in(b)

	// What mergeLocked does for a commit read from the store, without the
	// replica loop being woken yet.
	run := e.srv.lookupRun(testNS, testRun)
	p := run.nodes[parNode].par
	run.mu.Lock()
	c := p.byStart[b.Start]
	l := c.lease
	require.NotNil(t, l)
	c.committed = true
	p.committed++
	p.committedBytes += c.End - c.Start
	p.freeLocked(l)
	l.sess.rep.drop = l
	run.mu.Unlock()

	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
	signal(l.sess.rep.kick) // the replica loop now finds the lease gone: no second DROP
	r0.expectNothing()
	require.Empty(t, e.failures())
}

// TestRepeatOnADroppedRunIsNotOwner: a repeated BATCH_FAILED that reaches
// a run whose state is being dropped (evicted, fenced, handed over) is
// answered ERROR{not_owner}, which makes the shim redial the owner, not
// DROP, which would make it give the report up.
func TestRepeatOnADroppedRunIsNotOwner(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	r0.close()
	r0 = dialReplicaAck(t, e, 0, 1)

	run := e.srv.lookupRun(testNS, testRun)
	run.mu.Lock()
	run.dropped = true // as drop sets it before it closes the sessions
	run.mu.Unlock()
	t.Cleanup(func() {
		run.mu.Lock()
		run.dropped = false // let the server's own shutdown drop it
		run.mu.Unlock()
	})
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	em := expect[wire.ErrorMsg](r0)
	require.Equal(t, wire.KindNotOwner, em.Kind)
	r0.expectClosed()
}

// TestGiveBackWithoutLeaseIsANoOp: after a restart, a Held claim answered
// DROP leaves the session holding nothing; the shim, told to stop before
// that DROP arrived, gives the batch back. That is no protocol error: the
// session lives on and nothing is recorded.
func TestGiveBackWithoutLeaseIsANoOp(t *testing.T) {
	e := parEnv(t, parNodes(2, 100), func(c *Config) { c.BatchLeaseGrace = time.Hour })
	source(t, e, payload(200, 1), true)
	r0 := dialReplicaGiveBack(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.restart()

	r0 = dialReplicaGiveBack(t, e, 0, 1)
	held := &wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End + 50, Seq: b.Seq, InputReceived: b.End}}
	r0.send(held)
	require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
	r0.send(&wire.GiveBack{Seq: b.Seq})
	r0.ping()
	r0.seq = b.Seq + 1
	nb := r0.take()
	r0.run(nb)
	require.Empty(t, e.failures())
}
