package coord

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// giveBackFeatures is what a shim of this plan lists in its HELLO.
var giveBackFeatures = []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack}

// dialReplicaGiveBack connects slot's attempt of the parallel node as a
// shim that lists give-back, and checks the coordinator lists it too.
func dialReplicaGiveBack(t *testing.T, e *testEnv, slot, attempt int) *replicaClient {
	t.Helper()
	r := &replicaClient{testClient: dial(t, e.addr), tok: rtok(slot, attempt), features: giveBackFeatures}
	r.onMsg = r.strict
	ack := r.helloPar()
	require.Contains(t, ack.Features, names.FeatureGiveBack)
	return r
}

// giveBack sends GIVE_BACK of b and waits until the server acted on it.
func (r *replicaClient) giveBack(b *wire.Batch) {
	r.t.Helper()
	r.send(&wire.GiveBack{Seq: b.Seq})
	r.ping()
	r.holding = false
}

// TestGiveBackFreesAtOnce: a batch given back, with output already
// durable, goes to the replica waiting for one at once, with the lease
// grace far off and the clock not moved (well within 100 ms of fake
// time); no failure is recorded and the counter counts one. Once the batch
// commits, the given-back execution's parts are deleted as a loser's.
func TestGiveBackFreesAtOnce(t *testing.T) {
	clk := newFakeClock()
	m, collect := testMetrics(t)
	nodes := parNodes(2, 100)
	e := parEnv(t, nodes, withParts(clk), withMetrics(m), pipeTopology(nodes), func(c *Config) { c.BatchLeaseGrace = time.Hour })
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaGiveBack(t, e, 0, 1)
	b := r0.take()
	r0.in(b)
	r0.sendData(1, 0, payload(1500, 8))
	r0.waitAck(1, 1024)
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	r1.expectNothing() // the only batch is held

	r0.giveBack(b)
	b1 := r1.expectBatch()
	require.Equal(t, b.Start, b1.Start)
	require.Empty(t, e.failures())
	require.Nil(t, e.worst())
	n, _ := value(collect(), metricBatchesGivenBack, nodeLabels(parNode)...)
	require.Equal(t, int64(1), n)

	r1.runLast(b1)
	expect[wire.Finish](r1)
	e.eventually(func() bool { return !e.partOf(b.Start, exec(0, 1, b.Seq)) }, "the given-back execution's parts deleted")
	require.Empty(t, e.failures())
}

// TestGiveBackOfUnknownSeqIsProtocolError: GIVE_BACK of an execution the
// session never had, or from a session whose HELLO did not list give-back,
// ends the session with ERROR{protocol}; the lease then waits out its
// grace as any other, and nothing is recorded.
func TestGiveBackOfUnknownSeqIsProtocolError(t *testing.T) {
	for name, dialer := range map[string]func(*testing.T, *testEnv, int, int) *replicaClient{
		"unknown seq":     dialReplicaGiveBack,
		"without feature": dialReplicaAck,
	} {
		t.Run(name, func(t *testing.T) {
			e := parEnv(t, parNodes(2, 100), func(c *Config) { c.BatchLeaseGrace = time.Hour })
			source(t, e, payload(100, 1), true)
			r0 := dialer(t, e, 0, 1)
			b := r0.take()
			seq := b.Seq
			if name == "unknown seq" {
				seq = b.Seq + 7
			}
			r0.send(&wire.GiveBack{Seq: seq})
			em := expect[wire.ErrorMsg](r0)
			require.Equal(t, wire.KindProtocol, em.Kind)
			require.Contains(t, em.Message, "GIVE_BACK")
			e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
			require.Equal(t, int64(1), e.parStatus().Parallel.Running, "the lease is in its grace")
			require.Empty(t, e.failures())
		})
	}
}

// TestGiveBackAfterCommitIsIgnored: frames of a session are acted on in
// order, so a GIVE_BACK that follows the COMMIT of its execution finds the
// commit done and is ignored: the commit stands. One that follows a DROP
// of its execution (another's commit, crossing on the wire) is ignored
// too.
func TestGiveBackAfterCommitIsIgnored(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0 := dialReplicaGiveBack(t, e, 0, 1)
	b := r0.take()
	r0.run(b)
	r0.giveBack(b)
	require.Len(t, e.commitMarkers(), 1)
	b2 := r0.take()
	require.Equal(t, uint64(100), b2.Start, "the session lives on")
	r0.runLast(b2)
	expect[wire.Finish](r0)
	require.Equal(t, payload(200, 1), e.parContent("output"))
	require.Empty(t, e.failures())
}

// TestStartReportReleasesWithoutCharge: the pod's session ended while it
// held a batch, whose lease waits out a long grace; the operator reports
// the pod as one that failed before its worker was ready: the answer is
// charged == false, no record is stored, and the batch is free at once. A
// pod whose death was charged before (it has a record written for a
// report) is answered by that record, also when reported so, and nothing
// is stored.
func TestStartReportReleasesWithoutCharge(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk), func(c *Config) { c.BatchLeaseGrace = time.Hour })
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	require.Equal(t, int64(1), e.parStatus().Parallel.Running, "the lease is in its grace")
	charged, err := e.startFailed(0, 1)
	require.NoError(t, err)
	require.False(t, charged)
	require.Empty(t, e.failures())
	require.Zero(t, e.parStatus().Parallel.Running, "the lease ended")
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, b.Start, b1.Start, "the batch is free")
	require.Nil(t, e.worst())

	// Slot 1 dies holding b1 and is charged; a start report of the same pod
	// is answered by that record.
	r1.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err = e.replicaFailed(1, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	before := e.failures()
	charged, err = e.startFailed(1, 1)
	require.NoError(t, err)
	require.True(t, charged, "the pod's record answers")
	require.Equal(t, before, e.failures())
	e.restart()
	charged, err = e.startFailed(1, 1)
	require.NoError(t, err)
	require.True(t, charged, "the pod's record answers after a restart")
	require.Equal(t, before, e.failures())
}
