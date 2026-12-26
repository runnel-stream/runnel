package coord

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// ackFeatures is what a shim of this plan lists in its HELLO.
var ackFeatures = []string{names.FeatureStats, names.FeatureFailedAck}

// dialReplicaAck connects slot's attempt of the parallel node as a shim
// that lists failed-ack, and checks the coordinator lists it too.
func dialReplicaAck(t *testing.T, e *testEnv, slot, attempt int) *replicaClient {
	t.Helper()
	r := &replicaClient{testClient: dial(t, e.addr), tok: rtok(slot, attempt), features: ackFeatures}
	r.onMsg = r.strict
	ack := r.helloPar()
	require.Contains(t, ack.Features, names.FeatureFailedAck)
	return r
}

// gateFail is a store whose failure record writes block until open is
// closed; entered is closed when the first one arrives.
type gateFail struct {
	objstore.Store
	entered, open chan struct{}
	once          sync.Once
}

func newGateFail() *gateFail {
	return &gateFail{entered: make(chan struct{}), open: make(chan struct{})}
}

func (g *gateFail) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/batches/fail/") {
		g.once.Do(func() { close(g.entered) })
		select {
		case <-g.open:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitFor):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestBatchFailedIsAcked: BATCH_FAILED_ACK{Seq} arrives once the failure
// record is in the store, never before: while the put is stalled nothing
// is answered.
func TestBatchFailedIsAcked(t *testing.T) {
	g := newGateFail()
	e := parEnv(t, parNodes(2, 100), func(c *Config) { g.Store = c.Store; c.Store = g })
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	waitClosed(t, g.entered, "the failure record's put")
	r0.expectNothing()
	require.Empty(t, e.failures())
	close(g.open)
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
}

// TestRepeatedReportIsOneRecord: the same Seq reported again after a
// reconnect of the same pod is answered from the record: one record, one
// count, two acks.
func TestRepeatedReportIsOneRecord(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	r0.close()
	r0 = dialReplicaAck(t, e, 0, 1)
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 4, Message: "again"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	require.Equal(t, "boom", e.failure(0, exec(0, 1, b.Seq)).Message)
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "boom"}, e.worst())
}

// TestRepeatedReportChargesTheLeaseInGrace: the first BATCH_FAILED never
// arrived (the session ended first); the repeat on the next session finds
// the lease in its grace, charges it and acks.
func TestRepeatedReportChargesTheLeaseInGrace(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	r0 = dialReplicaAck(t, e, 0, 1)
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	require.Equal(t, &batch.Failure{Execution: exec(0, 1, b.Seq), ExitCode: 3, Message: "boom"}, e.failure(0, exec(0, 1, b.Seq)))
	r1 := dialReplica(t, e, 1, 1)
	require.Equal(t, b.Start, r1.take().Start, "the batch is free")
}

// TestRepeatedReportAfterRestartChargesByParts: the coordinator restarted
// before the report arrived; the repeat finds the batch through the
// execution's parts, charges it and acks; an execution nothing names is
// answered DROP.
func TestRepeatedReportAfterRestartChargesByParts(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withParts(clk))
	source(t, e, payload(100, 1), true)
	r0, b, _ := startedBatch(t, e)
	r0.close()
	e.restart()
	r0 = dialReplicaAck(t, e, 0, 1)
	r0.send(&wire.BatchFailed{Seq: b.Seq + 5, ExitCode: 3, Message: "unknown"})
	require.Equal(t, b.Seq+5, expect[wire.Drop](r0).Seq, "an execution nothing names is dropped (R5)")
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
}

// TestNoAckForAnOldShim: a shim whose HELLO lists no features gets no
// BATCH_FAILED_ACK; its failure is recorded as before.
func TestNoAckForAnOldShim(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.failWith(b, 3, "boom")
	e.eventually(func() bool { return len(e.failures()[0]) == 1 }, "failure recorded")
	r0.expectNothing()
}

// TestReplicaFailedAfterCommitStaysCharged: the pod's death was charged to
// its batch by the operator's report; another replica later commits the
// batch and it is released; after a restart the same report answers
// charged, and the records are unchanged.
func TestReplicaFailedAfterCommitStaysCharged(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, b.Start, b1.Start)
	r1.runLast(b1)
	expect[wire.Finish](r1)
	r1.close()
	before := e.failures()
	require.True(t, e.failure(0, exec(0, 1, b.Seq)).Pod)
	e.restart()
	charged, err = e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged, "the report's own record answers")
	require.Equal(t, before, e.failures())
}

// TestReplicaFailedTwiceAcrossRestart: the same question before and after
// a restart gets the same answer, with one record.
func TestReplicaFailedTwiceAcrossRestart(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	for i := range 3 {
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.True(t, charged, "question %d", i)
		require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
		e.restart()
	}
	require.Equal(t, "OOMKilled", e.failure(0, exec(0, 1, b.Seq)).Message)
}

// TestReplicaFailedOfAnotherAttemptNotMatched: the record of attempt 1's
// death answers attempt 1 only: attempt 2 of the slot, which held nothing,
// and another slot are answered false, before and after a restart.
func TestReplicaFailedOfAnotherAttemptNotMatched(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	before := e.failures()
	for range 2 {
		for _, sa := range [][2]int{{0, 2}, {1, 1}} {
			charged, err := e.replicaFailed(sa[0], sa[1], 137, "OOMKilled")
			require.NoError(t, err)
			require.False(t, charged, "slot %d attempt %d", sa[0], sa[1])
		}
		require.Equal(t, before, e.failures())
		e.restart()
	}
}

// TestShimRecordIsNotAPodRecord: a pod whose only record came from its own
// BATCH_FAILED, whose batch another replica then committed, and which
// holds nothing is answered false, before and after a restart.
func TestShimRecordIsNotAPodRecord(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplicaAck(t, e, 0, 1)
	b := r0.take()
	r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
	require.Equal(t, b.Seq, expect[wire.BatchFailedAck](r0).Seq)
	r1 := dialReplica(t, e, 1, 1)
	r1.runLast(r1.take())
	expect[wire.Finish](r1)
	r0.close()
	r1.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "sessions ended")
	before := e.failures()
	require.False(t, e.failure(0, exec(0, 1, b.Seq)).Pod)
	for i := range 2 {
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.False(t, charged, "question %d", i)
		require.Equal(t, before, e.failures())
		e.restart()
	}
}

// TestUnplaceableRepeatIsDropped: a repeated report that finds no lease, no
// record and no parts of its execution under an uncommitted batch is
// answered DROP{Seq}; nothing is stored or counted. Both after a restart
// with nothing stored, and after the batch was committed by another replica
// once the lease's grace was over.
func TestUnplaceableRepeatIsDropped(t *testing.T) {
	t.Run("restart", func(t *testing.T) {
		e := parEnv(t, parNodes(2, 100))
		source(t, e, payload(100, 1), true)
		r0 := dialReplicaAck(t, e, 0, 1)
		b := r0.take()
		r0.close()
		e.restart()
		r0 = dialReplicaAck(t, e, 0, 1)
		r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
		require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
		require.Empty(t, e.failures())
		require.Nil(t, e.worst())
	})
	t.Run("committed", func(t *testing.T) {
		e := parEnv(t, parNodes(2, 100), shortGrace)
		source(t, e, payload(200, 1), true) // batch 100 keeps the node from finishing
		r0 := dialReplicaAck(t, e, 0, 1)
		b := r0.take()
		r0.close()
		e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "the lease lapsed")
		r1 := dialReplica(t, e, 1, 1)
		b1 := r1.take()
		require.Equal(t, b.Start, b1.Start)
		r1.run(b1)
		r0 = dialReplicaAck(t, e, 0, 1)
		r0.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 3, Message: "boom"})
		require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
		require.Empty(t, e.failures())
	})
}
