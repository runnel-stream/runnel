package coord

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// failWith reports b failed with code and msg and waits until the server
// acted on it.
func (r *replicaClient) failWith(b *wire.Batch, code int, msg string) {
	r.t.Helper()
	r.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: code, Message: msg})
	r.ping()
	r.holding = false
}

// failures returns the executions with a failure record per batch, as
// batch.Load finds them.
func (e *testEnv) failures() map[uint64][]batch.Execution {
	e.t.Helper()
	st, err := batch.Load(context.Background(), e.mem, e.parKey())
	require.NoError(e.t, err)
	return st.Failures
}

func (e *testEnv) failure(start uint64, ex batch.Execution) *batch.Failure {
	e.t.Helper()
	f, err := batch.LoadFailure(context.Background(), e.mem, e.parKey(), start, ex)
	require.NoError(e.t, err)
	return f
}

func (e *testEnv) worst() *BatchFailure { return e.parStatus().Parallel.Worst }

func (e *testEnv) replicaFailed(slot, attempt, code int, msg string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return e.srv.ReplicaFailed(ctx, testNS, testRun, parNode, slot, attempt, code, msg, false)
}

// startFailed reports the pod (slot, attempt) gone before its worker was
// ready, as the operator does for exit 93.
func (e *testEnv) startFailed(slot, attempt int) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return e.srv.ReplicaFailed(ctx, testNS, testRun, parNode, slot, attempt, 93, "exit 93", true)
}

// withParts makes parts of 1 KiB, written only when full or at the seal,
// on clk.
func withParts(clk *fakeClock) func(*Config) {
	return func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour, Now: clk.Now}
	}
}

// startedBatch has slot 0's attempt 1 take the first batch and write one
// durable part of 1024 bytes of out (1500 bytes) to it.
func startedBatch(t *testing.T, e *testEnv) (*replicaClient, *wire.Batch, []byte) {
	t.Helper()
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.in(b)
	out := payload(1500, 8)
	r0.sendData(1, 0, out)
	r0.waitAck(1, 1024)
	return r0, b, out
}

func exec(slot, attempt int, seq uint64) batch.Execution {
	return batch.Execution{Slot: slot, Attempt: attempt, Seq: seq}
}

// TestBatchFailedIsRecordedAndRetried: BATCH_FAILED records the failure
// under the execution, frees the batch for another slot, and the batch is
// the node's worst until it commits.
func TestBatchFailedIsRecordedAndRetried(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b := r0.take()
	r0.failWith(b, 3, "boom")
	b1 := r1.take()
	require.Equal(t, b.Start, b1.Start)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	require.Equal(t, &batch.Failure{Execution: exec(0, 1, b.Seq), ExitCode: 3, Message: "boom"}, e.failure(0, exec(0, 1, b.Seq)))
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "boom"}, e.worst())
	r1.runLast(b1)
	expect[wire.Finish](r1)
	require.Nil(t, e.worst())
}

// TestReplicaFailedChargesHeldBatch: the operator reports the pod that held
// a lease in its grace: the failure is recorded under that execution and the
// batch is free at once, without waiting out the grace.
func TestReplicaFailedChargesHeldBatch(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, &batch.Failure{Execution: exec(0, 1, b.Seq), ExitCode: 137, Message: "OOMKilled", Pod: true}, e.failure(0, exec(0, 1, b.Seq)))
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, b.Start, b1.Start)
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "OOMKilled"}, e.worst())
}

// TestReplicaFailedWhileConnectedIs409: a pod whose session is still
// connected is not reported dead; nothing is recorded.
func TestReplicaFailedWhileConnectedIs409(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.take()
	_, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.ErrorIs(t, err, ErrReplicaConnected)
	require.Empty(t, e.failures())
	require.Equal(t, int64(1), e.parStatus().Parallel.Running)
}

// TestReplicaFailedAfterHandOver: a fresh coordinator, which has neither
// the run loaded nor a lease, finds the batch the pod held through the
// pod's parts in the store.
func TestReplicaFailedAfterHandOver(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withParts(clk))
	source(t, e, payload(100, 1), true)
	_, b, _ := startedBatch(t, e)
	e.restart()
	require.Nil(t, e.srv.lookupRun(testNS, testRun))
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take() // not held back: the batch was charged
	require.Equal(t, b.Start, b1.Start)
}

// TestReplicaFailedTwiceCountsOnce: the same pod reported again, by this
// process or by the next owner, counts once.
func TestReplicaFailedTwiceCountsOnce(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withParts(clk))
	source(t, e, payload(100, 1), true)
	r0, b, _ := startedBatch(t, e)
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	for range 2 {
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.True(t, charged)
	}
	require.Equal(t, 1, e.worst().Failures)
	e.restart()
	charged, err := e.replicaFailed(0, 1, 9, "again")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	require.Equal(t, "OOMKilled", e.failure(0, exec(0, 1, b.Seq)).Message, "the first record stands")
	dialReplica(t, e, 1, 1) // the node's status shows once a replica said HELLO
	require.Equal(t, 1, e.worst().Failures)
}

// TestReplicaFailedWithoutBatch: a pod that held no batch is not charged;
// invalid arguments, unknown nodes and nodes that are not parallel are
// refused.
func TestReplicaFailedWithoutBatch(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.run(r0.take()) // a committed batch is not charged either
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	for _, sa := range [][2]int{{0, 1}, {1, 1}, {0, 2}} {
		charged, err := e.replicaFailed(sa[0], sa[1], 1, "")
		require.NoError(t, err)
		require.False(t, charged, "slot %d attempt %d", sa[0], sa[1])
	}
	require.Empty(t, e.failures())

	ctx := context.Background()
	for _, tc := range []struct {
		node          string
		slot, attempt int
		want          error
	}{
		{parNode, 2, 1, ErrInvalid},
		{parNode, -1, 1, ErrInvalid},
		{parNode, 0, 0, ErrInvalid},
		{"src", 0, 1, ErrNotFound},
		{"nope", 0, 1, ErrNotFound},
	} {
		_, err := e.srv.ReplicaFailed(ctx, testNS, testRun, tc.node, tc.slot, tc.attempt, 1, "", false)
		require.ErrorIs(t, err, tc.want, "%+v", tc)
	}
	_, err := e.srv.ReplicaFailed(ctx, testNS, "other-run", parNode, 0, 1, 1, "", false)
	require.ErrorIs(t, err, ErrNotFound)
}

// TestReplicaFailedMessageIsCut: the message is cut to 1 KiB.
func TestReplicaFailedMessageIsCut(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err := e.replicaFailed(0, 1, 1, strings.Repeat("é", 1000))
	require.NoError(t, err)
	require.True(t, charged)
	require.Len(t, e.worst().Message, batch.MaxMessageBytes)
	require.Len(t, e.failure(0, exec(0, 1, b.Seq)).Message, batch.MaxMessageBytes)
}

// TestBatchTimeout: a lease older than batchTimeout is dropped and counts as
// a failure of the batch, which is leased again; the same for a lease in its
// grace.
func TestBatchTimeout(t *testing.T) {
	timeout := time.Minute
	msg := "batch ran longer than 1m0s"
	nodes := parNodes(2, 100)
	nodes[1].Parallel.BatchTimeout = timeout

	t.Run("connected", func(t *testing.T) {
		clk := newFakeClock()
		e := parEnv(t, nodes, withClock(clk))
		source(t, e, payload(100, 1), true)
		r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
		b := r0.take()
		r1.ready()
		clk.Advance(timeout - time.Second)
		r0.expectNothing()
		clk.Advance(time.Second)
		require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
		b1 := r1.expectBatch()
		require.Equal(t, b.Start, b1.Start)
		require.Equal(t, &batch.Failure{Execution: exec(0, 1, b.Seq), ExitCode: 0, Message: msg}, e.failure(0, exec(0, 1, b.Seq)))
		require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: msg}, e.worst())
		r1.runLast(b1)
		expect[wire.Finish](r1)
	})

	t.Run("in grace", func(t *testing.T) {
		clk := newFakeClock()
		e := parEnv(t, nodes, withClock(clk), func(c *Config) { c.BatchLeaseGrace = time.Hour })
		source(t, e, payload(100, 1), true)
		r0 := dialReplica(t, e, 0, 1)
		b := r0.take()
		r0.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		clk.Advance(timeout)
		e.eventually(func() bool { return len(e.failures()[0]) == 1 }, "failure recorded")
		require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
		// The holder's claim of the batch is refused; another slot gets it.
		r0 = dialReplica(t, e, 0, 1)
		r0.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq, InputReceived: b.End}})
		require.Equal(t, b.Seq, expect[wire.Drop](r0).Seq)
		r1 := dialReplica(t, e, 1, 1)
		require.Equal(t, b.Start, r1.take().Start)
	})
}

// TestTakeOverHoldsStartedBatches: a fresh coordinator holds back every
// cut, uncommitted batch (here one that has parts) for the lease grace,
// counted from loading the run; a batch not cut yet goes out at once; the
// holder reconnecting with Held gets its batch at once.
func TestTakeOverHoldsStartedBatches(t *testing.T) {
	grace := 30 * time.Second
	setup := func(t *testing.T) (*testEnv, *fakeClock, *wire.Batch, []byte) {
		clk := newFakeClock()
		e := parEnv(t, parNodes(2, 100), withParts(clk), func(c *Config) { c.BatchLeaseGrace = grace })
		source(t, e, payload(200, 1), true)
		_, b, out := startedBatch(t, e)
		e.restart()
		return e, clk, b, out
	}

	t.Run("another slot waits", func(t *testing.T) {
		e, clk, b, _ := setup(t)
		r1 := dialReplica(t, e, 1, 1)
		b1 := r1.take()
		require.Equal(t, uint64(100), b1.Start, "a batch not cut yet goes out at once")
		r1.run(b1)
		r1.ready()
		r1.expectNothing()
		clk.Advance(grace - time.Second)
		r1.expectNothing()
		clk.Advance(time.Second)
		require.Equal(t, b.Start, r1.expectBatch().Start)
	})

	t.Run("holder reclaims", func(t *testing.T) {
		e, _, b, out := setup(t)
		r1 := dialReplica(t, e, 1, 1)
		b1 := r1.take()
		require.Equal(t, uint64(100), b1.Start)
		r1.run(b1)
		r1.ready()
		r0 := dialReplica(t, e, 0, 1)
		r0.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
			InputReceived: b.End, Sent: map[string]uint64{"output": 1500}}})
		nb := r0.expectBatch()
		require.Equal(t, map[string]uint64{"output": 1024}, nb.Durable)
		r0.sendData(1, 1024, out[1024:])
		r0.send(&wire.InputDone{At: b.End})
		r0.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 1500}})
		r0.committedLast(b.Seq)
		expect[wire.Finish](r1) // never given batch 0
	})
}

// TestTakeOverHoldsLeasedBatchWithoutParts: a batch that was cut (so handed
// out) but has no part yet, as when a worker is still reading it or its
// output has not reached the part age, is held back after a take-over as
// well: its holder reconnects and goes on, and nobody else is given it
// meanwhile.
func TestTakeOverHoldsLeasedBatchWithoutParts(t *testing.T) {
	grace := 30 * time.Second
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withParts(clk), func(c *Config) { c.BatchLeaseGrace = grace })
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.in(b)
	r0.close()
	e.restart()

	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, uint64(100), b1.Start, "the leased batch without parts was given to another replica")
	r1.run(b1)
	r1.ready()
	r1.expectNothing()

	r0 = dialReplica(t, e, 0, 1)
	r0.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
		InputReceived: b.End, Sent: map[string]uint64{}}})
	nb := r0.expectBatch()
	require.Equal(t, b.Start, nb.Start)
	out := payload(50, 4)
	r0.sendData(1, 0, out)
	r0.send(&wire.InputDone{At: b.End})
	r0.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 50}})
	r0.committedLast(b.Seq)
}

// partOf reports whether part 0 of port output of ex exists on batch start.
func (e *testEnv) partOf(start uint64, ex batch.Execution) bool {
	return e.exists(batch.PartKey(e.parKey(), start, ex, "output", 0))
}

// TestLosersAreDeleted: the parts of an execution that lost the commit are
// deleted by the coordinator that ran it; the winner's stay. A leftover
// that a crash left is removed by the sweep after the next load.
func TestLosersAreDeleted(t *testing.T) {
	// The second server holds the cut batch back for the grace after it
	// loads the run; a short grace lets it lease the batch to r1 at once.
	e := parEnv(t, parNodes(2, 100), shortGrace)
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	e2 := e.second()
	r1 := dialReplica(t, e2, 1, 1)
	b1 := r1.take()
	r1.in(b1)
	r0.commitLast(b0, payload(70, 1))
	r1.commitLastLoses(b1, payload(30, 2))
	winner, loser := exec(0, 1, b0.Seq), exec(1, 1, b1.Seq)
	e.eventually(func() bool { return !e.partOf(0, loser) }, "loser's parts deleted")
	require.True(t, e.partOf(0, winner))

	leftover := exec(1, 7, 1)
	require.NoError(t, batch.PutPart(context.Background(), e.mem, e.parKey(), 0, leftover, "output", 0, []byte("junk")))
	e.restart()
	dialReplica(t, e, 0, 2) // loads the run
	e.eventually(func() bool { return !e.partOf(0, leftover) }, "leftover swept")
	require.True(t, e.partOf(0, winner))
	require.Equal(t, payload(70, 1), e.parContent("output"))
}

// TestLoserSweepIsPaced: after a load, leftovers are swept one batch per
// second of the server's clock.
func TestLoserSweepIsPaced(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(1, 100), withClock(clk))
	source(t, e, payload(300, 1), true)
	r := dialReplica(t, e, 0, 1)
	var winners []batch.Execution
	for i := range 3 {
		b := r.take()
		r.in(b)
		winners = append(winners, exec(0, 1, b.Seq))
		if i < 2 {
			require.True(t, r.commit(b, []byte("out")).Won)
			continue
		}
		// The last batch's COMMITTED may come after FINISH: onCommit wakes
		// the node loop (endLease) before it queues COMMITTED, and the loop
		// can release the batch, seal and send FINISH first. Harmless: FINISH
		// means every batch is committed and released.
		r.send(&wire.InputDone{At: b.End})
		r.sendData(1, 0, []byte("out"))
		r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{r.ports[0]: 3}})
		switch m := expectOneOf(r).(type) {
		case *wire.Committed:
			require.True(t, m.Won)
			expect[wire.Finish](r)
		case *wire.Finish:
		}
	}
	ctx := context.Background()
	for _, start := range []uint64{0, 100, 200} {
		require.NoError(t, batch.PutPart(ctx, e.mem, e.parKey(), start, exec(0, 9, 1), "output", 0, []byte("junk")))
	}
	e.restart()
	r = dialReplica(t, e, 0, 2)
	expect[wire.Finish](r)
	e.eventually(func() bool { return !e.partOf(0, exec(0, 9, 1)) }, "first batch swept")
	r.expectNothing() // a quiet while on the server's unchanged clock
	require.True(t, e.partOf(100, exec(0, 9, 1)), "the second waits a second")
	clk.Advance(time.Second)
	e.eventually(func() bool { return !e.partOf(100, exec(0, 9, 1)) }, "second batch swept")
	clk.Advance(time.Second)
	e.eventually(func() bool { return !e.partOf(200, exec(0, 9, 1)) }, "third batch swept")
	for i, w := range winners {
		require.True(t, e.partOf(uint64(100*i), w))
	}
}

// TestFailuresNeverReset: a batch's failures add up while other batches
// commit.
func TestFailuresNeverReset(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(300, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0 := r0.take()
	b1 := r1.take()
	require.Equal(t, uint64(100), b1.Start)
	r1.run(b1)
	r0.failWith(b0, 1, "first")
	b0 = r1.take()
	require.Equal(t, uint64(0), b0.Start)
	b2 := r0.take()
	require.Equal(t, uint64(200), b2.Start)
	r0.run(b2)
	r1.failWith(b0, 1, "second")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 2, Message: "second"}, e.worst())
	require.Equal(t, int64(2), e.parStatus().Parallel.Committed)
}

// TestCommitConflictIsAFailure: a commit that meets a marker of the same
// execution with other content counts as a failure of that execution; the
// shim's claim of the batch afterwards is answered DROP.
func TestCommitConflictIsAFailure(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(200, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	ex := exec(0, 1, b.Seq)
	_, won, err := batch.CommitBatch(context.Background(), e.mem, e.parKey(), b.Start, batch.Commit{Execution: ex})
	require.NoError(t, err)
	require.True(t, won)
	r.send(&wire.InputDone{At: b.End})
	r.sendData(1, 0, []byte("hello"))
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 5}})
	require.Contains(t, r.expectError(wire.KindStore).Message, "conflict")
	e.eventually(func() bool {
		f, err := batch.LoadFailure(context.Background(), e.mem, e.parKey(), b.Start, ex)
		return err == nil && f != nil
	}, "failure recorded")
	require.Equal(t, "commit conflict: the execution committed other output before", e.failure(b.Start, ex).Message)

	r = dialReplica(t, e, 0, 1)
	r.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
		InputReceived: b.End, Sent: map[string]uint64{"output": 5}}})
	require.Equal(t, b.Seq, expect[wire.Drop](r).Seq)
	r.seq = b.Seq + 1
	nb := r.take()
	require.Equal(t, uint64(100), nb.Start, "the batch is not leased again")
}

// failRecords is a store that refuses the first n writes of failure records
// and counts the attempts.
type failRecords struct {
	objstore.Store
	n        int32
	attempts atomic.Int32
}

func (f *failRecords) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/batches/fail/") && f.attempts.Add(1) <= f.n {
		return errors.New("store down")
	}
	return f.Store.PutIfAbsent(ctx, key, data, crc)
}

// TestFailureRecordRetriedBeforeRelease: a failure record the store refuses
// is retried with backoff on the server's clock, and the batch is not handed
// out again before the record lands.
func TestFailureRecordRetriedBeforeRelease(t *testing.T) {
	clk := newFakeClock()
	fr := &failRecords{n: 2}
	e := parEnv(t, parNodes(2, 100), withClock(clk), func(c *Config) { fr.Store = c.Store; c.Store = fr })
	source(t, e, payload(100, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b := r0.take()
	r0.failWith(b, 1, "boom")
	r1.ready()
	e.eventually(func() bool { return fr.attempts.Load() == 1 }, "first attempt")
	r1.expectNothing()
	clk.Advance(storeBackoff)
	e.eventually(func() bool { return fr.attempts.Load() == 2 }, "second attempt")
	r1.expectNothing()
	require.Empty(t, e.failures())
	clk.Advance(2 * storeBackoff)
	b1 := r1.expectBatch()
	require.Equal(t, b.Start, b1.Start)
	require.Equal(t, int32(3), fr.attempts.Load())
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	require.Equal(t, 1, e.worst().Failures)
}

// TestWorstIgnoresCommittedBatches: the worst batch is the uncommitted one
// with the most failures, the lowest offset on a tie; committed batches
// never appear.
func TestWorstIgnoresCommittedBatches(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0, b1 := r0.take(), r1.take()
	require.Nil(t, e.worst())
	r0.failWith(b0, 1, "zero")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "zero"}, e.worst())
	r1.failWith(b1, 1, "hundred")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "zero"}, e.worst())
	b := r0.take()
	require.Equal(t, uint64(0), b.Start)
	r0.run(b)
	require.Equal(t, &BatchFailure{InputOffset: 100, Failures: 1, Message: "hundred"}, e.worst())
	b = r0.take()
	require.Equal(t, uint64(100), b.Start)
	r0.runLast(b)
	require.Nil(t, e.worst())
}

// TestWorstAfterReload: a fresh coordinator counts the failure records and
// reads a message from the store.
func TestWorstAfterReload(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	r.failWith(r.take(), 1, "first")
	b := r.take()
	require.Equal(t, uint64(0), b.Start)
	r.failWith(b, 2, "second")
	e.eventually(func() bool { return len(e.failures()[0]) == 2 }, "both recorded")
	e.restart()
	dialReplica(t, e, 0, 2)
	e.eventually(func() bool {
		w := e.worst()
		return w != nil && w.Message != ""
	}, "message read")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 2, Message: "second"}, e.worst())
}

// unthrottled reports whether the parallel node's consumer exempts its
// producer from the lag limit.
func (e *testEnv) unthrottled() bool {
	r := e.srv.lookupRun(testNS, testRun)
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nodes[parNode].cons.unthrottled
}

// TestTimeLimitEndsTheLagExemption: a lease that waits for input beyond
// what is released exempts the producer from the lag limit; once the time
// limit drops it, the exemption ends.
func TestTimeLimitEndsTheLagExemption(t *testing.T) {
	lim := uint64(4096)
	nodes := parNodes(1, 4096)
	nodes[1].Input.LagLimit = &lim
	nodes[1].Parallel.BatchTimeout = time.Minute
	clk := newFakeClock()
	e := parEnv(t, nodes, withClock(clk))
	source(t, e, payload(4096, 1), false)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.grant(1 << 40)
	r.waitInputAtLeast(b.End)
	e.eventually(e.unthrottled, "the starving lease exempts the producer")
	clk.Advance(time.Minute)
	require.Equal(t, b.Seq, expect[wire.Drop](r).Seq)
	e.eventually(func() bool { return !e.unthrottled() }, "exemption ended")
}

// gatedParts is a store whose first part write blocks until open is
// closed, and which records the order of part writes.
type gatedParts struct {
	objstore.Store
	entered, open chan struct{}
	once          sync.Once
	mu            sync.Mutex
	keys          []string
}

func (g *gatedParts) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, ".part") {
		g.once.Do(func() {
			close(g.entered)
			<-g.open
		})
		g.mu.Lock()
		g.keys = append(g.keys, key)
		g.mu.Unlock()
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

func (g *gatedParts) written() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.keys)
}

// TestFlusherRoundRobin: a port that keeps full parts buffered does not
// starve another port's aged bytes: after a part of one port, the next
// port that qualifies is written.
func TestFlusherRoundRobin(t *testing.T) {
	clk := newFakeClock()
	g := &gatedParts{entered: make(chan struct{}), open: make(chan struct{})}
	e := parEnv(t, parNodes(1, 100, "output", "err"), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Second, Now: clk.Now}
		g.Store = c.Store
		c.Store = g
	})
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	r.sendData(1, 0, payload(4096, 2))
	<-g.entered // part 0 of output is being written
	r.sendData(2, 0, []byte("aged"))
	r.ping()
	clk.Advance(time.Second)
	close(g.open)
	r.waitAck(1, 4096)
	r.waitAck(2, 4)
	keys := g.written()
	require.Len(t, keys, 5)
	require.Contains(t, keys[0], "/output/")
	require.Contains(t, keys[1], "/err/", "%q", keys)
}

// TestReplicaFailedRepeatAfterRestartIsCharged: a pod that wrote no parts
// is charged; the report is repeated to a fresh coordinator, which finds
// the failure record and charges it again without a second record.
func TestReplicaFailedRepeatAfterRestartIsCharged(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	e.restart()
	charged, err = e.replicaFailed(0, 1, 137, "OOMKilled again")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	require.Equal(t, "OOMKilled", e.failure(0, exec(0, 1, b.Seq)).Message)
}

// TestReplicaFailedAfterReplacementConnected: a newer attempt of the slot
// connects, which frees the old attempt's lease, and takes the batch; the
// old attempt reported afterwards finds the batch leased to another
// execution: it is not charged (the operator counts it on the node), and
// the newer one's lease goes on.
func TestReplicaFailedAfterReplacementConnected(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	newer := dialReplica(t, e, 0, 2)
	nb := newer.take()
	require.Equal(t, b.Start, nb.Start)
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.False(t, charged)
	require.Empty(t, e.failures())
	require.Nil(t, e.worst())
	require.Equal(t, int64(1), e.parStatus().Parallel.Running, "the newer attempt's lease goes on")
	newer.runLast(nb)
	expect[wire.Finish](newer)
	require.Nil(t, e.worst())
}

// TestReplicaFailedAfterGraceLapsed: a pod that wrote no parts and whose
// lease lapsed is charged through the lease this process remembers.
func TestReplicaFailedAfterGraceLapsed(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "lease lapsed")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
}

// TestReplicaFailedIdlePodIsNotCharged: an attempt that committed its last
// batch, sent a plain Ready after its last lease, or had its claim of it
// answered DROP held nothing when it died.
func TestReplicaFailedIdlePodIsNotCharged(t *testing.T) {
	t.Run("committed", func(t *testing.T) {
		e := parEnv(t, parNodes(2, 100))
		source(t, e, payload(200, 1), true)
		r0 := dialReplica(t, e, 0, 1)
		r0.run(r0.take())
		r0.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.False(t, charged)
	})
	// lapsed: slot 0's lease of batch 0 lapses and slot 1 takes the batch.
	lapsed := func(t *testing.T) (*testEnv, *wire.Batch) {
		clk := newFakeClock()
		e := parEnv(t, parNodes(2, 100), withClock(clk))
		source(t, e, payload(100, 1), true)
		r0 := dialReplica(t, e, 0, 1)
		b0 := r0.take()
		r0.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		clk.Advance(e.srv.cfg.BatchLeaseGrace)
		r1 := dialReplica(t, e, 1, 1)
		require.Equal(t, b0.Start, r1.take().Start)
		return e, b0
	}
	for name, after := range map[string]func(r0 *replicaClient, b0 *wire.Batch){
		"plain ready": func(r0 *replicaClient, b0 *wire.Batch) {
			r0.seq = b0.Seq
			r0.ready()
			r0.ping()
		},
		"held dropped": func(r0 *replicaClient, b0 *wire.Batch) {
			r0.send(&wire.Ready{Seq: b0.Seq + 1, Held: &wire.Held{Start: b0.Start, End: b0.End, Seq: b0.Seq, InputReceived: b0.End}})
			require.Equal(t, b0.Seq, expect[wire.Drop](r0).Seq)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e, b0 := lapsed(t)
			r0 := dialReplica(t, e, 0, 1)
			after(r0, b0)
			r0.close()
			e.eventually(func() bool { return slices.Equal(e.parStatus().Parallel.Connected, []int{1}) }, "slot 0 gone")
			charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
			require.NoError(t, err)
			require.False(t, charged)
			require.Empty(t, e.failures())
		})
	}
}

// TestReplicaFailedAfterReclaimIsCharged: slot 0's claim of batch 0 was
// answered DROP while slot 1 held it, and the DROP was lost with the
// connection; once slot 1's lease lapses, slot 0 claims the batch again
// with the same Held and gets it. That claim shows slot 0 holds the batch
// again: its death, reported after the lease's grace, is charged to the
// batch, not left to the node counter.
func TestReplicaFailedAfterReclaimIsCharged(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	r1 := dialReplica(t, e, 1, 1)
	require.Equal(t, b0.Start, r1.take().Start)

	held := &wire.Ready{Seq: b0.Seq + 1, Held: &wire.Held{Start: b0.Start, End: b0.End, Seq: b0.Seq, InputReceived: b0.End}}
	r0 = dialReplica(t, e, 0, 1)
	r0.send(held)
	require.Equal(t, b0.Seq, expect[wire.Drop](r0).Seq)
	r0.close() // the shim never read that DROP
	r1.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "sessions ended")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "slot 1's lease lapsed")

	r0 = dialReplica(t, e, 0, 1)
	r0.send(held)
	require.Equal(t, b0.Start, r0.expectBatch().Start, "the re-claim was not granted")
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "slot 0's lease lapsed")
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged, "the death after the re-claim went to the node")
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b0.Seq)}}, e.failures())
}

// TestReplicaFailedPrefersNewestSeq: batch 0 has parts of an execution the
// pod abandoned (its lease lapsed, slot 1 took the batch); the pod then
// holds batch 100 without parts. Reported while holding it, batch 100 is
// charged; reported after committing it, nothing is.
func TestReplicaFailedPrefersNewestSeq(t *testing.T) {
	setup := func(t *testing.T) (*testEnv, *replicaClient, *wire.Batch) {
		clk := newFakeClock()
		e := parEnv(t, parNodes(2, 100), withParts(clk))
		source(t, e, payload(200, 1), true)
		r0, b0, _ := startedBatch(t, e)
		r0.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		clk.Advance(e.srv.cfg.BatchLeaseGrace)
		r1 := dialReplica(t, e, 1, 1)
		require.Equal(t, b0.Start, r1.take().Start)
		r0 = dialReplica(t, e, 0, 1)
		r0.seq = b0.Seq
		by := r0.take()
		require.Equal(t, uint64(100), by.Start)
		return e, r0, by
	}
	t.Run("held", func(t *testing.T) {
		e, r0, by := setup(t)
		r0.close()
		e.eventually(func() bool { return slices.Equal(e.parStatus().Parallel.Connected, []int{1}) }, "slot 0 gone")
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.True(t, charged)
		require.Equal(t, map[uint64][]batch.Execution{100: {exec(0, 1, by.Seq)}}, e.failures())
	})
	t.Run("committed since", func(t *testing.T) {
		e, r0, by := setup(t)
		r0.run(by)
		r0.close()
		e.eventually(func() bool { return slices.Equal(e.parStatus().Parallel.Connected, []int{1}) }, "slot 0 gone")
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.False(t, charged)
		require.Empty(t, e.failures())
	})
}

// TestReplicaFailedRacesCommit: a report after the pod's commit charges
// nothing; a report before the batch commits (by another slot) charges it,
// and the committed batch is not the worst.
func TestReplicaFailedRacesCommit(t *testing.T) {
	t.Run("commit first", func(t *testing.T) {
		e := parEnv(t, parNodes(2, 100))
		source(t, e, payload(100, 1), true)
		r0 := dialReplica(t, e, 0, 1)
		b := r0.take()
		r0.in(b)
		r0.commitLast(b, []byte("out"))
		r0.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.False(t, charged)
		require.Empty(t, e.failures())
		require.Nil(t, e.worst())
	})
	t.Run("report first", func(t *testing.T) {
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
		require.Nil(t, e.worst())
		require.Equal(t, int64(1), e.parStatus().Parallel.Committed)
		require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b.Seq)}}, e.failures())
	})
}

// TestReplicaFailedAfterShutdownIsUnavailable: a server that is shut down
// cannot tell, which is not "not found".
func TestReplicaFailedAfterShutdownIsUnavailable(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, e.srv.Shutdown(ctx))
	_, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.ErrorIs(t, err, ErrUnavailable)
	require.NotErrorIs(t, err, ErrNotFound)
}

// TestHoldBackFailedBatches: after a load, a cut batch whose executions
// with parts all have failure records is held back all the same (the
// replica given it after the failure may hold it with nothing stored yet),
// and is leased once the grace is over.
func TestHoldBackFailedBatches(t *testing.T) {
	grace := 30 * time.Second
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withParts(clk), func(c *Config) { c.BatchLeaseGrace = grace })
	source(t, e, payload(100, 1), true)
	r0, b, _ := startedBatch(t, e)
	r0.failWith(b, 1, "boom")
	e.eventually(func() bool { return len(e.failures()[0]) == 1 }, "failure recorded")
	e.restart()
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	r1.expectNothing()
	clk.Advance(grace)
	require.Equal(t, b.Start, r1.expectBatch().Start, "leased after the grace")
}

// failGets is a store that refuses the first n reads of failure records
// and counts the attempts.
type failGets struct {
	objstore.Store
	n        int32
	attempts atomic.Int32
}

func (f *failGets) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.Contains(key, "/batches/fail/") && f.attempts.Add(1) <= f.n {
		return nil, 0, errors.New("store down")
	}
	return f.Store.Get(ctx, key)
}

// TestWorstMessageReadRetried: a failed read of the worst batch's message
// is retried after the loop's backoff.
func TestWorstMessageReadRetried(t *testing.T) {
	clk := newFakeClock()
	fg := &failGets{n: 1}
	e := parEnv(t, parNodes(1, 100), withClock(clk), func(c *Config) { fg.Store = c.Store; c.Store = fg })
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	r.failWith(r.take(), 1, "first")
	e.eventually(func() bool { return len(e.failures()[0]) == 1 }, "recorded")
	e.restart()
	dialReplica(t, e, 0, 2)
	e.eventually(func() bool { return fg.attempts.Load() == 1 }, "first read failed")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1}, e.worst())
	clk.Advance(storeBackoff)
	e.eventually(func() bool { w := e.worst(); return w != nil && w.Message == "first" }, "message read")
	require.Equal(t, int32(2), fg.attempts.Load())
}

// gateExec is a store whose first part write of one execution blocks until
// open is closed.
type gateExec struct {
	objstore.Store
	exec          string // "/s1-a1-" style fragment of the gated execution
	entered, open chan struct{}
	once          sync.Once
}

func (g *gateExec) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, ".part") && strings.Contains(key, g.exec) {
		g.once.Do(func() {
			close(g.entered)
			<-g.open
		})
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

// dropTheOtherHolder sets up TestCommitDropsTheOtherHolder's race: slot 0's
// commit of batch 0 is held in batchHook ("commit"), a newer attempt of
// slot 0 frees its lease, and slot 1 waits for a batch. It returns slot 1's
// client; closing commitRelease lets the commit go on.
func dropTheOtherHolder(t *testing.T, e *testEnv, commitEntered chan struct{}) *replicaClient {
	t.Helper()
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	r0.send(&wire.InputDone{At: b0.End})
	r0.sendData(1, 0, []byte("first"))
	r0.send(&wire.Commit{Seq: b0.Seq, Ports: map[string]uint64{"output": 5}})
	<-commitEntered
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	newer := &replicaClient{testClient: dial(t, e.addr), tok: rtok(0, 2)}
	newer.onMsg = newer.strict
	newer.send(&wire.Hello{Token: newer.tok})
	return r1
}

// TestDeleteWaitsForTheLosersFlusher: the losing execution's flusher is
// still writing a part when its deletion is due; the deletion waits for it,
// and no part of that execution is left.
func TestDeleteWaitsForTheLosersFlusher(t *testing.T) {
	commitEntered, commitRelease := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	g := &gateExec{exec: "/s1-a1-", entered: make(chan struct{}), open: make(chan struct{})}
	e := parEnv(t, parNodes(2, 100), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour}
		g.Store = c.Store
		c.Store = g
		c.batchHook = func(event string, _ int) {
			if event == "commit" && once.CompareAndSwap(false, true) {
				close(commitEntered)
				<-commitRelease
			}
		}
	})
	r1 := dropTheOtherHolder(t, e, commitEntered)
	b1 := r1.expectBatch()
	r1.in(b1)
	r1.sendData(1, 0, payload(2048, 5))
	<-g.entered // slot 1's flusher is writing part 0
	close(commitRelease)
	e.eventually(func() bool { return e.parStatus().Parallel.Committed == 1 }, "slot 0's commit won")
	r1.expectNothing() // the deletion is due meanwhile
	close(g.open)
	require.Equal(t, b1.Seq, expect[wire.Drop](r1).Seq)
	dir := path.Dir(path.Dir(batch.PartKey(e.parKey(), 0, exec(1, 1, b1.Seq), "output", 0))) + "/"
	e.eventually(func() bool {
		objs, err := e.mem.List(context.Background(), dir)
		require.NoError(t, err)
		return len(objs) == 0
	}, "no part of the loser left")
	require.Equal(t, []byte("first"), e.parContent("output"))
}

// TestLeaseOfCommittedBatchIsNotStarted: a lease handed out whose batch is
// committed before replicaLoop starts it is not started: the replica gets
// DROP, never a BATCH.
func TestLeaseOfCommittedBatchIsNotStarted(t *testing.T) {
	commitEntered, commitRelease := make(chan struct{}), make(chan struct{})
	startEntered, startRelease := make(chan struct{}), make(chan struct{})
	var commitOnce, startOnce, armed atomic.Bool
	e := parEnv(t, parNodes(2, 100), func(c *Config) {
		c.batchHook = func(event string, _ int) {
			switch {
			case event == "commit" && commitOnce.CompareAndSwap(false, true):
				armed.Store(true) // every later start is slot 1's
				close(commitEntered)
				<-commitRelease
			case event == "start" && armed.Load() && startOnce.CompareAndSwap(false, true):
				close(startEntered)
				<-startRelease
			}
		}
	})
	r1 := dropTheOtherHolder(t, e, commitEntered)
	<-startEntered // slot 1 was handed batch 0; its start waits
	close(commitRelease)
	e.eventually(func() bool { return e.parStatus().Parallel.Committed == 1 }, "slot 0's commit won")
	close(startRelease)
	expect[wire.Drop](r1) // fails on a BATCH
	expect[wire.Finish](r1)
}

// takenOver has slots 0 and 1 take the first two batches of 300 bytes of
// sealed input without writing any output, and restarts the server: both
// batches are cut, uncommitted and without parts when it loads the node.
func takenOver(t *testing.T, grace time.Duration) (*testEnv, *fakeClock, []*wire.Batch) {
	t.Helper()
	clk := newFakeClock()
	e := parEnv(t, parNodes(3, 100), withParts(clk), func(c *Config) { c.BatchLeaseGrace = grace })
	source(t, e, payload(300, 1), true)
	var bs []*wire.Batch
	for slot := range 2 {
		r := dialReplica(t, e, slot, 1)
		b := r.take()
		r.in(b)
		r.close()
		bs = append(bs, b)
	}
	e.restart()
	return e, clk, bs
}

// TestTakeOverHeldBatchesFreeAfterGrace: after a load, cut batches nobody
// claims are leased once the grace is over, in input order, and not before.
func TestTakeOverHeldBatchesFreeAfterGrace(t *testing.T) {
	grace := 30 * time.Second
	e, clk, bs := takenOver(t, grace)
	r2 := dialReplica(t, e, 2, 1)
	b := r2.take()
	require.Equal(t, uint64(200), b.Start, "the uncut input goes out at once")
	r2.run(b)
	r2.ready()
	r2.expectNothing()
	clk.Advance(grace - time.Second)
	r2.expectNothing()
	clk.Advance(time.Second)
	first := r2.expectBatch()
	require.Equal(t, bs[0].Start, first.Start, "the held batches go out in input order")
	r2.run(first)
	require.Equal(t, bs[1].Start, r2.take().Start)
}

// TestTakeOverClaimLeasesAtOnce: within the grace, a Held claim of a cut
// batch that has no parts is granted at once, and the claimer's commit
// wins.
func TestTakeOverClaimLeasesAtOnce(t *testing.T) {
	e, _, bs := takenOver(t, 30*time.Second)
	b := bs[1]
	r1 := dialReplica(t, e, 1, 1)
	r1.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
		InputReceived: b.End, Sent: map[string]uint64{}}})
	nb := r1.expectBatch()
	require.Equal(t, b.Start, nb.Start)
	require.Equal(t, map[string]uint64{"output": 0}, nb.Durable)
	r1.seq = b.Seq
	require.True(t, r1.commit(b, payload(40, 2)).Won)
}

// TestTakeOverUncutInputIsLeasedAtOnce: a plain Ready during the grace gets
// a new cut beyond the held ones at once, never a held one; its batch,
// committed before the held earlier ones, is released after them.
func TestTakeOverUncutInputIsLeasedAtOnce(t *testing.T) {
	e, _, bs := takenOver(t, 30*time.Second)
	r2 := dialReplica(t, e, 2, 1)
	b := r2.take()
	require.Equal(t, uint64(200), b.Start)
	r2.in(b)
	out2 := payload(30, 3)
	require.True(t, r2.commit(b, out2).Won)
	r2.ready()
	r2.expectNothing()
	require.Empty(t, e.parContent("output"), "released before the earlier batches")

	var want []byte
	for slot, held := range bs {
		r := dialReplica(t, e, slot, 1)
		r.send(&wire.Ready{Seq: held.Seq + 1, Held: &wire.Held{Start: held.Start, End: held.End, Seq: held.Seq,
			InputReceived: held.End, Sent: map[string]uint64{}}})
		require.Equal(t, held.Start, r.expectBatch().Start)
		r.seq = held.Seq
		out := payload(20+slot, byte(slot+5))
		r.commitLast(held, out)
		want = append(want, out...)
	}
	want = append(want, out2...)
	e.eventually(func() bool { return bytes.Equal(want, e.parContent("output")) }, "released in input order")
}

// replicaHistory: slot 0 (attempt 1) fails batch 0 with BATCH_FAILED (a
// record of its execution 1), batch 0 is then leased to slot 1, still
// reading, and slot 0 takes batch 100 with execution 2; with parts, slot 0
// writes one part to each batch first. The server then restarts, holding
// both batches back.
func replicaHistory(t *testing.T, parts bool) (*testEnv, *wire.Batch, *wire.Batch) {
	t.Helper()
	clk := newFakeClock()
	e := parEnv(t, parNodes(3, 100), withParts(clk), func(c *Config) { c.BatchLeaseGrace = 30 * time.Second })
	source(t, e, payload(300, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	if parts {
		r0.sendData(1, 0, payload(1500, 2))
		r0.waitAck(1, 1024)
	}
	r0.failWith(b0, 1, "boom")
	e.eventually(func() bool { return len(e.failures()[0]) == 1 }, "failure recorded")
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, b0.Start, b1.Start)
	r1.in(b1)
	b2 := r0.take()
	require.Equal(t, uint64(100), b2.Start)
	r0.in(b2)
	if parts {
		r0.sendData(1, 0, payload(1500, 3))
		r0.waitAck(1, 1024)
	}
	r0.close()
	r1.close()
	e.restart()
	return e, b1, b2
}

// TestReplicaFailedChargesTheNewestBatch: after a restart, the death report
// of slot 0 never charges batch 0 again, which it gave up (its record is of
// execution 1), and never frees batch 0's hold-back: slot 1's claim of it is
// granted. With parts on batch 100 (execution 2), batch 100 is charged and
// freed. Without them nothing in the store names batch 100's holder: the
// report finds the old record, answers charged without writing anything,
// and batch 100 waits out its hold-back (a plain Ready gets a new cut).
func TestReplicaFailedChargesTheNewestBatch(t *testing.T) {
	for _, parts := range []bool{false, true} {
		t.Run(map[bool]string{false: "no parts", true: "parts"}[parts], func(t *testing.T) {
			e, b1, b2 := replicaHistory(t, parts)
			charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
			require.NoError(t, err)
			require.True(t, charged)
			require.Equal(t, []batch.Execution{exec(0, 1, 1)}, e.failures()[0], "batch 0 charged again")
			r2 := dialReplica(t, e, 2, 1)
			if parts {
				require.Equal(t, []batch.Execution{exec(0, 1, b2.Seq)}, e.failures()[b2.Start], "batch 100 not charged")
				require.Equal(t, b2.Start, r2.take().Start, "batch 100 is free")
			} else {
				require.Empty(t, e.failures()[b2.Start])
				require.Equal(t, uint64(200), r2.take().Start, "a held batch was leased")
			}
			r1 := dialReplica(t, e, 1, 1)
			r1.send(&wire.Ready{Seq: b1.Seq + 1, Held: &wire.Held{Start: b1.Start, End: b1.End, Seq: b1.Seq,
				InputReceived: b1.End, Sent: map[string]uint64{}}})
			require.Equal(t, b1.Start, r1.expectBatch().Start, "slot 1's claim of batch 0")
		})
	}
}

// TestReplicaFailedRepeatAfterRestart: a death report repeated after a
// restart finds the record the first one stored and answers charged with
// nothing written.
func TestReplicaFailedRepeatAfterRestart(t *testing.T) {
	e, _, b2 := replicaHistory(t, true)
	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	before := e.failures()
	e.restart()
	charged, err = e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, before, e.failures(), "the repeat wrote a record")
	require.Len(t, e.failures()[b2.Start], 1)
}

// TestReplicaFailedSkipsRecordOfAGivenUpBatch: slot 0's pod fails batch 0
// (its BATCH_FAILED stores a record; slot 1 then holds batch 0, still
// uncommitted), takes and commits batch 100 and dies idle. The record of
// batch 0 is of an execution it gave up: the report answers false (the
// operator counts the death against the node) and writes nothing. A
// genuine charge, slot 1's death holding batch 0, answers true, and so
// does its in-process repeat, without a second record.
func TestReplicaFailedSkipsRecordOfAGivenUpBatch(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0 := r0.take()
	require.Equal(t, uint64(0), b0.Start)
	r0.failWith(b0, 3, "boom")
	b1 := r1.take()
	require.Equal(t, b0.Start, b1.Start)
	by := r0.take()
	require.Equal(t, uint64(100), by.Start)
	r0.run(by)
	r0.close()
	e.eventually(func() bool { return slices.Equal(e.parStatus().Parallel.Connected, []int{1}) }, "slot 0 gone")
	before := e.failures()
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b0.Seq)}}, before)

	charged, err := e.replicaFailed(0, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.False(t, charged, "the death was answered by the record of a batch the pod gave up")
	require.Equal(t, before, e.failures(), "the report wrote a record")

	r1.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "slot 1 gone")
	for range 2 {
		charged, err = e.replicaFailed(1, 1, 137, "OOMKilled")
		require.NoError(t, err)
		require.True(t, charged)
	}
	require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, b0.Seq), exec(1, 1, b1.Seq)}}, e.failures())
}

// limitNodes is parNodes(maxReplicas, 100) with MaxFailures set on par.
func limitNodes(maxReplicas, maxFailures int) []NodeSpec {
	nodes := parNodes(maxReplicas, 100)
	nodes[1].Parallel.MaxFailures = maxFailures
	return nodes
}

func (e *testEnv) exhausted() *BatchFailure { return e.parStatus().Parallel.Exhausted }

// waitingReady sends READY and waits until the server has read it, for a
// replica that gets no batch at once (the PING would read past one).
func (r *replicaClient) waitingReady() {
	r.t.Helper()
	r.ready()
	r.ping()
}

// TestBatchFailsExactlyAtTheLimit: with MaxFailures 3 and four replicas
// waiting, a batch that fails at once whenever it is leased is leased three
// times: three failure records, the node exhausted on it, and no fourth
// lease within 5 s of the server's clock.
func TestBatchFailsExactlyAtTheLimit(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(4, 3), withClock(clk))
	source(t, e, payload(100, 1), true)
	rs := []*replicaClient{dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1), dialReplica(t, e, 2, 1), dialReplica(t, e, 3, 1)}
	b := rs[0].take()
	for _, r := range rs[1:] {
		r.waitingReady()
	}
	rs[0].failWith(b, 1, "boom 0")
	for i, r := range rs[1:3] {
		bi := r.expectBatch()
		require.Equal(t, b.Start, bi.Start)
		r.failWith(bi, 1, fmt.Sprintf("boom %d", i+1))
	}
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 3, Message: "boom 2"}, e.exhausted())
	e.eventually(func() bool { return len(e.failures()[0]) == 3 }, "three records stored")
	rs[0].ready()
	rs[1].ready()
	clk.Advance(5 * time.Second)
	for _, r := range rs {
		r.expectNothing()
	}
	require.Len(t, e.failures()[0], 3)
	st := e.parStatus()
	require.False(t, st.Done)
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 3, Message: "boom 2"}, st.Parallel.Exhausted)
	require.Zero(t, st.Parallel.Running)
}

// TestExhaustedNodeLeasesNothing: once one batch is exhausted no batch of
// the node is leased, neither a cut one that is free (batch 200, failed
// once) nor a new one (300); a batch held at that moment (0) commits and is
// released; the node is never done.
func TestExhaustedNodeLeasesNothing(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(3, 2), withClock(clk))
	source(t, e, payload(400, 1), true)
	r0, r1, r2 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1), dialReplica(t, e, 2, 1)
	b0, b1, b2 := r0.take(), r1.take(), r2.take()
	require.Equal(t, []uint64{0, 100, 200}, []uint64{b0.Start, b1.Start, b2.Start})
	r2.failWith(b2, 1, "two hundred")
	r1.failWith(b1, 1, "first")
	e.eventually(func() bool { return len(e.failures()[100]) == 1 && len(e.failures()[200]) == 1 }, "records stored")
	b := r1.take()
	require.Equal(t, uint64(100), b.Start)
	r1.failWith(b, 1, "second")
	require.Equal(t, &BatchFailure{InputOffset: 100, Failures: 2, Message: "second"}, e.exhausted())

	r1.ready()
	r2.ready()
	clk.Advance(5 * time.Second)
	r1.expectNothing()
	r2.expectNothing()

	r0.run(b0)
	e.eventually(func() bool { return e.parStatus().Ports[0].Released == 100 }, "batch 0 released")
	require.Equal(t, payload(400, 1)[:100], e.parContent("output"))
	clk.Advance(5 * time.Second)
	r0.ready()
	r0.expectNothing()
	r1.expectNothing()
	st := e.parStatus()
	require.False(t, st.Done)
	require.Equal(t, int64(1), st.Parallel.Committed)
	require.Zero(t, st.Parallel.Running)
	require.Equal(t, &BatchFailure{InputOffset: 100, Failures: 2, Message: "second"}, st.Parallel.Exhausted)
}

// TestLimitCountsEveryKind: a shim's report, the operator's report of a
// dead pod and a batch timeout each count once against the same batch:
// exhausted at 3.
func TestLimitCountsEveryKind(t *testing.T) {
	clk := newFakeClock()
	nodes := limitNodes(4, 3)
	nodes[1].Parallel.BatchTimeout = time.Minute
	e := parEnv(t, nodes, withClock(clk))
	source(t, e, payload(100, 1), true)

	r0 := dialReplica(t, e, 0, 1)
	r0.failWith(r0.take(), 1, "report")
	r1 := dialReplica(t, e, 1, 1)
	r1.take()
	r1.close()
	e.eventually(func() bool { return !slices.Contains(e.parStatus().Parallel.Connected, 1) }, "slot 1 gone")
	charged, err := e.replicaFailed(1, 1, 137, "OOMKilled")
	require.NoError(t, err)
	require.True(t, charged)
	require.Nil(t, e.exhausted())
	r2 := dialReplica(t, e, 2, 1)
	b := r2.take()
	clk.Advance(time.Minute)
	require.Equal(t, b.Seq, expect[wire.Drop](r2).Seq)
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 3, Message: "batch ran longer than 1m0s"}, e.exhausted())
	e.eventually(func() bool { return len(e.failures()[0]) == 3 }, "three records stored")

	r3 := dialReplica(t, e, 3, 1)
	r3.ready()
	r2.ready()
	r0.ready()
	clk.Advance(5 * time.Second)
	r3.expectNothing()
	r2.expectNothing()
	r0.expectNothing()
	require.Len(t, e.failures()[0], 3)
}

// TestLimitSurvivesRestart: two failures, a new server on the same store,
// one more: exhausted at 3, not 5. A server loading three records is
// exhausted from the start and reads the message from the store.
func TestLimitSurvivesRestart(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(4, 3), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.failWith(r0.take(), 1, "first")
	r0.failWith(r0.take(), 1, "second")
	e.eventually(func() bool { return len(e.failures()[0]) == 2 }, "two records stored")
	require.Nil(t, e.exhausted())

	e.restart()
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	clk.Advance(defaultBatchLeaseGrace + time.Second) // the hold-back after the load
	b := r1.expectBatch()
	require.Equal(t, uint64(0), b.Start)
	r1.failWith(b, 1, "third")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 3, Message: "third"}, e.exhausted())
	r2 := dialReplica(t, e, 2, 1)
	r2.ready()
	r1.ready()
	clk.Advance(5 * time.Second)
	r2.expectNothing()
	r1.expectNothing()
	e.eventually(func() bool { return len(e.failures()[0]) == 3 }, "three records stored")

	e.restart()
	r3 := dialReplica(t, e, 3, 1)
	r3.ready()
	e.eventually(func() bool {
		x := e.exhausted()
		return x != nil && x.Message != ""
	}, "message read")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 3, Message: "third"}, e.exhausted())
	clk.Advance(defaultBatchLeaseGrace + 5*time.Second)
	r3.expectNothing()
	require.Len(t, e.failures()[0], 3)
	require.False(t, e.parStatus().Done)
}

// TestLimitReachedByMerge: two coordinators hold the run; the second
// stores the failure that brings the batch to the limit; the first, once
// it reads the node's batches again, is exhausted as well and leases
// nothing.
func TestLimitReachedByMerge(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(4, 3), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.failWith(r0.take(), 1, "first")
	r0.failWith(r0.take(), 1, "second")
	e.eventually(func() bool { return len(e.failures()[0]) == 2 }, "two records stored")

	e2 := e.second()
	r1 := dialReplica(t, e2, 1, 1)
	r1.ready()
	clk.Advance(defaultBatchLeaseGrace + time.Second) // the second's hold-back after its load
	b := r1.expectBatch()
	r1.failWith(b, 1, "third")
	e.eventually(func() bool { return len(e.failures()[0]) == 3 }, "three records stored")

	clk.Advance(defaultBatchRefresh + time.Second) // the first reads the batches again
	e.eventually(func() bool { return e.exhausted() != nil }, "the first exhausted by the refresh")
	require.Equal(t, 3, e.exhausted().Failures)
	r0.ready()
	clk.Advance(5 * time.Second)
	r0.expectNothing()
	require.Len(t, e.failures()[0], 3)
}

// TestMaxRestartsZero: MaxFailures 1 (maxRestarts 0): the first failure
// exhausts the node.
func TestMaxRestartsZero(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, limitNodes(2, 1), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b := r0.take()
	r1.waitingReady()
	r0.failWith(b, 1, "once")
	require.Equal(t, &BatchFailure{InputOffset: 0, Failures: 1, Message: "once"}, e.exhausted())
	r0.ready()
	clk.Advance(5 * time.Second)
	r1.expectNothing()
	r0.expectNothing()
	require.Len(t, e.failures()[0], 1)
}

// TestNoLimitWhenZero: MaxFailures 0 sets no limit: a batch fails five
// times and is leased a sixth time.
func TestNoLimitWhenZero(t *testing.T) {
	e := parEnv(t, limitNodes(1, 0))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	for i := range 5 {
		r0.failWith(r0.take(), 1, fmt.Sprintf("boom %d", i))
	}
	b := r0.take()
	require.Equal(t, uint64(0), b.Start)
	require.Nil(t, e.exhausted())
	require.Equal(t, 5, e.worst().Failures)
	r0.runLast(b)
	expect[wire.Finish](r0)
}

// expectOneOf reads past ACK, WINDOW, PING and input frames to a COMMITTED
// or a FINISH.
func expectOneOf(r *replicaClient) any {
	r.t.Helper()
	for {
		m := r.recv()
		if isInput(m) {
			continue
		}
		switch m.(type) {
		case *wire.Ack, *wire.Window, *wire.Ping:
			continue
		case *wire.Committed, *wire.Finish:
			return m
		}
		r.t.Fatalf("want COMMITTED or FINISH, got %#v", m)
	}
}
