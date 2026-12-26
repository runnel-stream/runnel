package coord

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// kinds of node for the trimmable table: a mode, or "parallel".
var trimKinds = []string{string(stream.ModeReplay), string(stream.ModeCheckpoint), string(stream.ModeAtomic), "parallel"}

// kindNode is a node of kind reading in (nil: none) with outputs.
func kindNode(id, kind string, in *EdgeRef, outputs ...string) NodeSpec {
	n := NodeSpec{ID: id, Input: in, Outputs: outputs}
	if kind == "parallel" {
		n.Parallel = &ParallelSpec{MaxReplicas: 1, BatchBytes: 1 << 20, Process: "batch"}
	} else {
		n.Mode = stream.Mode(kind)
	}
	return n
}

// TestTrimmable (design B3, "Which streams"): a stream may be trimmed only
// when its producer is checkpoint, atomic or parallel and it has at least
// one consumer, every one of which is checkpoint or parallel. Every
// combination of a producer with no consumer, one or two consumers.
func TestTrimmable(t *testing.T) {
	edge := &EdgeRef{Node: "p", Port: "output"}
	readable := func(kind string) bool { return kind == string(stream.ModeCheckpoint) || kind == "parallel" }
	for _, pk := range trimKinds {
		producerOK := pk != string(stream.ModeReplay)
		consumerSets := [][]string{nil}
		for _, a := range trimKinds {
			consumerSets = append(consumerSets, []string{a})
			for _, b := range trimKinds {
				consumerSets = append(consumerSets, []string{a, b})
			}
		}
		for _, cs := range consumerSets {
			// A node reading another port of the producer is no consumer of
			// this one, and a node reading nothing neither.
			nodes := []NodeSpec{kindNode("p", pk, nil, "output", "other"),
				kindNode("x", string(stream.ModeReplay), &EdgeRef{Node: "p", Port: "other"}),
			}
			want := producerOK && len(cs) > 0
			for i, ck := range cs {
				nodes = append(nodes, kindNode(fmt.Sprintf("c%d", i), ck, edge))
				want = want && readable(ck)
			}
			topo := RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes}
			require.Equal(t, want, trimmable(topo, "p", "output"), "producer %s, consumers %v", pk, cs)
		}
	}
	// Unknown producer or port.
	topo := RunTopology{Nodes: []NodeSpec{kindNode("p", "checkpoint", nil, "output"), kindNode("c", "checkpoint", edge)}}
	require.True(t, trimmable(topo, "p", "output"))
	require.False(t, trimmable(topo, "p", "nope"))
	require.False(t, trimmable(topo, "q", "output"))
}

// trimStore is a Mem holding checkpoints and attempt records of the test
// run's nodes.
type trimStore struct {
	t   *testing.T
	mem *objstore.Mem
}

func newTrimStore(t *testing.T) *trimStore { return &trimStore{t: t, mem: objstore.NewMem()} }

func (s *trimStore) record(node string, attempt int) {
	s.t.Helper()
	require.NoError(s.t, stream.RecordAttempt(context.Background(), s.mem, "p", testNS, testRun, node, attempt))
}

func (s *trimStore) checkpoint(node string, seq uint64, attempt int, in, out uint64) {
	s.t.Helper()
	ck := stream.Checkpoint{Seq: seq, Epoch: attempt, In: in, Out: map[string]uint64{}}
	if out > 0 {
		ck.Out["output"] = out
	}
	require.NoError(s.t, stream.SaveCheckpoint(context.Background(), s.mem, "p", testNS, testRun, node, ck))
}

// TestSafeOffset (design B3, "Up to where"): a checkpoint consumer's safe
// offset is the in of the newest checkpoint stored by its newest recorded
// attempt, from the store alone; none while that attempt has stored none
// or no attempt is recorded; a late checkpoint of an older attempt with a
// higher sequence number is not used (Review Focus 3). A parallel
// consumer's is one byte before its first unreleased batch.
func TestSafeOffset(t *testing.T) {
	ctx := context.Background()
	src := kindNode("src", "checkpoint", nil, "output")
	sink := kindNode("sink", "checkpoint", &EdgeRef{Node: "src", Port: "output"})
	topo := RunTopology{Namespace: testNS, RunUID: testRun, Nodes: []NodeSpec{src, sink}}
	s := newTrimStore(t)
	safe := func() (uint64, bool) {
		t.Helper()
		off, ok, err := safeOffset(ctx, s.mem, "p", topo, sink)
		require.NoError(t, err)
		return off, ok
	}

	_, ok := safe()
	require.False(t, ok, "no attempt recorded")
	// A checkpoint without any record (a run of an older version): none.
	s.checkpoint("sink", 1, 1, 100, 0)
	_, ok = safe()
	require.False(t, ok, "no attempt recorded, a checkpoint stored")

	s.record("sink", 1)
	s.checkpoint("sink", 2, 1, 300, 0)
	off, ok := safe()
	require.True(t, ok)
	require.Equal(t, uint64(300), off)

	s.record("sink", 2)
	_, ok = safe()
	require.False(t, ok, "the newest attempt has stored nothing")

	// Attempt 1's late write, with a higher sequence number and a higher in,
	// changes nothing while attempt 2 has stored nothing...
	s.checkpoint("sink", 9, 1, 5000, 0)
	_, ok = safe()
	require.False(t, ok, "a late checkpoint of an older attempt is not used")
	// ...nor once attempt 2 stored one below it by sequence number.
	s.checkpoint("sink", 3, 2, 400, 0)
	off, ok = safe()
	require.True(t, ok)
	require.Equal(t, uint64(400), off)
	s.checkpoint("sink", 4, 2, 450, 0)
	off, _ = safe()
	require.Equal(t, uint64(450), off)

	// A parallel consumer: one byte before the input offset of its first
	// batch not released on every port, from the store (Task 10); none while
	// it has released nothing, nor for one without outputs.
	par := kindNode("par", "parallel", &EdgeRef{Node: "src", Port: "output"}, "output", "err")
	parSafe := func(n NodeSpec) (uint64, bool) {
		t.Helper()
		off, ok, err := safeOffset(ctx, s.mem, "p", topo, n)
		require.NoError(t, err)
		return off, ok
	}
	_, ok = parSafe(par)
	require.False(t, ok, "a parallel consumer that has released nothing")
	pk := batch.Key{Prefix: "p", Namespace: testNS, RunUID: testRun, Node: "par"}
	outs := map[string]*batch.Output{}
	for _, port := range par.Outputs {
		o, err := batch.OpenOutput(ctx, s.mem, pk, port, nil)
		require.NoError(t, err)
		outs[port] = o
	}
	release := func(r batch.Range, ports ...string) {
		t.Helper()
		_, err := batch.Cut(ctx, s.mem, pk, r)
		require.NoError(t, err)
		e := batch.Execution{Seq: r.Start}
		_, _, err = batch.CommitBatch(ctx, s.mem, pk, r.Start, batch.Commit{Execution: e})
		require.NoError(t, err)
		for _, port := range ports {
			require.NoError(t, outs[port].Release(ctx, r.Start, e, batch.PortOutput{}))
		}
	}
	release(batch.Range{Start: 0, End: 100}, "output", "err")
	release(batch.Range{Start: 100, End: 250}, "output", "err")
	off, ok = parSafe(par)
	require.True(t, ok)
	require.Equal(t, uint64(249), off, "one byte before 250: delivery of the batch at 250 begins there")
	release(batch.Range{Start: 250, End: 400}, "output") // not on every port yet
	off, _ = parSafe(par)
	require.Equal(t, uint64(249), off, "a batch released on one port only is not released")
	noOutputs := par
	noOutputs.Outputs = nil
	_, ok = parSafe(noOutputs)
	require.False(t, ok, "a parallel consumer without outputs")

	// A replay or atomic consumer never has one.
	for _, m := range []stream.Mode{stream.ModeReplay, stream.ModeAtomic} {
		n := sink
		n.Mode = m
		_, ok, err := safeOffset(ctx, s.mem, "p", topo, n)
		require.NoError(t, err)
		require.False(t, ok, "%s consumer", m)
	}
}

// TestProducerBound (ruling P15): the trim point of a stream is also
// bounded by its producer: for a checkpoint producer, the out on the port
// of the newest checkpoint of its newest recorded attempt (none while that
// attempt has stored none); for an atomic one, the sealed length (nothing
// before the seal); a parallel producer's output is not trimmed here.
func TestProducerBound(t *testing.T) {
	ctx := context.Background()
	s := newTrimStore(t)
	src := kindNode("src", "checkpoint", nil, "output")
	topo := RunTopology{Namespace: testNS, RunUID: testRun, Nodes: []NodeSpec{src,
		kindNode("sink", "checkpoint", &EdgeRef{Node: "src", Port: "output"})}}
	bound := func(n NodeSpec) (uint64, bool) {
		t.Helper()
		b, ok, err := producerBound(ctx, s.mem, "p", topo, n, "output", nil)
		require.NoError(t, err)
		return b, ok
	}
	_, ok := bound(src)
	require.False(t, ok, "no attempt recorded")
	s.record("src", 1)
	_, ok = bound(src)
	require.False(t, ok, "the newest attempt has stored nothing")
	s.checkpoint("src", 1, 1, 0, 2048)
	b, ok := bound(src)
	require.True(t, ok)
	require.Equal(t, uint64(2048), b)
	s.record("src", 2)
	_, ok = bound(src)
	require.False(t, ok, "attempt 2 has stored nothing: it may resume from attempt 1's older checkpoint")
	s.checkpoint("src", 5, 1, 0, 9000) // attempt 1's late write
	_, ok = bound(src)
	require.False(t, ok, "a late checkpoint of an older attempt is not used")
	s.checkpoint("src", 2, 2, 0, 3072)
	b, _ = bound(src)
	require.Equal(t, uint64(3072), b)

	// Atomic: nothing before the seal, the sealed length after.
	at := kindNode("at", "atomic", nil, "output")
	_, ok = bound(at)
	require.False(t, ok, "an atomic producer before its seal")
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: "at", Port: "output"}
	body, err := stream.SealedMarker(4096, 0)
	require.NoError(t, err)
	require.NoError(t, s.mem.PutIfAbsent(ctx, stream.SealedKey("p", k), body, wire.CRC32C(body)))
	b, ok = bound(at)
	require.True(t, ok)
	require.Equal(t, uint64(4096), b)

	_, ok = bound(kindNode("par", "parallel", &EdgeRef{Node: "src", Port: "output"}, "output"))
	require.False(t, ok, "a parallel producer: not trimmed by Log.Trim")
	_, ok = bound(kindNode("rep", "replay", nil, "output"))
	require.False(t, ok, "a replay producer")
}

// TestParallelTrimStart (design B3, "Up to where"): the first batch kept is
// the first whose output on some port does not lie wholly below that
// port's trim point; the newest released batch is always kept.
func TestParallelTrimStart(t *testing.T) {
	b := func(in uint64, out, end map[string]uint64) batch.ReleasedBatch {
		return batch.ReleasedBatch{In: in, Out: out, End: end}
	}
	v := &batch.ReleaseView{Batches: []batch.ReleasedBatch{
		b(0, map[string]uint64{"a": 0, "b": 0}, map[string]uint64{"a": 10, "b": 0}),
		b(100, map[string]uint64{"a": 10, "b": 0}, map[string]uint64{"a": 30, "b": 5}),
		b(200, map[string]uint64{"a": 30, "b": 5}, map[string]uint64{"a": 31, "b": 50}),
		b(300, map[string]uint64{"a": 31, "b": 50}, map[string]uint64{}),
	}}
	for _, c := range []struct {
		a, b uint64
		want int
	}{
		{0, 0, 0},       // batch 0 ends at 10 on a
		{10, 0, 1},      // batch 0 is below both; batch 1 ends at 30 on a
		{30, 4, 1},      // batch 1 ends at 5 on b
		{30, 5, 2},      // batches 0 and 1
		{1000, 1000, 3}, // all but the newest
	} {
		require.Equal(t, c.want, parallelTrimStart(v, map[string]uint64{"a": c.a, "b": c.b}), "points a=%d b=%d", c.a, c.b)
	}
	require.Zero(t, parallelTrimStart(&batch.ReleaseView{}, map[string]uint64{"a": 9}), "nothing released")
}
