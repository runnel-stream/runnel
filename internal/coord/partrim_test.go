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
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// parTrimNodes is src (checkpoint) → par (parallel, batches of 1 KiB, the
// given ports) → sink (checkpoint, reading par's first port).
func parTrimNodes(srcMode stream.Mode, ports ...string) []NodeSpec {
	if len(ports) == 0 {
		ports = []string{"output"}
	}
	return []NodeSpec{
		{ID: "src", Mode: srcMode, Outputs: []string{"output"}},
		{ID: parNode, Outputs: ports, Input: &EdgeRef{Node: "src", Port: "output"},
			Parallel: &ParallelSpec{MaxReplicas: 2, BatchBytes: 1024, Process: "batch"}},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: parNode, Port: ports[0]}},
	}
}

// parTrimEnv is parEnv over nodes with trimConsumed, slow segments and a
// lease grace short enough that a batch held back after a load is free at
// once.
func parTrimEnv(t *testing.T, nodes []NodeSpec, tune ...func(*Config)) *testEnv {
	t.Helper()
	return parEnv(t, nodes, append([]func(*Config){trimConsumed(nodes), shortGrace}, tune...)...)
}

// parTrimStart is the in-start of the parallel node's highest trim marker.
func (e *testEnv) parTrimStart() uint64 {
	e.t.Helper()
	in, err := batch.TrimStart(context.Background(), e.mem, e.parKey())
	require.NoError(e.t, err)
	return in
}

// parKeysBelow lists the parallel node's batch objects and release records
// of batches before in, trim markers excluded.
func (e *testEnv) parKeysBelow(in uint64) []string {
	e.t.Helper()
	var out []string
	for _, k := range e.mem.Keys(stream.NodePrefix(e.cfg.Prefix, testNS, testRun, parNode)) {
		rel := k[len(stream.NodePrefix(e.cfg.Prefix, testNS, testRun, parNode)):]
		var start uint64
		var ok bool
		switch {
		case strings.HasPrefix(rel, "batches/trim/"):
			continue
		case strings.Contains(rel, "/released/"):
			_, start, ok = batch.ParseReleaseKey(k)
		case strings.HasPrefix(rel, "batches/"):
			start, ok = parseStartOf(strings.TrimPrefix(rel, "batches/"))
		}
		if ok && start < in {
			out = append(out, k)
		}
	}
	return out
}

// parseStartOf parses the batch start of a key below batches/: <kind>/<start>….
func parseStartOf(rel string) (uint64, bool) {
	f := strings.Split(rel, "/")
	if len(f) < 2 || len(f[1]) != 20 {
		return 0, false
	}
	var v uint64
	for _, c := range f[1] {
		if c < '0' || c > '9' {
			return 0, false
		}
		v = v*10 + uint64(c-'0')
	}
	return v, true
}

// checkpointSource has src's attempt 1 write data and checkpoint all of it.
func checkpointSource(t *testing.T, e *testEnv, data []byte) *testClient {
	t.Helper()
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produceTo(e, src, data, 0, uint64(len(data)), 1)
	return src
}

// TestParallelConsumerLetsItsInputBeTrimmed (design B3; replaces Task 9's
// "a stream with a parallel consumer is not trimmed"): a parallel
// consumer's safe offset is one byte before the input offset of its first
// batch not released, from the store, so its input is trimmed to the
// segment start at or below it; the parallel node's own records stay while
// its port's consumer has no safe offset.
func TestParallelConsumerLetsItsInputBeTrimmed(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 3)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 3 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 3*1024 }, "three batches released")
	e.trimPass()
	require.Equal(t, uint64(2*1024), e.view("src", "output").Start, "one byte before 3072, at a segment start")
	require.Empty(t, e.segmentsBelow("src", "output", 2*1024))
	require.Zero(t, e.parTrimStart(), "the sink has no checkpoint: par's records stay")
}

// TestBatchOnSegmentStart (design done criterion 6, last sentence; Review
// Focus 4): batches whose cuts fall exactly on segment starts of the input.
// After the trim the next batch is still delivered whole: its delivery
// begins one byte early, so the input's trim point is the segment start
// before that byte, not the batch's start.
func TestBatchOnSegmentStart(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 4)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 2 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 2*1024 }, "two batches released")
	e.trimPass()
	require.Equal(t, uint64(1024), e.view("src", "output").Start, "the segment holding byte 2047 is kept")
	b := r.take()
	require.Equal(t, uint64(2*1024), b.Start)
	require.Equal(t, uint64(2*1024-1), b.InputFrom)
	require.Equal(t, data[2*1024:3*1024], r.in(b))
	require.True(t, r.commit(b, data[2*1024:3*1024]).Won)
}

// TestParallelRecordsTrimmed (design B3, "A parallel node's own records"):
// once the sink has checkpointed, par's records are trimmed up to the first
// batch that is not wholly below the sink's safe offset (the newest
// released batch is always kept); the marker's out is where the port now
// begins, the objects below it are deleted, and the output read from the
// marker on, sealed at the end, matches the untrimmed output.
func TestParallelRecordsTrimmed(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 5)
	src := checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 4 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "four batches released")
	sink := consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, 2*1024+100)
	e.trimPass()
	require.Equal(t, uint64(2*1024), e.parTrimStart(), "batches 0 and 1 end at or below 2148; batch 2 does not")
	require.Empty(t, e.parKeysBelow(2*1024))
	o, err := batch.OpenOutput(context.Background(), e.mem, e.parKey(), "output", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2*1024), o.TrimPoint())
	require.Equal(t, uint64(2*1024), e.status(parNode).Ports[0].Trimmed)

	// The rest runs through; the port seals to the checksum of all of it.
	src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	r.run(r.take())
	r.runLast(r.take())
	expect[wire.Finish](r)
	consumeTo(e, sink, "sink", 2, uint64(len(data)))
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: parNode, Port: "output"}
	body, _, err := e.mem.Get(context.Background(), stream.SealedKey(e.cfg.Prefix, k))
	require.NoError(t, err)
	length, crc, err := stream.ParseSealedMarker(body)
	require.NoError(t, err)
	require.Equal(t, uint64(len(data)), length)
	require.Equal(t, wire.CRC32C(data), crc)
}

// TestPortWithoutConsumerKeepsTheNode: a port nobody reads keeps the whole
// parallel node untrimmed, whatever the other port's consumer checkpoints.
func TestPortWithoutConsumerKeepsTheNode(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint, "output", "side")
	e := parTrimEnv(t, nodes)
	data := payload(4*1024, 6)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 4 {
		b := r.take()
		in := r.in(b)
		require.True(t, r.commit(b, in, in[:10]).Won)
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "released")
	sink := consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, 4*1024)
	e.trimPass()
	require.Zero(t, e.parTrimStart())
	require.Equal(t, uint64(3*1024), e.view("src", "output").Start, "the input is trimmed all the same")
}

// TestStaleOwnerAfterTrim (carry-in 3): B loaded par while batch 0 was cut
// and not committed; A then ran everything and trimmed par's records. B,
// stale, leases batch 0 again, its replica executes it and commits other
// output, and B wins the commit because the trim deleted A's. Nothing
// downstream changes: A's view and a fresh load begin at the marker, the
// sink never sees B's bytes, the port seals to the true checksum; B adopts
// the marker instead of releasing, and the leftovers below the marker are
// deleted by a later pass.
func TestStaleOwnerAfterTrim(t *testing.T) {
	// A replay source: its stream is not trimmed, so B's replica gets its
	// whole batch and can commit.
	nodes := parTrimNodes(stream.ModeReplay)
	a := parTrimEnv(t, nodes, func(c *Config) { c.BatchRefresh = time.Hour })
	data := payload(4*1024, 7)
	source(t, a, data, false)
	r0 := dialReplica(t, a, 0, 1)
	b0 := r0.take() // batch 0 is cut and leased on A

	b := a.second()
	r1 := dialReplica(t, b, 1, 1) // B loads par: batch 0 cut, uncommitted
	r0.run(b0)
	for range 3 {
		r0.run(r0.take())
	}
	a.eventually(func() bool { return a.parStatus().InputPosition == 4*1024 }, "A released everything")
	sink := consumerHello(t, a, "sink", 1)
	consumeTo(a, sink, "sink", 1, 3*1024)
	a.trimPass()
	require.Equal(t, uint64(3*1024), a.parTrimStart())
	require.Empty(t, a.parKeysBelow(3*1024))

	stale := r1.take()
	require.Equal(t, uint64(0), stale.Start, "B still believes batch 0 open")
	in := r1.in(stale)
	require.Equal(t, data[:1024], in)
	c := r1.commit(stale, []byte("B's other output"))
	require.False(t, c.Won, "the batch counts as released by another owner")
	require.NotEmpty(t, a.parKeysBelow(3*1024), "B's commit and part landed below the marker")
	b.eventually(func() bool { return b.parStatus().InputPosition >= 3*1024 }, "B adopts the marker")

	st, err := batch.Load(context.Background(), a.mem, a.parKey())
	require.NoError(t, err)
	require.Equal(t, uint64(3*1024), st.TrimStart)
	o, err := batch.OpenOutput(context.Background(), a.mem, a.parKey(), "output", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3*1024), o.TrimPoint())
	require.Equal(t, uint64(4*1024), o.End())

	a.trimPass()
	require.Empty(t, a.parKeysBelow(3*1024), "the leftovers are deleted by a later pass")
	sink.waitInput(4 * 1024)
	require.Equal(t, data, sink.input[:4*1024], "the sink got A's bytes only")
}

// TestTwoOwnersTrimTheNode (Review Focus 2): two coordinators that both hold
// par trim it at once, from their own views; both succeed, the store holds
// one marker, and the stale one's view adopts it and goes on at the
// store's place.
func TestTwoOwnersTrimTheNode(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	a := parTrimEnv(t, nodes, func(c *Config) { c.BatchRefresh = time.Hour })
	data := payload(6*1024, 8)
	checkpointSource(t, a, data)
	r0 := dialReplica(t, a, 0, 1)
	b := a.second()
	r1 := dialReplica(t, b, 1, 1) // B loads par before anything is cut
	for range 4 {
		r0.run(r0.take())
	}
	a.eventually(func() bool { return a.parStatus().InputPosition == 4*1024 }, "A released four batches")
	sink := consumerHello(t, a, "sink", 1)
	consumeTo(a, sink, "sink", 1, 3*1024)

	var wg sync.WaitGroup
	for _, e := range []*testEnv{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := e.srv.lookupRun(testNS, testRun)
			r.janitor.trimPass()
			require.NoError(t, e.srv.deleter.flush(context.Background()))
		}()
	}
	wg.Wait()
	// B's pass may have decided nothing (A's deletions overtook its reads);
	// its next one finds A's marker and has B read the node again.
	b.trimPass()
	require.Equal(t, uint64(3*1024), a.parTrimStart())
	require.Equal(t, []string{"batches/trim/00000000000000003072"}, a.parMarkers())
	require.Empty(t, a.parKeysBelow(3*1024))
	b.eventually(func() bool { return b.parStatus().InputPosition >= 3*1024 }, "B's view begins at the marker")
	require.Equal(t, uint64(3*1024), b.parStatus().Ports[0].Trimmed)

	bt := r1.take()
	require.Equal(t, uint64(4*1024), bt.Start, "B leases the next batch the store lacks")
	r1.run(bt)
	a.eventually(func() bool { return string(a.parContent("output")) == string(data[3*1024:5*1024]) },
		"the output from the marker on")
}

// parMarkers lists par's trim markers, relative to its node prefix.
func (e *testEnv) parMarkers() []string {
	e.t.Helper()
	prefix := stream.NodePrefix(e.cfg.Prefix, testNS, testRun, parNode)
	var out []string
	for _, k := range e.mem.Keys(prefix + "batches/trim/") {
		out = append(out, strings.TrimPrefix(k, prefix))
	}
	return out
}

// TestStaleLeaseMeetsTheTrimPoint: B, stale, leases batch 0 after A
// released everything and trimmed par's input past it. Its delivery meets
// the input's trim point: the replica is sent DROP (never ERROR lost), and
// B adopts par's marker.
func TestStaleLeaseMeetsTheTrimPoint(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	a := parTrimEnv(t, nodes, func(c *Config) { c.BatchRefresh = time.Hour })
	data := payload(6*1024, 9)
	checkpointSource(t, a, data)
	r0 := dialReplica(t, a, 0, 1)
	b0 := r0.take()
	b := a.second()
	r1 := dialReplica(t, b, 1, 1) // batch 0 cut, uncommitted
	r0.run(b0)
	for range 3 {
		r0.run(r0.take())
	}
	a.eventually(func() bool { return a.parStatus().InputPosition == 4*1024 }, "A released four batches")
	sink := consumerHello(t, a, "sink", 1)
	consumeTo(a, sink, "sink", 1, 3*1024)
	a.trimPass()
	require.Equal(t, uint64(3*1024), a.view("src", "output").Start)
	require.Equal(t, uint64(3*1024), a.parTrimStart())

	bt := r1.take()
	require.Equal(t, uint64(0), bt.Start)
	r1.grant(1 << 40)
	expect[wire.Drop](r1)
	b.eventually(func() bool { return b.parStatus().InputPosition >= 3*1024 }, "B adopts the marker")
	require.Nil(t, b.parStatus().LastError)
}

// TestTrimmedBatchAnswers (carry-in 4): after a restart of a trimmed node,
// a reconnect's claim of a batch before the marker is answered DROP; a
// repeated BATCH_FAILED of an execution of such a batch is answered DROP
// (nothing names it); the operator's report of the pod's death is not
// charged to it (the operator counts it against the node). None is taken
// for corruption, none resurrects the batch.
func TestTrimmedBatchAnswers(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 10)
	checkpointSource(t, e, data)
	r1 := dialReplica(t, e, 1, 1)
	first := r1.take()
	r1.run(first) // slot 1 ran batch 0, then its pod dies
	r1.close()
	r := dialReplica(t, e, 0, 1)
	for range 3 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "four batches released")
	consumeTo(e, consumerHello(t, e, "sink", 1), "sink", 1, 3*1024)
	e.trimPass()
	require.Equal(t, uint64(3*1024), e.parTrimStart())
	r.close()
	e.restart()

	again := dialReplicaAck(t, e, 1, 1)
	again.send(&wire.Ready{Seq: first.Seq + 100, Held: &wire.Held{Start: first.Start, End: first.End, Seq: first.Seq, InputReceived: first.End}})
	require.Equal(t, first.Seq, expect[wire.Drop](again).Seq, "a claim of a trimmed batch")
	again.send(&wire.BatchFailed{Seq: first.Seq, ExitCode: 3})
	require.Equal(t, first.Seq, expect[wire.Drop](again).Seq, "a repeated report of a trimmed batch's execution")
	again.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "no replica connected")
	charged, err := e.replicaFailed(1, 1, 1, "gone")
	require.NoError(t, err)
	require.False(t, charged, "its batch is trimmed: counted against the node")
	require.Nil(t, e.parStatus().LastError)
	require.Equal(t, uint64(4*1024), e.parStatus().InputPosition)
}

// TestTwoParallelNodesTrim (carry-in 8): src → p1 → p2 → sink, both rules
// at once: p1 trims its input to one byte before its first unreleased
// batch; p2, a parallel consumer of p1, lets p1's records be trimmed the
// same way; the sink's checkpoint lets p2's be. Everything still flows to
// the end and both ports seal to the checksum of all their output.
func TestTwoParallelNodesTrim(t *testing.T) {
	par := func() *ParallelSpec { return &ParallelSpec{MaxReplicas: 1, BatchBytes: 1024, Process: "batch"} }
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}},
		{ID: "p1", Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"}, Parallel: par()},
		{ID: "p2", Outputs: []string{"output"}, Input: &EdgeRef{Node: "p1", Port: "output"}, Parallel: par()},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "p2", Port: "output"}},
	}
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 11)
	src := checkpointSource(t, e, data)
	p1, p2 := dialReplicaOf(t, e, "p1", 0, 1), dialReplicaOf(t, e, "p2", 0, 1)
	for range 4 {
		p1.run(p1.take())
	}
	for range 3 {
		p2.run(p2.take())
	}
	sink := consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, 2*1024)
	e.trimPass()
	trimStart := func(node string) uint64 {
		in, err := batch.TrimStart(context.Background(), e.mem, batch.Key{Prefix: e.cfg.Prefix, Namespace: testNS, RunUID: testRun, Node: node})
		require.NoError(t, err)
		return in
	}
	require.Equal(t, uint64(3*1024), e.view("src", "output").Start, "p1 released four batches: 4095, at a segment start")
	require.Equal(t, uint64(2*1024), trimStart("p1"), "p2 released three: p1's batches ending at or below 3071")
	require.Equal(t, uint64(2*1024), trimStart("p2"), "the sink checkpointed 2048")

	src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	p1.run(p1.take())
	p1.runLast(p1.take())
	for range 2 {
		p2.run(p2.take())
	}
	p2.runLast(p2.take())
	expect[wire.Finish](p1)
	expect[wire.Finish](p2)
	consumeTo(e, sink, "sink", 2, uint64(len(data)))
	require.Equal(t, data, sink.input)
	for _, node := range []string{"p1", "p2"} {
		k := stream.Key{Namespace: testNS, RunUID: testRun, Node: node, Port: "output"}
		body, _, err := e.mem.Get(context.Background(), stream.SealedKey(e.cfg.Prefix, k))
		require.NoError(t, err)
		length, crc, err := stream.ParseSealedMarker(body)
		require.NoError(t, err)
		require.Equal(t, [2]uint64{uint64(len(data)), uint64(wire.CRC32C(data))}, [2]uint64{length, uint64(crc)}, node)
	}
}

// TestLeaseBelowTheTrimPointUnreleasedIsLost (fix round 1): par's input is
// trimmed past a batch par has not released (objects changed by hand, or a
// defect): the lease that meets the trim point is not taken for another
// owner's work. The store shows the batch unreleased, so the replica gets
// the final lost, the batch, the offset and the trim point named first,
// and the coordinator logs the loss once (ruling P25), naming the input.
func TestLeaseBelowTheTrimPointUnreleasedIsLost(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	logs := &logLines{}
	e := parTrimEnv(t, nodes, func(c *Config) {
		c.Logf = logs.logf
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Run: testRunName, Nodes: nodes, TrimConsumed: true}}
	})
	data := payload(6*1024, 12)
	checkpointSource(t, e, data)
	e.trimOutside(2*1024, uint64(len(data)))
	r := &replicaClient{testClient: dial(t, e.addr), tok: rtok(0, 1), features: []string{names.FeatureLost}}
	r.onMsg = r.strict
	r.helloPar()
	b := r.take()
	require.Equal(t, uint64(0), b.Start)
	r.grant(1 << 40)
	m := expect[wire.ErrorMsg](r)
	require.Equal(t, wire.KindLost, m.Kind, "%+v", m)
	require.True(t, strings.HasPrefix(m.Message, "batch [0, 1024): input offset 0 is below trim point 2048"), m.Message)
	require.Zero(t, e.parTrimStart())
	require.Eventually(t, func() bool { return logs.count(lossLine("session", parNode, 1, "src/output", m.Message)...) == 1 },
		waitFor, 10*time.Millisecond)
	require.Equal(t, 1, logs.count(lostLogPhrase), "one line per session")
}

// TestParallelTrimKeepsRecordBytes: a parallel node's records are trimmed
// to the same marker with retention.recordBytes, but the release records
// and parts of the batches whose output starts below recordBytes on a
// port stay (their cuts, commits and failure records go): the head of the
// port stays readable from them.
func TestParallelTrimKeepsRecordBytes(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parEnv(t, nodes, trimConsumedKeeping(nodes, 1024+512), shortGrace)
	data := payload(6*1024, 5)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 4 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "four batches released")
	sink := consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, 3*1024+100)
	e.trimPass()
	require.Equal(t, uint64(3*1024), e.parTrimStart(), "batches 0 to 2 end at or below 3172")
	var released, parts []string
	for _, k := range e.parKeysBelow(3 * 1024) {
		switch {
		case strings.Contains(k, "/released/"):
			released = append(released, k)
		case strings.HasSuffix(k, ".part"):
			parts = append(parts, k)
		default:
			t.Errorf("kept %s", k)
		}
	}
	require.Len(t, released, 2, "batches 0 and 1 start below 1536 on the port; batch 2 does not")
	for i, k := range released {
		out, in, ok := batch.ParseReleaseKey(k)
		require.True(t, ok)
		require.Equal(t, uint64(i*1024), out)
		require.Equal(t, uint64(i*1024), in)
	}
	require.NotEmpty(t, parts)
	var head []byte
	for _, k := range parts {
		start, ok := parseStartOf(strings.TrimPrefix(k, stream.NodePrefix(e.cfg.Prefix, testNS, testRun, parNode)+"batches/"))
		require.True(t, ok)
		require.Less(t, start, uint64(2*1024))
		body, _, err := e.mem.Get(context.Background(), k)
		require.NoError(t, err)
		head = append(head, body...)
	}
	require.Equal(t, data[:2*1024], head, "the parts hold the first two batches' output")
	e.trimPass()
	require.Len(t, e.parKeysBelow(3*1024), len(released)+len(parts), "kept by later passes")
}
