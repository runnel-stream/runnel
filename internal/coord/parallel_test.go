package coord

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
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

const parNode = "par"

// rtok is the token of slot's attempt of the parallel node.
func rtok(slot, attempt int) string { return fmt.Sprintf("%s#%d#%d", parNode, attempt, slot) }

// parNodes is src (replay) → par (parallel, with ports, default "output")
// → sink (replay, reading par's first port).
func parNodes(maxReplicas int, batchBytes uint64, ports ...string) []NodeSpec {
	if len(ports) == 0 {
		ports = []string{"output"}
	}
	return []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: parNode, Outputs: ports, Input: &EdgeRef{Node: "src", Port: "output"},
			Parallel: &ParallelSpec{MaxReplicas: maxReplicas, BatchBytes: batchBytes, Process: "batch"}},
		{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: parNode, Port: ports[0]}},
	}
}

// parEnv is newTestEnv with timers that poll the clock every millisecond and
// a batch age long enough that short batches are cut only at the sealed end.
func parEnv(t *testing.T, nodes []NodeSpec, tune ...func(*Config)) *testEnv {
	t.Helper()
	base := func(c *Config) {
		c.Sleep = func(time.Duration) { time.Sleep(time.Millisecond) }
		c.BatchAge = time.Hour
	}
	return newTestEnv(t, nodes, append([]func(*Config){base}, tune...)...)
}

// shortGrace sets a lease grace short enough that a batch held back after
// a load is free again almost at once.
func shortGrace(c *Config) { c.BatchLeaseGrace = time.Millisecond }

// withClock makes clk the server's clock.
func withClock(clk *fakeClock) func(*Config) {
	return func(c *Config) { c.Segment.Now = clk.Now }
}

func (e *testEnv) parKey() batch.Key {
	return batch.Key{Prefix: e.cfg.Prefix, Namespace: testNS, RunUID: testRun, Node: parNode}
}

// parContent returns the released output of the parallel node's port as
// stored, from its trim point (0 untrimmed).
func (e *testEnv) parContent(port string) []byte {
	e.t.Helper()
	ctx := context.Background()
	o, err := batch.OpenOutput(ctx, e.mem, e.parKey(), port, nil)
	require.NoError(e.t, err)
	var out []byte
	for off := o.TrimPoint(); off < o.End(); {
		b, err := o.ReadAt(ctx, off, 1<<20)
		require.NoError(e.t, err)
		out = append(out, b...)
		off += uint64(len(b))
	}
	return out
}

// commitMarkers lists the parallel node's commit markers.
func (e *testEnv) commitMarkers() []string {
	e.t.Helper()
	objs, err := e.mem.List(context.Background(), stream.NodePrefix(e.cfg.Prefix, testNS, testRun, parNode)+"batches/commit/")
	require.NoError(e.t, err)
	var keys []string
	for _, o := range objs {
		keys = append(keys, o.Key)
	}
	return keys
}

// second starts another server over the same store, as a second
// coordinator that believes it owns the run.
func (e *testEnv) second() *testEnv {
	e.t.Helper()
	e2 := &testEnv{t: e.t, mem: e.mem, cfg: e.cfg}
	e2.start()
	return e2
}

// source starts src and has it write data, sealed when seal is set.
func source(t *testing.T, e *testEnv, data []byte, seal bool) *testClient {
	t.Helper()
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	if len(data) > 0 {
		src.sendData(out, 0, data)
	}
	if seal {
		src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	}
	src.waitAck(out, uint64(len(data)))
	src.ping()
	return src
}

// replica speaks the shim side of a parallel node's replica.
type replicaClient struct {
	*testClient
	tok   string
	ports []string
	seq   uint64
	// holding: a BATCH was received and no COMMITTED, DROP or FINISH since.
	// Output WINDOW or ACK while not holding fails the test.
	holding bool
	// features are listed in the HELLO (nil: a shim of plan 4).
	features []string
	// finished: a FINISH came in place of a last batch's COMMITTED
	// (committedLast); the next expect[wire.Finish] returns it.
	finished bool
}

func dialReplica(t *testing.T, e *testEnv, slot, attempt int) *replicaClient {
	t.Helper()
	return dialReplicaOf(t, e, parNode, slot, attempt)
}

// dialReplicaOf connects slot's attempt of the parallel node node.
func dialReplicaOf(t *testing.T, e *testEnv, node string, slot, attempt int) *replicaClient {
	t.Helper()
	r := &replicaClient{testClient: dial(t, e.addr), tok: fmt.Sprintf("%s#%d#%d", node, attempt, slot)}
	r.onMsg = r.strict
	r.helloPar()
	return r
}

// strict checks the order of a replica's frames: no output control outside
// an execution; a BATCH resets the output controls.
func (r *replicaClient) strict(m any) {
	switch m := m.(type) {
	case *wire.Batch:
		r.holding = true
		clear(r.acks)
		clear(r.windows)
		r.inputStart, r.input, r.maxChunk, r.inputEOS = m.InputFrom, nil, 0, nil
	case *wire.Committed, *wire.Drop, *wire.Finish:
		r.holding = false
	case *wire.Window:
		if m.Port != wire.InputPort && !r.holding {
			r.t.Errorf("WINDOW %+v while holding no batch", *m)
		}
	case *wire.Ack:
		if m.Port != wire.InputPort && !r.holding {
			r.t.Errorf("ACK %+v while holding no batch", *m)
		}
	}
}

func (r *replicaClient) helloPar() *wire.HelloAck {
	r.t.Helper()
	r.send(&wire.Hello{Token: r.tok, Features: r.features})
	m := r.recv()
	ack, ok := m.(*wire.HelloAck)
	require.True(r.t, ok, "want HelloAck, got %#v", m)
	require.NotNil(r.t, ack.Parallel)
	require.Equal(r.t, "batch", ack.Parallel.Process)
	require.True(r.t, ack.HasInput)
	require.Zero(r.t, ack.Epoch)
	require.Empty(r.t, ack.Mode)
	r.ports = nil
	for i, p := range ack.Outputs {
		require.Equal(r.t, uint8(i+1), p.ID)
		require.Empty(r.t, p.Segments)
		r.ports = append(r.ports, p.Name)
	}
	return ack
}

// expect reads past ACK, WINDOW, PING and input frames to a frame of type T.
// A FINISH that committedLast read already is returned at once.
func expect[T any](r *replicaClient) *T {
	r.t.Helper()
	if f, ok := any(&wire.Finish{}).(*T); ok && r.finished {
		r.finished = false
		return f
	}
	for {
		m := r.recv()
		if isInput(m) {
			continue
		}
		switch m.(type) {
		case *wire.Ack, *wire.Window, *wire.Ping:
			continue
		}
		v, ok := m.(*T)
		require.True(r.t, ok, "want %T, got %#v", v, m)
		return v
	}
}

func (r *replicaClient) ready() {
	r.t.Helper()
	r.seq++
	r.send(&wire.Ready{Seq: r.seq})
}

// expectBatch reads to a Batch and resets the recorded input and output
// controls to the new lease.
func (r *replicaClient) expectBatch() *wire.Batch {
	r.t.Helper()
	b := expect[wire.Batch](r)
	if b.Seq > r.seq {
		r.seq = b.Seq
	}
	return b
}

func (r *replicaClient) take() *wire.Batch {
	r.t.Helper()
	r.ready()
	return r.expectBatch()
}

// in grants the input and reads it through b.End; it returns [Start, End).
func (r *replicaClient) in(b *wire.Batch) []byte {
	r.t.Helper()
	r.grant(1 << 40)
	r.waitInputAtLeast(b.End)
	return slices.Clone(r.input[b.Start-b.InputFrom : b.End-b.InputFrom])
}

func (r *replicaClient) waitInputAtLeast(end uint64) {
	r.t.Helper()
	for r.inputEnd() < end {
		m := r.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			r.t.Fatalf("waiting for input %d: %+v", end, e)
		}
	}
}

// commit sends outs[i] on port i+1 from offset 0 and the Commit, and
// returns the answer, which must be the COMMITTED: a FINISH in its place
// fails the test (for the last batch of a node that is then done, use
// commitLast).
func (r *replicaClient) commit(b *wire.Batch, outs ...[]byte) *wire.Committed {
	r.t.Helper()
	r.send(&wire.InputDone{At: b.End})
	ports := map[string]uint64{}
	for i, o := range outs {
		if len(o) > 0 {
			r.sendData(uint8(i+1), 0, o)
		}
		ports[r.ports[i]] = uint64(len(o))
	}
	r.send(&wire.Commit{Seq: b.Seq, Ports: ports})
	c := expect[wire.Committed](r)
	require.Equal(r.t, b.Seq, c.Seq)
	return c
}

// run processes b as the identity: its output on the first port is its
// input range.
func (r *replicaClient) run(b *wire.Batch) {
	r.t.Helper()
	data := r.in(b)
	require.True(r.t, r.commit(b, data).Won, "batch %d lost", b.Start)
}

// runLast is run for the last batch of a node that is then done
// (commitLast); it reports whether FINISH came in place of the COMMITTED.
func (r *replicaClient) runLast(b *wire.Batch) (finished bool) {
	r.t.Helper()
	return r.commitLast(b, r.in(b))
}

// commitLast is commit for the last batch of a node that is then done,
// which must win; it reports whether FINISH came in place of the
// COMMITTED. Either order is legal: the coordinator ends the lease before
// it queues COMMITTED (onCommit), and in between the node, done once this
// commit is durable, may queue FINISH from its own goroutine
// (replicaLoop); a shim exits 0 on FINISH in any state, so it loses only a
// COMMITTED it no longer needs. Every earlier batch must still get
// COMMITTED (a lost acknowledgement there is a defect): use commit or run
// for those.
func (r *replicaClient) commitLast(b *wire.Batch, outs ...[]byte) (finished bool) {
	r.t.Helper()
	r.sendCommit(b, outs)
	return r.committedLast(b.Seq)
}

// commitLastLoses is commitLast for a second execution of the last batch
// of a node that is then done, whose commit must lose: FINISH may come in
// place of its COMMITTED too.
func (r *replicaClient) commitLastLoses(b *wire.Batch, outs ...[]byte) (finished bool) {
	r.t.Helper()
	r.sendCommit(b, outs)
	return r.committedLastAs(b.Seq, false)
}

// sendCommit sends outs[i] on port i+1 from offset 0 and the Commit of b.
func (r *replicaClient) sendCommit(b *wire.Batch, outs [][]byte) {
	r.t.Helper()
	r.send(&wire.InputDone{At: b.End})
	ports := map[string]uint64{}
	for i, o := range outs {
		if len(o) > 0 {
			r.sendData(uint8(i+1), 0, o)
		}
		ports[r.ports[i]] = uint64(len(o))
	}
	r.send(&wire.Commit{Seq: b.Seq, Ports: ports})
}

// committedLast reads to the COMMITTED of seq, the last batch of a node
// that is then done, which must report the commit won, or to a FINISH in
// its place (see commitLast), which it reports; that FINISH is remembered,
// and the next expect[wire.Finish] returns it.
func (r *replicaClient) committedLast(seq uint64) (finished bool) {
	r.t.Helper()
	return r.committedLastAs(seq, true)
}

// committedLastAs is committedLast whose COMMITTED must report won.
func (r *replicaClient) committedLastAs(seq uint64, won bool) (finished bool) {
	r.t.Helper()
	for {
		m := r.recv()
		if isInput(m) {
			continue
		}
		switch m := m.(type) {
		case *wire.Ack, *wire.Window, *wire.Ping:
		case *wire.Committed:
			require.Equal(r.t, seq, m.Seq)
			require.Equal(r.t, won, m.Won, "the commit of seq %d: won", seq)
			return false
		case *wire.Finish:
			r.finished = true
			return true
		default:
			r.t.Fatalf("want *wire.Committed or *wire.Finish, got %#v", m)
		}
	}
}

// expectNothing listens for quiet and fails on any lease-related frame.
func (r *replicaClient) expectNothing() {
	r.t.Helper()
	for {
		require.NoError(r.t, r.conn.SetReadDeadline(time.Now().Add(quiet)))
		f, err := wire.ReadFrame(r.conn)
		if err != nil {
			var ne net.Error
			require.True(r.t, errors.As(err, &ne) && ne.Timeout(), "reading: %v", err)
			return
		}
		m, err := wire.Decode(f)
		require.NoError(r.t, err)
		r.record(m)
		switch m.(type) {
		case *wire.Ack, *wire.Window, *wire.Ping:
		default:
			if !isInput(m) {
				r.t.Fatalf("want nothing, got %#v", m)
			}
		}
	}
}

func (e *testEnv) parStatus() NodeStatus {
	e.t.Helper()
	st := e.status(parNode)
	require.NotNil(e.t, st.Parallel)
	return st
}

// TestTwoReplicasShareBatches: two replicas take five batches between them,
// each batch leased once; the output is released in input order and read
// downstream; the node is done and both replicas are told to finish.
func TestTwoReplicasShareBatches(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	data := payload(500, 3)
	source(t, e, data, true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	leased := map[uint64]int{}
	var got []*wire.Batch
	take := func(r *replicaClient) *wire.Batch {
		b := r.take()
		leased[b.Start]++
		got = append(got, b)
		return b
	}
	b0, b1 := take(r0), take(r1)
	r0.run(b0)
	r1.run(b1)
	b2, b3 := take(r0), take(r1)
	r0.run(b2)
	r1.run(b3)
	b4 := take(r0)
	r1.ready() // nothing is left to cut: it waits
	r0.runLast(b4)
	expect[wire.Finish](r0)
	expect[wire.Finish](r1)

	for _, start := range []uint64{0, 100, 200, 300, 400} {
		require.Equal(t, 1, leased[start], "batch %d", start)
	}
	for _, b := range got {
		require.Equal(t, b.Start+100, b.End)
		require.Equal(t, max(b.Start, 1)-1, b.InputFrom)
		require.Equal(t, map[string]uint64{"output": 0}, b.Durable)
	}
	require.Equal(t, data, e.parContent("output"))
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(500)
	require.Equal(t, data, sink.input)
	require.Equal(t, uint64(500), sink.waitInputEOS())
	st := e.parStatus()
	require.True(t, st.Done)
	require.Equal(t, []PortStatus{{Name: "output", Durable: 500, Released: 500, Sealed: true}}, st.Ports)
	require.Equal(t, uint64(500), st.InputPosition)
}

// TestCutRules: a full batch when batchBytes are released; a short one only
// after BatchAge, or at once when the input is sealed; otherwise the
// replica waits.
func TestCutRules(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(1, 100), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 50, SegmentAge: time.Hour, Now: clk.Now}
		c.BatchAge = time.Second
	})
	src := source(t, e, payload(250, 1), false)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	require.Equal(t, [2]uint64{0, 100}, [2]uint64{b.Start, b.End})
	r.run(b)
	b = r.take()
	require.Equal(t, [2]uint64{100, 200}, [2]uint64{b.Start, b.End})
	r.run(b)

	r.ready()
	r.expectNothing()
	clk.Advance(999 * time.Millisecond)
	r.expectNothing()
	clk.Advance(time.Millisecond)
	b = r.expectBatch()
	require.Equal(t, [2]uint64{200, 250}, [2]uint64{b.Start, b.End})
	r.run(b)

	src.sendData(out, 250, payload(30, 9))
	src.send(&wire.EOS{Port: out, Bytes: 280})
	src.waitAck(out, 280)
	b = r.take()
	require.Equal(t, [2]uint64{250, 280}, [2]uint64{b.Start, b.End})
	r.runLast(b)
	expect[wire.Finish](r)
	require.True(t, e.parStatus().Done)
}

// TestOrderedRelease: batch 1 commits before batch 0: nothing is released
// until batch 0 commits, then both, in input order.
func TestOrderedRelease(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	data := payload(200, 5)
	source(t, e, data, true)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0, b1 := r0.take(), r1.take()
	require.Equal(t, uint64(100), b1.Start)
	r1.run(b1)
	sink.expectNoInput()
	st := e.parStatus()
	require.Zero(t, st.Ports[0].Released)
	require.Zero(t, st.InputPosition)
	r0.runLast(b0)
	sink.waitInput(200)
	require.Equal(t, data, sink.input)
	require.Equal(t, uint64(200), sink.waitInputEOS())
}

func TestSlotOutOfRangeRefused(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	for _, slot := range []int{2, -1, 64} {
		c := dial(t, e.addr)
		c.send(&wire.Hello{Token: rtok(slot, 1)})
		msg := c.expectError(wire.KindAuth)
		require.Contains(t, msg.Message, "slot", slot)
	}
	dialReplica(t, e, 1, 1).ping()
}

// TestSlotRefusalIsLogged: a replica HELLO refused for its slot (beyond
// maxReplicas, or a pod without the replica label: slot -1) is logged
// once, like the authenticator's refusals, naming the run, node, slot and
// attempt.
func TestSlotRefusalIsLogged(t *testing.T) {
	var (
		mu    sync.Mutex
		lines []string
	)
	e := parEnv(t, parNodes(2, 100), func(c *Config) {
		c.Logf = func(format string, args ...any) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, fmt.Sprintf(format, args...))
		}
	})
	for _, slot := range []int{2, -1} {
		c := dial(t, e.addr)
		c.send(&wire.Hello{Token: rtok(slot, 3)})
		c.expectError(wire.KindAuth)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{
		fmt.Sprintf("refused a HELLO: %q", fmt.Sprintf("replica slot 2 is outside 0..1 of node %s/%s/par (attempt 3)", testNS, testRun)),
		fmt.Sprintf("refused a HELLO: %q", fmt.Sprintf("replica slot -1 is outside 0..1 of node %s/%s/par (attempt 3)", testNS, testRun)),
	}, lines)
}

// TestNewerAttemptReplacesOnlyItsSlot: a newer attempt of slot 0 supersedes
// slot 0's session; slot 1's is untouched; the older attempt cannot return.
func TestNewerAttemptReplacesOnlyItsSlot(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0b := dialReplica(t, e, 0, 2)
	r0.expectError(wire.KindSuperseded)
	r1.ping()
	r0b.ping()
	old := dial(t, e.addr)
	old.send(&wire.Hello{Token: rtok(0, 1)})
	old.expectError(wire.KindSuperseded)
	r1.ping()
	require.Equal(t, []int{0, 1}, e.parStatus().Parallel.Connected)
	require.Equal(t, 2, e.parStatus().Attempt)
}

func TestCommitForBatchNotHeld(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	r0.send(&wire.Commit{Seq: 1})
	r0.expectError(wire.KindProtocol)

	r1 := dialReplica(t, e, 1, 1)
	b := r1.take()
	r1.in(b)
	r1.send(&wire.Commit{Seq: b.Seq + 1})
	r1.expectError(wire.KindProtocol)
	require.Empty(t, e.commitMarkers())
}

func TestCommitLengthMismatch(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	r.sendData(1, 0, payload(50, 2))
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 60}})
	r.expectError(wire.KindProtocol)
	require.Empty(t, e.commitMarkers())
}

// TestHeldClaimOfAnotherSlotsBatch: a Ready{Held} naming a batch leased to
// another slot is answered Drop; that lease and its output are untouched.
func TestHeldClaimOfAnotherSlotsBatch(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.in(b)
	mine := payload(50, 7)
	r0.sendData(1, 0, mine)

	r1 := dialReplica(t, e, 1, 1)
	r1.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
		InputReceived: b.End, Sent: map[string]uint64{"output": 10}}})
	d := expect[wire.Drop](r1)
	require.Equal(t, b.Seq, d.Seq)
	require.Equal(t, []int{0}, e.parStatus().Parallel.Busy)

	r0.send(&wire.InputDone{At: b.End})
	r0.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 50}})
	r0.committedLast(b.Seq)
	expect[wire.Finish](r0)
	expect[wire.Finish](r1)
	require.Equal(t, mine, e.parContent("output"))
}

// TestSecondExecutionLoses: two coordinators briefly both serve the run
// and lease the same batch; the first commit wins, the second is answered
// Committed{Won: false}, and the output is the first's.
func TestSecondExecutionLoses(t *testing.T) {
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
	require.Equal(t, b0.Start, b1.Start)
	r1.in(b1)

	first, second := payload(70, 1), payload(30, 2)
	r0.commitLast(b0, first)
	r1.commitLastLoses(b1, second)
	expect[wire.Finish](r0)
	expect[wire.Finish](r1)
	require.Equal(t, first, e.parContent("output"))
	c, err := batch.LoadCommit(context.Background(), e.mem, e.parKey(), 0)
	require.NoError(t, err)
	require.Equal(t, batch.Execution{Slot: 0, Attempt: 1, Seq: b0.Seq}, c.Execution)
}

// TestReconnectKeepsLease: a replica that returns within the grace with
// Held gets its batch back with the durable output as recorded, and no
// other replica is given it meanwhile.
func TestReconnectKeepsLease(t *testing.T) {
	e := parEnv(t, parNodes(2, 100), func(c *Config) { c.Segment = slowSegments })
	data := payload(200, 4)
	source(t, e, data, true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	outA := payload(1500, 8)
	r0.sendData(1, 0, outA)
	r0.waitAck(1, 1024)
	r0.close()

	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, uint64(100), b1.Start)
	r1.run(b1)
	r1.ready()
	r1.expectNothing()

	r0 = dialReplica(t, e, 0, 1)
	r0.send(&wire.Ready{Seq: b0.Seq + 1, Held: &wire.Held{Start: b0.Start, End: b0.End, Seq: b0.Seq,
		InputReceived: 100, Sent: map[string]uint64{"output": 1500}}})
	b := r0.expectBatch()
	require.Equal(t, wire.Batch{Start: 0, End: 100, Seq: b0.Seq, InputFrom: 100,
		Durable: map[string]uint64{"output": 1024}}, *b)
	r0.sendData(1, 1024, outA[1024:])
	r0.send(&wire.InputDone{At: 100})
	r0.send(&wire.Commit{Seq: b0.Seq, Ports: map[string]uint64{"output": 1500}})
	r0.committedLast(b0.Seq)
	expect[wire.Finish](r0)
	expect[wire.Finish](r1)
	require.Equal(t, append(slices.Clone(outA), data[100:]...), e.parContent("output"))
}

// TestLeaseLapses: without a reconnect the lease ends BatchLeaseGrace after
// the session ended, and another slot gets the batch.
func TestLeaseLapses(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk), func(c *Config) { c.BatchLeaseGrace = 30 * time.Second })
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session of slot 0 ended")
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	r1.expectNothing()
	clk.Advance(29 * time.Second)
	r1.expectNothing()
	require.Equal(t, []int{0}, e.parStatus().Parallel.Busy)
	clk.Advance(time.Second)
	b := r1.expectBatch()
	require.Equal(t, b0.Start, b.Start)
	r1.runLast(b)
	expect[wire.Finish](r1)
}

// TestDeathBetweenStepsOfACommit: the store fails for good at one point of
// a commit, the server is stopped there, and a fresh server on the same
// store finishes with exactly the expected output on both ports.
func TestDeathBetweenStepsOfACommit(t *testing.T) {
	for _, point := range []struct {
		name, event string
		port        int
	}{
		{"after parts before marker", "commit", -1},
		{"after marker before release", "committed", -1},
		{"after first port's release", "released", 0},
	} {
		t.Run(point.name, func(t *testing.T) {
			var armed atomic.Bool
			boom := errors.New("store down")
			e := parEnv(t, parNodes(1, 100, "output", "err"), func(c *Config) {
				mem := c.Store.(*objstore.Mem)
				c.batchHook = func(event string, port int) {
					if event == point.event && port == point.port && armed.CompareAndSwap(false, true) {
						mem.FailNext("put", 1<<30, boom)
					}
				}
			})
			source(t, e, payload(100, 1), true)
			r := dialReplica(t, e, 0, 1)
			b := r.take()
			r.in(b)
			outA, outB := payload(1500, 2), payload(300, 3)
			r.send(&wire.InputDone{At: b.End})
			r.sendData(1, 0, outA)
			r.sendData(2, 0, outB)
			lens := map[string]uint64{"output": 1500, "err": 300}
			r.send(&wire.Commit{Seq: b.Seq, Ports: lens})
			if point.event != "commit" {
				require.True(t, expect[wire.Committed](r).Won)
			}
			e.eventually(armed.Load, "store failed at "+point.event)
			ctx, cancel := context.WithTimeout(context.Background(), waitFor)
			defer cancel()
			require.NoError(t, e.srv.Shutdown(ctx)) // the server dies here
			e.mem.FailNext("put", 0, nil)
			e.start()

			r = dialReplica(t, e, 0, 1)
			if point.event == "commit" {
				require.Empty(t, e.commitMarkers())
				r.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
					InputReceived: b.End, Sent: lens}})
				nb := r.expectBatch()
				require.Equal(t, lens, nb.Durable)
				r.send(&wire.Commit{Seq: b.Seq, Ports: lens})
				r.committedLast(b.Seq)
			}
			expect[wire.Finish](r)
			require.Equal(t, outA, e.parContent("output"))
			require.Equal(t, outB, e.parContent("err"))
			st := e.parStatus()
			require.True(t, st.Done)
			require.Equal(t, []PortStatus{{Name: "output", Durable: 1500, Released: 1500, Sealed: true},
				{Name: "err", Durable: 300, Released: 300, Sealed: true}}, st.Ports)
		})
	}
}

// TestInputBeyondEndIsDelivered: the input of a batch goes on past End,
// for a record that crosses the cut, until the replica sends InputDone.
func TestInputBeyondEndIsDelivered(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	data := payload(250, 1)
	src := source(t, e, data, false)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	require.Equal(t, uint64(100), b.End)
	r.grant(1 << 40)
	r.waitInputAtLeast(250)
	require.Equal(t, data, r.input)
	r.send(&wire.InputDone{At: 180})
	r.ping()
	src.sendData(out, 250, payload(100, 2))
	src.waitAck(out, 350)
	r.expectNoInput()
}

// TestLagLimitDoesNotBlockALongRecord: lag limit 4 KiB and batches of 4 KiB:
// a 10 KiB record is granted to the producer while the batch in which it
// begins waits for its end, and the batch commits.
func TestLagLimitDoesNotBlockALongRecord(t *testing.T) {
	lim := uint64(4096)
	nodes := parNodes(1, 4096)
	nodes[1].Input.LagLimit = &lim
	e := parEnv(t, nodes, func(c *Config) { c.ProducerWindow = 1024 })
	record := append(bytes.Repeat([]byte("x"), 10240), '\n')
	n := uint64(len(record))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	var sent uint64
	send := func() { // up to the window, until it stops rising
		for sent < n {
			if src.windows[out] <= sent {
				src.settle()
				if src.windows[out] <= sent {
					return
				}
			}
			w := min(src.windows[out], n)
			src.sendData(out, sent, record[sent:w])
			sent = w
			src.waitAck(out, sent)
		}
	}
	send()
	require.Less(t, sent, n, "the lag limit holds the producer while nothing consumes")
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	require.Equal(t, [2]uint64{0, 4096}, [2]uint64{b.Start, b.End})
	r.grant(1 << 40)
	for sent < n {
		r.waitInputAtLeast(sent)
		src.waitWindow(out, sent+1)
		send()
	}
	r.waitInputAtLeast(n)
	require.Equal(t, record, r.input)
	r.send(&wire.InputDone{At: n})
	result := []byte("one long record\n") // within the 1 KiB output window
	require.True(t, r.commit(b, result).Won)
	src.send(&wire.EOS{Port: out, Bytes: n})
	b = r.take()
	r.in(b)
	r.commit(b, nil)
	b = r.take() // the node's last batch
	r.in(b)
	r.commitLast(b, nil)
	expect[wire.Finish](r)
	require.Equal(t, result, e.parContent("output"))
}

// TestEmptyInput: an input sealed at 0: the outputs are sealed empty, the
// node is done, and every replica, also one that comes later, is told to
// finish.
func TestEmptyInput(t *testing.T) {
	e := parEnv(t, parNodes(2, 100, "output", "err"))
	source(t, e, nil, true)
	r0 := dialReplica(t, e, 0, 1)
	expect[wire.Finish](r0)
	st := e.parStatus()
	require.True(t, st.Done)
	require.Equal(t, []PortStatus{{Name: "output", Sealed: true}, {Name: "err", Sealed: true}}, st.Ports)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.Zero(t, sink.waitInputEOS())

	r1 := dialReplica(t, e, 1, 1)
	expect[wire.Finish](r1)
	r1.ready()
	expect[wire.Finish](r1)
	require.Empty(t, e.parContent("output"))
}

// TestParallelStatus: backlog, batch counts, busy and connected slots at
// three moments.
func TestParallelStatus(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(500, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0 := r0.take()
	clk.Advance(42 * time.Second)
	require.Equal(t, &ParallelStatus{Backlog: 500, Committed: 0, Running: 1, OldestRunningSeconds: 42,
		Busy: []int{0}, Connected: []int{0, 1}}, e.parStatus().Parallel)

	b1 := r1.take()
	r1.run(b1)
	require.Equal(t, &ParallelStatus{Backlog: 400, Committed: 1, Running: 1, OldestRunningSeconds: 42,
		Busy: []int{0}, Connected: []int{0, 1}}, e.parStatus().Parallel)

	r0.run(b0)
	e.eventually(func() bool { return e.parStatus().InputPosition == 200 }, "both batches released")
	st := e.parStatus()
	require.Equal(t, &ParallelStatus{Backlog: 300, Committed: 2, Running: 0,
		Busy: []int{}, Connected: []int{0, 1}}, st.Parallel)
	require.Equal(t, uint64(200), st.InputPosition)
	require.Equal(t, uint64(200), st.Ports[0].Released)
	require.False(t, st.Done)
	require.True(t, st.Connected)
}

// TestDownstreamReadsParallelOutput: a replay consumer of the node's port
// receives the bytes as they are released and its EOS after the seal.
func TestDownstreamReadsParallelOutput(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	data := payload(300, 6)
	source(t, e, data, true)
	sink := dial(t, e.addr)
	ack := sink.hello(token("sink", 1), false)
	require.Zero(t, ack.InputStart)
	sink.grant(1 << 20)
	r := dialReplica(t, e, 0, 1)
	for i := range 3 {
		sink.expectNoInput()
		if i < 2 {
			r.run(r.take())
		} else {
			r.runLast(r.take())
		}
		sink.waitInput(uint64(100 * (i + 1)))
	}
	require.Equal(t, data, sink.input)
	require.Equal(t, uint64(300), sink.waitInputEOS())
	expect[wire.Finish](r)
}

func TestUnknownPortInCommit(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"nope": 0}})
	r.expectError(wire.KindProtocol)
	require.Empty(t, e.commitMarkers())
}

func TestOutputOffsetGapIsProtocolError(t *testing.T) {
	for name, frames := range map[string][]wire.Data{
		"gap":     {{Port: 1, Offset: 10, Bytes: []byte("x")}},
		"rewrite": {{Port: 1, Offset: 0, Bytes: []byte("abc")}, {Port: 1, Offset: 1, Bytes: []byte("b")}},
		"port":    {{Port: 2, Offset: 0, Bytes: []byte("x")}},
	} {
		t.Run(name, func(t *testing.T) {
			e := parEnv(t, parNodes(1, 100))
			source(t, e, payload(100, 1), true)
			r := dialReplica(t, e, 0, 1)
			r.take()
			for _, f := range frames {
				r.send(&f)
			}
			r.expectError(wire.KindProtocol)
		})
	}
	t.Run("no lease", func(t *testing.T) {
		e := parEnv(t, parNodes(1, 100))
		r := dialReplica(t, e, 0, 1)
		r.send(&wire.Data{Port: 1, Offset: 0, Bytes: []byte("x")})
		r.expectError(wire.KindProtocol)
	})
}

// TestReleaseWritesEveryPort: a batch with output on one of two ports gets
// a release record on both.
func TestReleaseWritesEveryPort(t *testing.T) {
	e := parEnv(t, parNodes(1, 100, "output", "err"))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	r.commitLast(b, payload(10, 1))
	expect[wire.Finish](r)
	for _, port := range []string{"output", "err"} {
		objs, err := e.mem.List(context.Background(), batch.ReleasedPrefix(e.parKey(), port))
		require.NoError(t, err)
		require.Len(t, objs, 1, port)
	}
	require.Equal(t, []PortStatus{{Name: "output", Durable: 10, Released: 10, Sealed: true},
		{Name: "err", Sealed: true}}, e.parStatus().Ports)
}

// TestOutputLagLimitHoldsLeases: no new batch is handed out while released
// output is more than the lag limit ahead of a downstream consumer; a
// running batch still commits.
func TestOutputLagLimitHoldsLeases(t *testing.T) {
	lim := uint64(100)
	nodes := parNodes(2, 100)
	nodes[2].Input.LagLimit = &lim
	e := parEnv(t, nodes)
	source(t, e, payload(400, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	b0, b1 := r0.take(), r1.take()
	r0.in(b0)
	require.True(t, r0.commit(b0, payload(150, 1)).Won)
	r1.in(b1)
	require.True(t, r1.commit(b1, payload(150, 2)).Won)
	r0.ready()
	r0.expectNothing()

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(300)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 300})
	b2 := r0.expectBatch()
	require.Equal(t, uint64(200), b2.Start)
}

// TestNewerAttemptFreesLeaseAtOnce: the lease of a superseded attempt is
// free at once, not after the grace.
func TestNewerAttemptFreesLeaseAtOnce(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	r1.expectNothing()
	dialReplica(t, e, 0, 2)
	r0.expectError(wire.KindSuperseded)
	b := r1.expectBatch()
	require.Equal(t, b0.Start, b.Start)
}

func TestRunEvictionClosesAllReplicaSessions(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(100, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0.take()
	r1.ready()
	r1.expectNothing()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, e.srv.Evict(ctx, testNS, testRun))
	r0.expectError(wire.KindNotOwner)
	r1.expectError(wire.KindNotOwner)
	require.Nil(t, e.srv.lookupRun(testNS, testRun))
}

// TestReadySeqMustGrow: a Ready whose Seq is older than the newest one the
// attempt used is a protocol error; the newest one repeated after its lease
// ended is answered DROP.
func TestReadySeqMustGrow(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(300, 1), true)
	r := dialReplica(t, e, 0, 1)
	r.run(r.take())
	b := r.take()
	r.run(b)
	r.send(&wire.Ready{Seq: b.Seq})
	require.Equal(t, b.Seq, expect[wire.Drop](r).Seq)
	r.send(&wire.Ready{Seq: b.Seq - 1})
	r.expectError(wire.KindProtocol)
}

// TestReadyRepeatedAfterLeaseGone: a replica that lost its BATCH and
// reconnects only after the lease is gone, freed after its grace or ended
// by the time limit, is answered DROP for its repeated READY; the session
// stays usable and READY with the next Seq gets the batch. The time limit
// charges the batch once.
func TestReadyRepeatedAfterLeaseGone(t *testing.T) {
	lost := func(t *testing.T, e *testEnv, clk *fakeClock, advance time.Duration) *replicaClient {
		t.Helper()
		source(t, e, payload(100, 1), true)
		r := dialReplica(t, e, 0, 1)
		r.ready()
		e.eventually(func() bool { return e.parStatus().Parallel.Running == 1 }, "batch handed out")
		r.close()
		e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
		clk.Advance(advance)
		e.eventually(func() bool { return e.parStatus().Parallel.Running == 0 }, "lease gone")
		r = dialReplica(t, e, 0, 1)
		r.send(&wire.Ready{Seq: 1})
		require.Equal(t, uint64(1), expect[wire.Drop](r).Seq)
		r.seq = 1
		b := r.take()
		require.Equal(t, uint64(2), b.Seq)
		require.Equal(t, uint64(0), b.Start)
		r.runLast(b)
		expect[wire.Finish](r)
		return r
	}
	t.Run("grace", func(t *testing.T) {
		clk := newFakeClock()
		e := parEnv(t, parNodes(1, 100), withClock(clk))
		lost(t, e, clk, e.srv.cfg.BatchLeaseGrace)
		require.Empty(t, e.failures())
	})
	t.Run("time limit", func(t *testing.T) {
		clk := newFakeClock()
		nodes := parNodes(1, 100)
		nodes[1].Parallel.BatchTimeout = time.Minute
		e := parEnv(t, nodes, withClock(clk), func(c *Config) { c.BatchLeaseGrace = time.Hour })
		lost(t, e, clk, time.Minute)
		require.Equal(t, map[uint64][]batch.Execution{0: {exec(0, 1, 1)}}, e.failures())
	})
}

// TestReadyRepeatedAfterLostBatch: a replica whose connection broke after
// its batch was handed out, before it read the BATCH, repeats its READY on
// reconnecting and gets that lease back, not an error.
func TestReadyRepeatedAfterLostBatch(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(200, 1), true)
	r := dialReplica(t, e, 0, 1)
	r.ready()
	e.eventually(func() bool { return e.parStatus().Parallel.Running == 1 }, "batch handed out")
	r.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	r = dialReplica(t, e, 0, 1)
	r.send(&wire.Ready{Seq: 1})
	b := r.expectBatch()
	require.Equal(t, wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 0}}, *b)
	r.run(b)
	require.Equal(t, int64(0), e.parStatus().Parallel.Running)
}

// TestHeldRejects: a Held that does not name a cut batch, or names one
// that is committed, is answered Drop; unknown ports in Sent are a
// protocol error.
func TestHeldRejects(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.run(b)
	for _, h := range []wire.Held{
		{Start: 0, End: 100, Seq: 9},   // committed
		{Start: 0, End: 50, Seq: 9},    // not the cut
		{Start: 500, End: 600, Seq: 9}, // no such batch
	} {
		r0.send(&wire.Ready{Seq: 10, Held: &h})
		require.Equal(t, uint64(9), expect[wire.Drop](r0).Seq)
	}
	r0.send(&wire.Ready{Seq: 10, Held: &wire.Held{Start: 100, End: 200, Seq: 9, Sent: map[string]uint64{"nope": 1}}})
	r0.expectError(wire.KindProtocol)
}

// TestBrokenOutputStopsNode: a release that meets another body at its key
// breaks the output: the node's sessions end with ERROR{store}, the error
// is kept in the status and nothing more is leased.
func TestBrokenOutputStopsNode(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b := r0.take()
	r0.in(b)
	key := batch.ReleasedPrefix(e.parKey(), "output") + fmt.Sprintf("%020d.%020d", 0, 0)
	body := []byte(`{"other":true}`)
	require.NoError(t, e.mem.PutIfAbsent(context.Background(), key, body, wire.CRC32C(body)))
	r0.send(&wire.InputDone{At: b.End})
	r0.sendData(1, 0, []byte("abc"))
	r0.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 3}})
	for {
		m := r0.recv()
		if em, ok := m.(*wire.ErrorMsg); ok {
			require.Equal(t, wire.KindStore, em.Kind)
			require.Contains(t, em.Message, "another body")
			break
		}
	}
	st := e.parStatus()
	require.NotNil(t, st.LastError)
	require.Equal(t, wire.KindStore, st.LastError.Kind)
	r1 := dial(t, e.addr)
	r1.send(&wire.Hello{Token: rtok(1, 1)})
	r1.expectError(wire.KindStore)
}

// fail reports b failed and waits until the server acted on it.
func (r *replicaClient) fail(b *wire.Batch) {
	r.t.Helper()
	r.send(&wire.BatchFailed{Seq: b.Seq, ExitCode: 1})
	r.ping() // frames of the execution queued before it was acted on come first
	r.holding = false
}

// TestWindowNeverBeforeBatch: an execution's output WINDOW never precedes
// its BATCH. A PING round trip right before each lease keeps the writer
// busy, and writerHook holds it between draining the ordered frames and
// writing the controls, the moment that once let the WINDOW overtake the
// BATCH; the strict client fails on it.
func TestWindowNeverBeforeBatch(t *testing.T) {
	e := parEnv(t, parNodes(1, 100, "output", "err"), func(c *Config) {
		c.writerHook = func() { time.Sleep(200 * time.Microsecond) }
	})
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	for range 300 {
		r.ready()
		r.send(&wire.Ping{})
		var (
			b    *wire.Batch
			pong bool
		)
		for b == nil || !pong { // in either order
			switch m := r.recv().(type) {
			case *wire.Batch:
				b = m
			case *wire.Ping:
				pong = true
			case *wire.ErrorMsg:
				t.Fatalf("%+v", m)
			}
		}
		require.Equal(t, uint64(0), b.Start)
		r.fail(b)
	}
}

// TestPartConflictEndsSession: a part that exists with other bytes ends
// the session with ERROR{store}; the lease waits in its grace, the
// reconnect with Held is given the stored parts as durable, and the batch
// commits.
func TestPartConflictEndsSession(t *testing.T) {
	e := parEnv(t, parNodes(1, 100), func(c *Config) { c.Segment = slowSegments })
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	other := []byte("0123456789")
	ex := batch.Execution{Slot: 0, Attempt: 1, Seq: b.Seq}
	require.NoError(t, batch.PutPart(context.Background(), e.mem, e.parKey(), b.Start, ex, "output", 0, other))
	data := payload(1500, 3)
	r.sendData(1, 0, data)
	msg := r.expectError(wire.KindStore)
	require.Contains(t, msg.Message, "conflict")
	require.Empty(t, e.commitMarkers())

	r = dialReplica(t, e, 0, 1)
	r.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq,
		InputReceived: b.End, Sent: map[string]uint64{"output": 1500}}})
	nb := r.expectBatch()
	require.Equal(t, map[string]uint64{"output": 10}, nb.Durable)
	r.sendData(1, 10, data[10:])
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 1500}})
	r.committedLast(b.Seq)
	expect[wire.Finish](r)
	require.Equal(t, append(slices.Clone(other), data[10:]...), e.parContent("output"))
}

// TestCommitConflictEndsSession: a commit marker of the same execution with
// other content ends the session with ERROR{store} and stays as it was.
func TestCommitConflictEndsSession(t *testing.T) {
	e := parEnv(t, parNodes(1, 100))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	ex := batch.Execution{Slot: 0, Attempt: 1, Seq: b.Seq}
	_, won, err := batch.CommitBatch(context.Background(), e.mem, e.parKey(), b.Start, batch.Commit{Execution: ex})
	require.NoError(t, err)
	require.True(t, won)
	r.send(&wire.InputDone{At: b.End})
	r.sendData(1, 0, []byte("hello"))
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": 5}})
	msg := r.expectError(wire.KindStore)
	require.Contains(t, msg.Message, "conflict")
	c, err := batch.LoadCommit(context.Background(), e.mem, e.parKey(), b.Start)
	require.NoError(t, err)
	require.Empty(t, c.Ports)
}

// TestCommitDropsTheOtherHolder: a newer attempt frees the old attempt's
// lease, the batch goes to another slot, and the old attempt's COMMIT,
// already under way, wins: the other slot is sent DROP and no longer holds
// the batch.
func TestCommitDropsTheOtherHolder(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	e := parEnv(t, parNodes(2, 100), func(c *Config) {
		c.batchHook = func(event string, _ int) {
			if event == "commit" && once.CompareAndSwap(false, true) {
				close(entered)
				<-release
			}
		}
	})
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	r0.send(&wire.InputDone{At: b0.End})
	r0.sendData(1, 0, []byte("first"))
	r0.send(&wire.Commit{Seq: b0.Seq, Ports: map[string]uint64{"output": 5}})
	<-entered

	r1 := dialReplica(t, e, 1, 1)
	r1.ready()
	newer := &replicaClient{testClient: dial(t, e.addr), tok: rtok(0, 2)}
	newer.onMsg = newer.strict
	newer.send(&wire.Hello{Token: newer.tok}) // answered once the old session is quiet
	b1 := r1.expectBatch()
	require.Equal(t, b0.Start, b1.Start)
	r1.in(b1)
	close(release)
	d := expect[wire.Drop](r1)
	require.Equal(t, b1.Seq, d.Seq)
	e.eventually(func() bool {
		ps := e.parStatus().Parallel
		return ps.Running == 0 && len(ps.Busy) == 0
	}, "the other holder no longer holds the batch")
	// What the dropped execution still sends is ignored.
	r1.send(&wire.InputDone{At: b1.End})
	r1.send(&wire.Commit{Seq: b1.Seq})
	expect[wire.Finish](r1)
	m := newer.recv()
	_, ok := m.(*wire.HelloAck)
	require.True(t, ok, "%#v", m)
	expect[wire.Finish](newer)
	require.Equal(t, []byte("first"), e.parContent("output"))
}

// TestHeldBelowKnownSeqRefused: a claim with a Seq older than one the slot's
// attempt already used is a protocol error, not a way to pick a cut out of
// order.
func TestHeldBelowKnownSeqRefused(t *testing.T) {
	e := parEnv(t, parNodes(2, 100))
	source(t, e, payload(200, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0.fail(r0.take()) // batch 0 as execution 1 of slot 0
	b := r1.take()     // batch 0 again, by slot 1
	require.Equal(t, uint64(0), b.Start)
	require.Equal(t, uint64(100), r0.take().Start) // execution 2 of slot 0
	r1.fail(b)                                     // batch 0 is free
	r0.close()
	e.eventually(func() bool { return slices.Equal(e.parStatus().Parallel.Connected, []int{1}) }, "slot 0 gone")
	r0 = dialReplica(t, e, 0, 1)
	r0.send(&wire.Ready{Seq: 3, Held: &wire.Held{Start: 0, End: 100, Seq: 1, InputReceived: 0}})
	msg := r0.expectError(wire.KindProtocol)
	require.Contains(t, msg.Message, "older")
}

// hideCommit is a store whose Get does not find one commit marker that its
// List shows.
type hideCommit struct {
	objstore.Store
	key string
}

func (h hideCommit) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if key == h.key {
		return nil, 0, fmt.Errorf("%w: %s", objstore.ErrNotFound, key)
	}
	return h.Store.Get(ctx, key)
}

// TestMissingCommitMarkerBreaksNode: a batch Load lists as committed whose
// marker is then not found is an inconsistent store: the node stops, its
// sessions end with ERROR{store} and the error is in its status.
func TestMissingCommitMarkerBreaksNode(t *testing.T) {
	key := stream.NodePrefix("p", testNS, testRun, parNode) + fmt.Sprintf("batches/commit/%020d", 0)
	e := parEnv(t, parNodes(1, 100), func(c *Config) { c.Store = hideCommit{Store: c.Store, key: key} })
	ctx := context.Background()
	_, err := batch.Cut(ctx, e.mem, e.parKey(), batch.Range{Start: 0, End: 100})
	require.NoError(t, err)
	_, _, err = batch.CommitBatch(ctx, e.mem, e.parKey(), 0, batch.Commit{Execution: batch.Execution{Slot: 0, Attempt: 1, Seq: 1}})
	require.NoError(t, err)
	source(t, e, payload(100, 1), true)
	r := &replicaClient{testClient: dial(t, e.addr), tok: rtok(0, 1)}
	r.send(&wire.Hello{Token: r.tok})
	for {
		m := r.recv()
		if em, ok := m.(*wire.ErrorMsg); ok {
			require.Equal(t, wire.KindStore, em.Kind)
			require.Contains(t, em.Message, "commit marker")
			break
		}
	}
	e.eventually(func() bool {
		st, ok := e.srv.NodeStatus(testNS, testRun, parNode)
		return ok && st.LastError != nil && st.LastError.Kind == wire.KindStore
	}, "error in the status")
}

// TestPartAgeFlush: buffered output becomes a part, and is ACKed, once its
// oldest byte is SegmentAge old, without a commit.
func TestPartAgeFlush(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(1, 100), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Second, Now: clk.Now}
	})
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	r.sendData(1, 0, []byte("0123456789"))
	r.ping()
	r.expectNothing()
	require.Zero(t, r.acks[1])
	clk.Advance(time.Second)
	r.waitAck(1, 10)
	require.True(t, e.exists(batch.PartKey(e.parKey(), b.Start, batch.Execution{Slot: 0, Attempt: 1, Seq: b.Seq}, "output", 0)))
}

// TestHeldInputReceivedOutOfRange: a claim whose InputReceived is before
// the batch's byte before Start is a protocol error; one beyond the input
// this coordinator has released is answered with the retryable store
// error (its view of the input may be behind; see
// TestHeldBeyondStaleInputViewIsRetried).
func TestHeldInputReceivedOutOfRange(t *testing.T) {
	for name, tc := range map[string]struct {
		at   uint64
		kind string
	}{"before": {50, wire.KindProtocol}, "beyond": {500, wire.KindStore}} {
		at := tc.at
		t.Run(name, func(t *testing.T) {
			e := parEnv(t, parNodes(1, 100))
			source(t, e, payload(200, 1), true)
			r := dialReplica(t, e, 0, 1)
			r.run(r.take())
			b := r.take()
			require.Equal(t, uint64(100), b.Start)
			r.close()
			e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
			r = dialReplica(t, e, 0, 1)
			r.send(&wire.Ready{Seq: b.Seq + 1, Held: &wire.Held{Start: b.Start, End: b.End, Seq: b.Seq, InputReceived: at}})
			r.expectError(tc.kind)
		})
	}
}

// TestHeldBeyondStaleInputViewIsRetried: two coordinators own the run. src
// wrote 50 bytes through A, then the rest through B, where slot 0 took
// batch [0, 100) and received all of it. Slot 0 reconnects to A, whose
// view of src's output still ends at 50, and claims the batch with
// InputReceived 100. That is a stale view, not a protocol violation: the
// answer is the retryable store error, and once A's view has caught up the
// same claim is granted.
func TestHeldBeyondStaleInputViewIsRetried(t *testing.T) {
	a := parEnv(t, parNodes(1, 100), func(c *Config) { c.Segment.RefreshInterval = time.Hour })
	b := a.second()
	data := payload(200, 1)
	src := dial(t, a.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, data[:50])
	src.waitAck(out, 50)
	src.close()
	src = dial(t, b.addr)
	require.EqualValues(t, 50, src.hello(token("src", 1), true).Outputs[0].Durable)
	src.sendData(out, 50, data[50:])
	src.send(&wire.EOS{Port: out, Bytes: 200})
	src.waitAck(out, 200)

	r := dialReplica(t, b, 0, 1)
	bt := r.take()
	require.Equal(t, batch.Range{Start: 0, End: 100}, batch.Range{Start: bt.Start, End: bt.End})
	r.in(bt)
	r.close()

	held := &wire.Ready{Seq: bt.Seq + 1, Held: &wire.Held{Start: bt.Start, End: bt.End, Seq: bt.Seq, InputReceived: bt.End}}
	r = dialReplica(t, a, 0, 1)
	r.send(held)
	r.expectError(wire.KindStore)

	// A's view catches up (here: src's next attempt, through A, starts
	// its epoch on the store's view).
	src = dial(t, a.addr)
	src.hello(token("src", 2), false)
	r = dialReplica(t, a, 0, 1)
	r.send(held)
	require.Equal(t, bt.Start, r.expectBatch().Start)
}

// TestLapsedHolderGetsDrop: a lease lapses, the batch goes to another
// slot, and the original holder, reconnecting with Held, is told to drop
// it.
func TestLapsedHolderGetsDrop(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), withClock(clk))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	clk.Advance(e.srv.cfg.BatchLeaseGrace)
	r1 := dialReplica(t, e, 1, 1)
	b1 := r1.take()
	require.Equal(t, b0.Start, b1.Start)
	r0 = dialReplica(t, e, 0, 1)
	r0.send(&wire.Ready{Seq: b0.Seq + 1, Held: &wire.Held{Start: b0.Start, End: b0.End, Seq: b0.Seq, InputReceived: b0.End}})
	require.Equal(t, b0.Seq, expect[wire.Drop](r0).Seq)
	r1.runLast(b1)
	expect[wire.Finish](r1)
}

// TestTwoParallelNodesInARow: a parallel node reads another parallel
// node's output, end to end.
func TestTwoParallelNodesInARow(t *testing.T) {
	par := func() *ParallelSpec { return &ParallelSpec{MaxReplicas: 1, BatchBytes: 100, Process: "batch"} }
	e := parEnv(t, []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: "p1", Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"}, Parallel: par()},
		{ID: "p2", Outputs: []string{"output"}, Input: &EdgeRef{Node: "p1", Port: "output"}, Parallel: par()},
		{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "p2", Port: "output"}},
	})
	data := payload(300, 4)
	source(t, e, data, true)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	p1, p2 := dialReplicaOf(t, e, "p1", 0, 1), dialReplicaOf(t, e, "p2", 0, 1)
	for range 2 {
		p1.run(p1.take())
		p2.run(p2.take())
	}
	// The last batch of each: FINISH may come before its COMMITTED (runLast).
	p1.runLast(p1.take())
	expect[wire.Finish](p1)
	p2.runLast(p2.take())
	expect[wire.Finish](p2)
	sink.waitInput(300)
	require.Equal(t, data, sink.input)
	require.Equal(t, uint64(300), sink.waitInputEOS())
}

// TestFenceClosesAllReplicaSessions: fencing the run closes every replica
// session with ERROR{not_owner}; the next HELLO loads the run afresh, with
// what the store holds.
func TestFenceClosesAllReplicaSessions(t *testing.T) {
	// After the fence the reload holds r1's cut batch back for the grace; a
	// short grace lets the next replica take it at once.
	e := parEnv(t, parNodes(2, 100), shortGrace)
	source(t, e, payload(200, 1), true)
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0.run(r0.take())
	r1.ready()
	r1.expectBatch()
	e.srv.lookupRun(testNS, testRun).fence()
	r0.expectError(wire.KindNotOwner)
	r1.expectError(wire.KindNotOwner)
	e.eventually(func() bool { return e.srv.lookupRun(testNS, testRun) == nil }, "run forgotten")
	r := dialReplica(t, e, 0, 2)
	b := r.take()
	require.Equal(t, uint64(100), b.Start)
	require.Equal(t, int64(1), e.parStatus().Parallel.Committed)
}

// TestIdleEvictionWithReplicas: a run with replica sessions is not idle;
// once they have all ended it is evicted after the idle period and loads
// again on the next HELLO.
func TestIdleEvictionWithReplicas(t *testing.T) {
	clk := newFakeClock()
	e := parEnv(t, parNodes(2, 100), func(c *Config) {
		c.IdleEvict = time.Minute
		c.idleSweep = 2 * time.Millisecond
		c.idleNow = clk.Now
	})
	source(t, e, payload(200, 1), true).close()
	r0, r1 := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	r0.run(r0.take())
	clk.Advance(time.Hour)
	sweeps()
	require.True(t, e.held())
	r0.close()
	r1.close()
	e.eventually(func() bool { return !e.parStatus().Connected }, "sessions ended")
	clk.Advance(2 * time.Minute)
	e.eventually(func() bool { return !e.held() }, "idle run evicted")
	r := dialReplica(t, e, 1, 2)
	require.Equal(t, uint64(100), r.take().Start)
}

// stallingStore blocks, while stalled, every listing (List, ListPages) of a
// prefix containing match and every PutIfAbsent of such a key until the
// call's context ends, as a store that stopped answering does.
type stallingStore struct {
	objstore.Store
	match   string
	stalled atomic.Bool
}

func (s *stallingStore) hold(ctx context.Context, key string) error {
	if !s.stalled.Load() || !strings.Contains(key, s.match) {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s *stallingStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if err := s.hold(ctx, prefix); err != nil {
		return nil, err
	}
	return s.Store.List(ctx, prefix)
}

func (s *stallingStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	if err := s.hold(ctx, prefix); err != nil {
		return err
	}
	return s.Store.ListPages(ctx, prefix, after, fn)
}

func (s *stallingStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if err := s.hold(ctx, key); err != nil {
		return err
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

// withWriteTimeout sets the bound of a store call made under a HELLO.
func withWriteTimeout(d time.Duration) func(*Config) {
	return func(c *Config) { c.writeTimeout = d }
}

// TestStalledLoadDoesNotHoldOtherSlots: while the store does not answer,
// a replica's HELLO, which loads the node's batches under the node's
// helloMu, is answered with the retryable store error within the write
// timeout, and the HELLO of another slot queued behind it is answered too
// instead of waiting for the store; once the store answers, a HELLO is
// admitted.
func TestStalledLoadDoesNotHoldOtherSlots(t *testing.T) {
	const bound = 200 * time.Millisecond
	// The node's prefix: batch.Load lists the whole of it.
	st := &stallingStore{match: "/nodes/" + parNode + "/"}
	e := parEnv(t, parNodes(3, 4096), withWriteTimeout(bound), func(c *Config) {
		st.Store = c.Store
		c.Store = st
	})
	source(t, e, payload(1000, 1), true)
	st.stalled.Store(true)

	start := time.Now()
	first, second := dial(t, e.addr), dial(t, e.addr)
	first.send(&wire.Hello{Token: rtok(0, 1)})
	second.send(&wire.Hello{Token: rtok(1, 1)})
	first.expectError(wire.KindStore)
	second.expectError(wire.KindStore)
	require.Less(t, time.Since(start), 2*bound+waitFor/2, "HELLOs not bounded by the write timeout")

	st.stalled.Store(false)
	r := dialReplica(t, e, 2, 1)
	r.runLast(r.take())
}

// TestRefreshAfterTwoOwners: two coordinators believe they own the run. B
// commits batches A does not know; within BatchRefresh A reads the node's
// batches again, its status shows them, and it leases none of them again.
func TestRefreshAfterTwoOwners(t *testing.T) {
	const every = 200 * time.Millisecond
	a := parEnv(t, parNodes(2, 100), func(c *Config) { c.BatchRefresh = every })
	b := a.second()
	data := payload(500, 6)
	source(t, a, data, true)
	r0 := dialReplica(t, a, 0, 1)
	r0.run(r0.take())

	r1 := dialReplica(t, b, 1, 1)
	for _, want := range []uint64{100, 200} {
		bt := r1.take()
		require.Equal(t, want, bt.Start)
		r1.run(bt)
	}
	r1.close()

	start := time.Now()
	a.eventually(func() bool { return a.parStatus().Parallel.Committed == 3 }, "A learns B's commits")
	require.Less(t, time.Since(start), every+waitFor/4)
	require.Equal(t, uint64(200), a.parStatus().Parallel.Backlog)
	bt := r0.take()
	require.Equal(t, uint64(300), bt.Start, "a batch B committed is leased again")
	r0.run(bt)
	r0.runLast(r0.take())
	expect[wire.Finish](r0)
	require.Equal(t, data, a.parContent("output"))
}

// TestHeldClaimBehindUpstreamRefreshes: p2 reads p1, both parallel. A
// loaded p1 before anything was cut; B then ran all of p1 and cut p2's
// first batch, which slot 0 of p2 received whole through B. The holder
// reconnects to A, whose p1 has released nothing: the claim is answered
// with the retryable store error, and A reads p1 again before answering
// (BatchRefresh is far off), so that the next claim is granted.
func TestHeldClaimBehindUpstreamRefreshes(t *testing.T) {
	par := func() *ParallelSpec { return &ParallelSpec{MaxReplicas: 1, BatchBytes: 100, Process: "batch"} }
	a := parEnv(t, []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output"}},
		{ID: "p1", Outputs: []string{"output"}, Input: &EdgeRef{Node: "src", Port: "output"}, Parallel: par()},
		{ID: "p2", Outputs: []string{"output"}, Input: &EdgeRef{Node: "p1", Port: "output"}, Parallel: par()},
	}, func(c *Config) { c.BatchRefresh = time.Hour })
	b := a.second()
	data := payload(200, 4)
	source(t, a, data, true)
	dialReplicaOf(t, a, "p1", 0, 1).close() // A loads p1
	a.eventually(func() bool { return !a.status("p1").Connected }, "p1 session ended on A")

	p1 := dialReplicaOf(t, b, "p1", 0, 1)
	p1.run(p1.take())
	p1.runLast(p1.take())
	expect[wire.Finish](p1)
	p2 := dialReplicaOf(t, b, "p2", 0, 1)
	bt := p2.take()
	require.Equal(t, batch.Range{Start: 0, End: 100}, batch.Range{Start: bt.Start, End: bt.End})
	p2.in(bt)
	p2.close()

	held := &wire.Ready{Seq: bt.Seq + 1, Held: &wire.Held{Start: bt.Start, End: bt.End, Seq: bt.Seq, InputReceived: bt.End}}
	r := dialReplicaOf(t, a, "p2", 0, 1)
	require.Zero(t, a.status("p1").Ports[0].Released, "A's view of p1 is behind")
	r.send(held)
	r.expectError(wire.KindStore)
	st := a.status("p1")
	require.Equal(t, int64(2), st.Parallel.Committed)
	require.Equal(t, uint64(len(data)), st.Ports[0].Released)

	r = dialReplicaOf(t, a, "p2", 0, 1)
	r.send(held)
	require.Equal(t, bt.Start, r.expectBatch().Start)
}

// pageCount counts, once armed, the pages handed on per listing prefix.
type pageCount struct {
	objstore.Store
	mu    sync.Mutex
	armed bool
	n     map[string]int
}

func (p *pageCount) arm() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armed, p.n = true, map[string]int{}
}

func (p *pageCount) pages() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return maps.Clone(p.n)
}

func (p *pageCount) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	p.mu.Lock()
	if p.armed {
		p.n[prefix] += 0
	}
	p.mu.Unlock()
	return p.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		p.mu.Lock()
		if p.armed {
			p.n[prefix]++
		}
		p.mu.Unlock()
		return fn(page)
	})
}

func (p *pageCount) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := p.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	return out, err
}

// TestRetainedStateIsBounded: a node commits and releases 102 batches by
// itself, then reads its batches again: the state it keeps for refreshing
// holds the batches not yet released (none) and the newest released one,
// and the refresh, which finds nothing, lists at most 3 pages of each kind
// of record (10 keys a page).
func TestRetainedStateIsBounded(t *testing.T) {
	const n = 102 // 10 segments of 1 KiB, 40 bytes left uncut
	clk := newFakeClock()
	pc := &pageCount{}
	e := parEnv(t, parNodes(1, 100), withClock(clk), func(c *Config) {
		c.BatchRefresh = time.Minute
		pc.Store = c.Store
		c.Store = pc
	})
	e.mem.SetPageSize(10)
	source(t, e, payload(10240, 3), false)
	r := dialReplica(t, e, 0, 1)
	for range n {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == n*100 }, "every batch released")
	run := e.srv.lookupRun(testNS, testRun)
	p := run.nodes[parNode].par
	refreshes := func() (int, int) {
		run.mu.Lock()
		defer run.mu.Unlock()
		return p.refreshes, p.retained
	}
	pc.arm()
	clk.Advance(time.Minute)
	e.eventually(func() bool { done, _ := refreshes(); return done > 0 }, "refreshed")
	_, retained := refreshes()
	require.LessOrEqual(t, retained, 2, "state entries kept after %d batches", n)
	pages := pc.pages()
	require.NotEmpty(t, pages)
	for prefix, k := range pages {
		require.LessOrEqual(t, k, 3, prefix)
	}
	require.Equal(t, int64(n), e.parStatus().Parallel.Committed)
}

// TestRefreshDuringCommit: a refresh runs while a commit is between its
// marker and the end of its lease (the merge then finds the batch committed
// in the store, ends the lease and marks the holder for DROP before
// onCommit's endLease runs). The holder gets COMMITTED{won}, no DROP and no
// error; the batch counts once and is not leased again.
func TestRefreshDuringCommit(t *testing.T) {
	var (
		node atomic.Pointer[parallelNode]
		once sync.Once
	)
	e := parEnv(t, parNodes(1, 100), func(c *Config) {
		c.batchHook = func(event string, _ int) {
			if event != "committed" {
				return
			}
			once.Do(func() {
				p := node.Load()
				p.refreshNow(context.Background())
				p.r.mu.Lock()
				defer p.r.mu.Unlock()
				// endLease has not run: only the merge can have counted it,
				// in the branch that frees the lease and marks the DROP.
				require.Equal(t, int64(1), p.committed, "the merge found the batch committed")
				require.Empty(t, p.leases, "the merge ended the lease")
			})
		}
	})
	source(t, e, payload(200, 8), true)
	r := dialReplica(t, e, 0, 1)
	node.Store(e.srv.lookupRun(testNS, testRun).nodes[parNode].par)
	b := r.take()
	require.Equal(t, uint64(0), b.Start)
	require.True(t, r.commit(b, r.in(b)).Won)
	r.expectNothing()
	require.Equal(t, int64(1), e.parStatus().Parallel.Committed)
	b = r.take()
	require.Equal(t, uint64(100), b.Start, "the committed batch was leased again")
	r.runLast(b)
	expect[wire.Finish](r)
	require.Equal(t, int64(2), e.parStatus().Parallel.Committed)
}
