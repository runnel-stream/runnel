package coord

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// checkpointSink is pipeline with a checkpoint-mode sink.
func checkpointSink() []NodeSpec {
	return []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
}

// twoOutputs is a producer "src" with outputs "a" (port 1) and "b" (port
// 2), in that order, and no reader.
func twoOutputs(mode stream.Mode) []NodeSpec {
	return []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}}
}

// zombieSetup: attempt 1 of src writes 2000 bytes through A, stores its
// checkpoint at 1000 and stays connected (its pod is still alive: a zombie
// once a newer attempt starts elsewhere). A sink attempt reads it on A up to
// that checkpoint. Then attempt 2 of src runs on B from that checkpoint and
// writes 1000..1500. A never learns of it.
type zombieSetup struct {
	a, b          *testEnv
	logs          *logLines
	zombie, src   *testClient
	sink          *testClient
	n1            uint64 // attempt 1's checkpoint sequence number
	first, second []byte
}

func newZombieSetup(t *testing.T, sinkFirst bool) *zombieSetup {
	z := &zombieSetup{logs: &logLines{}, first: payload(2000, 8), second: payload(500, 9)}
	z.a, z.b = twoServersOf(t, checkpointSink(), func(c *Config) { c.Logf = z.logs.logf })
	z.zombie = dial(t, z.a.addr)
	ack := z.zombie.hello(token("src", 1), false)
	z.n1 = ack.NextCheckpointSeq
	z.zombie.sendData(out, 0, z.first)
	checkpointTo(z.zombie, z.n1, 0, 1000, `{"a":1}`)
	z.zombie.waitAck(out, 2000)
	z.a.eventually(func() bool { return z.a.status("src").Ports[0].Released == 1000 }, "A released 1000")
	if sinkFirst {
		z.sink = dial(t, z.a.addr)
		z.sink.hello(token("sink", 1), false)
		z.sink.grant(1 << 20)
		z.sink.waitInput(1000)
	}

	z.src = dial(t, z.b.addr)
	ack = z.src.hello(token("src", 2), false)
	require.EqualValues(t, z.n1+1, ack.NextCheckpointSeq)
	require.EqualValues(t, 1000, ack.Outputs[0].Durable)
	z.src.sendData(out, 1000, z.second)
	z.src.waitAck(out, 1500)
	return z
}

// sinkCheckpointsWithin asserts that no checkpoint of the sink is stored
// beyond in.
func sinkCheckpointsWithin(t *testing.T, mem *objstore.Mem, in uint64) {
	t.Helper()
	ck, err := stream.LatestCheckpoint(context.Background(), mem, "p", testNS, testRun, "sink")
	require.NoError(t, err)
	if ck != nil {
		require.LessOrEqual(t, ck.In, in, "the sink stored a checkpoint beyond the bytes the store holds")
	}
}

// TestZombieCheckpointBeforeNewerAttempts: the zombie (attempt 1 on stale
// A) stores its next checkpoint (out 1800, beyond attempt 2's start at
// 1000) before attempt 2's first. A must not release it: a reader on A
// would get attempt 1's bytes that the store replaced. A fences the run
// instead; its reader and the zombie are sent away at 1000.
func TestZombieCheckpointBeforeNewerAttempts(t *testing.T) {
	z := newZombieSetup(t, true)
	checkpointTo(z.zombie, z.n1+1, 0, 1800, `{"a":"zombie"}`)

	z.zombie.expectError(wire.KindNotOwner)
	z.sink.expectError(wire.KindNotOwner)
	require.Len(t, z.sink.input, 1000, "A released the zombie's checkpoint beyond attempt 2's start")
	require.True(t, bytes.Equal(z.first[:1000], z.sink.input))
	sinkCheckpointsWithin(t, z.a.mem, 1000)
	require.True(t, z.logs.count("attempt 1 of src is superseded by attempt 2") > 0, "the refusal is logged")
	_, ok := z.a.srv.NodeStatus(testNS, testRun, "src")
	require.False(t, ok, "A fenced the run")
}

// TestZombieCheckpointAfterNewerAttempts: as above, but attempt 2 stored
// its first checkpoint (out 1500) first, and the zombie's next one comes
// with a sequence gap (as the save worker's coalescing makes). A fences;
// attempt 3 then resumes from attempt 2's checkpoint, and a new sink attempt
// reads the store's bytes.
func TestZombieCheckpointAfterNewerAttempts(t *testing.T) {
	z := newZombieSetup(t, true)
	checkpointTo(z.src, z.n1+1, 0, 1500, `{"a":2}`)
	z.b.eventually(func() bool { return z.b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	checkpointTo(z.zombie, z.n1+2, 0, 1800, `{"a":"zombie"}`)

	z.zombie.expectError(wire.KindNotOwner)
	z.sink.expectError(wire.KindNotOwner)
	require.Len(t, z.sink.input, 1000, "A released the zombie's checkpoint beyond attempt 2's start")
	sinkCheckpointsWithin(t, z.a.mem, 1000)
	require.True(t, z.logs.count("attempt 1 of src is superseded by attempt 2") > 0, "the refusal is logged")

	z.src.close()
	src := dial(t, z.b.addr)
	ack := src.hello(token("src", 3), false)
	require.EqualValues(t, 1500, ack.Outputs[0].Durable, "attempt 3 resumes from attempt 2's checkpoint")
	require.JSONEq(t, `{"a":2}`, string(ack.State))
	sink := dial(t, z.b.addr)
	sack := sink.hello(token("sink", 2), false)
	require.EqualValues(t, 0, sack.InputStart, "the sink stored no checkpoint")
	sink.grant(1 << 20)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(z.first[:1000:1000], z.second...), sink.input), "the sink reads the store's bytes")
}

// TestReaderHelloAfterZombieCheckpoint: the zombie's checkpoint (out 1800)
// is in the store, its own save worker not yet past it (written here
// directly, as that worker would). A reader's HELLO on A, beside the
// zombie's live session, chooses it from A's stale view (no epoch 2): it
// must not be released. Attempt 2 is recorded, newer than the live
// session's: A fences the run and the reader is sent away.
func TestReaderHelloAfterZombieCheckpoint(t *testing.T) {
	z := newZombieSetup(t, false)
	require.NoError(t, stream.SaveCheckpoint(context.Background(), z.a.mem, "p", testNS, testRun, "src",
		stream.Checkpoint{Seq: z.n1 + 1, Epoch: 1, Out: map[string]uint64{"output": 1800}, State: []byte(`{"a":"zombie"}`), Time: time.Now()}))

	sink := dial(t, z.a.addr)
	sink.send(&wire.Hello{Token: token("sink", 1)})
	sink.expectError(wire.KindNotOwner)
	require.Empty(t, sink.input)
	z.zombie.expectError(wire.KindNotOwner)
	require.True(t, z.logs.count("attempt 1 of src is superseded by attempt 2") > 0, "the refusal is logged")
}

// listCounter counts the LISTs of one prefix.
type listCounter struct {
	objstore.Store
	prefix string
	mu     sync.Mutex
	n      int
}

func (c *listCounter) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if prefix == c.prefix {
		c.mu.Lock()
		c.n++
		c.mu.Unlock()
	}
	return c.Store.List(ctx, prefix)
}

func (c *listCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// TestCheckpointSaveListsAttemptsOnce: on the normal path, each stored
// checkpoint costs one listing of the node's attempt records, and nothing
// else is listed for it.
func TestCheckpointSaveListsAttemptsOnce(t *testing.T) {
	counter := &listCounter{prefix: stream.AttemptsPrefix("p", testNS, testRun, "src")}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		counter.Store = c.Store
		c.Store = counter
	})
	src := dial(t, e.addr)
	ack := src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(3000, 4))
	src.waitAck(out, 3000)
	base, lists := counter.count(), e.mem.Calls(objstore.OpList)
	for i, at := range []uint64{1000, 2000, 3000} {
		checkpointTo(src, ack.NextCheckpointSeq+uint64(i), 0, at, `{}`)
		e.eventually(func() bool { return e.status("src").Ports[0].Released == at }, "released")
		require.Equal(t, base+i+1, counter.count(), "one listing of attempt records per stored checkpoint")
		require.Equal(t, lists+i+1, e.mem.Calls(objstore.OpList), "no other listing")
	}
}

// TestZombieSealRefused: an atomic-mode producer's attempt 1 is live on
// stale A with 2000 bytes; attempt 2 started epoch 2 on B (at 0) and wrote
// 500. The zombie's EOS must not seal: its sealed.json (2000 bytes) would
// contradict the store's view (500) for good, and every HELLO and reader of
// the stream would be refused. A refuses the seal from its own listing of
// the port and fences the run; B's attempt 2 then seals, and a reader on B
// reads the store's stream.
func TestZombieSealRefused(t *testing.T) {
	logs := &logLines{}
	a, b := twoServersOf(t, pipeline(stream.ModeAtomic), func(c *Config) { c.Logf = logs.logf })
	first, second := payload(2000, 8), payload(500, 9)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, first)
	zombie.waitAck(out, 2000)

	src := dial(t, b.addr)
	src.hello(token("src", 2), false)
	src.sendData(out, 0, second)
	src.waitAck(out, 500)

	zombie.send(&wire.EOS{Port: out, Bytes: 2000})
	zombie.expectError(wire.KindNotOwner)
	_, _, err := a.mem.Get(context.Background(), stream.SealedKey("p", a.key("src", "output")))
	require.ErrorIs(t, err, objstore.ErrNotFound, "the zombie wrote sealed.json")
	require.Positive(t, logs.count("seal of epoch 1 of src/output is refused: epoch 2 started"), "the refusal is logged")

	src.send(&wire.EOS{Port: out, Bytes: 500})
	src.waitEOSEcho(out, 1)
	src.close()
	sink := dial(t, b.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.EqualValues(t, 500, sink.waitInputEOS())
	require.True(t, bytes.Equal(second, sink.input))
}

// failPut fails every PutIfAbsent of key while armed (an epoch marker
// whose write fails: its start stays pending).
type failPut struct {
	objstore.Store
	key   string
	mu    sync.Mutex
	armed bool
}

func (f *failPut) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	f.mu.Lock()
	armed := f.armed && key == f.key
	f.mu.Unlock()
	if armed {
		return errors.New("test: put refused")
	}
	return f.Store.PutIfAbsent(ctx, key, data, crc)
}

func (f *failPut) set(armed bool) {
	f.mu.Lock()
	f.armed = armed
	f.mu.Unlock()
}

// pendingSetup is zombieSetup (without the early sink) whose attempt 2 on B
// recorded itself and chose attempt 1's checkpoint (1000), but its epoch-2
// marker write failed: B answered ERROR{store} and the start is pending.
// The zombie then stores its next checkpoint (1800); A refuses it and
// fences the run.
type pendingSetup struct {
	a, b          *testEnv
	gate          *failPut
	logs          *logLines
	n1            uint64
	first, second []byte
}

func newPendingSetup(t *testing.T) *pendingSetup {
	p := &pendingSetup{logs: &logLines{}, first: payload(2000, 8), second: payload(500, 9)}
	p.gate = &failPut{key: stream.EpochKey("p", stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}, 2, 1000)}
	p.a = newTestEnv(t, checkpointSink(), func(c *Config) { c.Logf = p.logs.logf })
	bcfg := p.a.cfg
	p.gate.Store = p.a.mem
	bcfg.Store = p.gate
	bcfg.writeTimeout = 300 * time.Millisecond
	p.b = &testEnv{t: t, mem: p.a.mem, cfg: bcfg}
	p.b.start()

	zombie := dial(t, p.a.addr)
	ack := zombie.hello(token("src", 1), false)
	p.n1 = ack.NextCheckpointSeq
	zombie.sendData(out, 0, p.first)
	checkpointTo(zombie, p.n1, 0, 1000, `{"a":1}`)
	zombie.waitAck(out, 2000)
	p.a.eventually(func() bool { return p.a.status("src").Ports[0].Released == 1000 }, "A released 1000")

	p.gate.set(true)
	src := dial(t, p.b.addr)
	src.send(&wire.Hello{Token: token("src", 2)})
	src.expectError(wire.KindStore)
	p.gate.set(false)

	checkpointTo(zombie, p.n1+1, 0, 1800, `{"a":"zombie"}`)
	zombie.expectError(wire.KindNotOwner)
	require.Positive(t, p.logs.count("attempt 1 of src is superseded by attempt 2"))
	return p
}

// attempt2 runs attempt 2 on B to its checkpoint at 1500.
func (p *pendingSetup) attempt2(t *testing.T) {
	src := dial(t, p.b.addr)
	ack := src.hello(token("src", 2), false)
	require.EqualValues(t, 1000, ack.Outputs[0].Durable, "attempt 2 starts at attempt 1's checkpoint")
	src.sendData(out, 1000, p.second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{"a":2}`)
	p.b.eventually(func() bool { return p.b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	src.close()
}

// TestReaderAfterFenceWhileNewerMarkerPending: after the fence, a reader's
// HELLO reloads the run on stale A with no session of src live. A's view
// has no epoch 2 (its marker is pending), so the zombie's stored checkpoint
// (1800) is valid there and the greatest. Attempt 2 is recorded and its
// epoch is not in the view: nothing is released. Once attempt 2 has run,
// a reader's HELLO on A is released attempt 2's bytes.
func TestReaderAfterFenceWhileNewerMarkerPending(t *testing.T) {
	p := newPendingSetup(t)
	sink := dial(t, p.a.addr)
	sink.hello(token("sink", 1), false)
	require.LessOrEqual(t, logReleased(t, p.a, "src"), uint64(1000), "A released the zombie's checkpoint")
	sink.close()
	sinkCheckpointsWithin(t, p.a.mem, 1000)

	p.attempt2(t)
	sink = dial(t, p.a.addr)
	sink.hello(token("sink", 2), false)
	sink.grant(1 << 20)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(p.first[:1000:1000], p.second...), sink.input), "the reader got bytes of the replaced epoch")
}

// TestZombieReconnectAfterFenceSuperseded: after the fence, the zombie
// reconnects to stale A. Its epoch is still the highest in A's view (attempt
// 2's marker is pending), but attempt 2 is recorded: the reconnect is
// superseded, and resumes nothing (no release of its checkpoint).
func TestZombieReconnectAfterFenceSuperseded(t *testing.T) {
	p := newPendingSetup(t)
	zombie := dial(t, p.a.addr)
	zombie.send(&wire.Hello{Token: token("src", 1), Reconnect: true})
	zombie.expectError(wire.KindSuperseded)
	require.LessOrEqual(t, logReleased(t, p.a, "src"), uint64(1000), "A released the zombie's checkpoint")
	p.attempt2(t)
	sink := dial(t, p.b.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(p.first[:1000:1000], p.second...), sink.input))
}

// TestReaderHeldUntilNewerAttemptStarts: on the true owner, after a
// restart (nothing released in memory), attempt 2 recorded itself and its
// epoch start is pending. A reader is held meanwhile (at 0: no stored
// checkpoint is released while attempt 2's epoch is not in the view), and
// released as soon as attempt 2 starts its epoch: first to attempt 1's
// checkpoint (attempt 2's start), then to attempt 2's.
func TestReaderHeldUntilNewerAttemptStarts(t *testing.T) {
	gate := &failPut{key: stream.EpochKey("p", stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}, 2, 1000)}
	e := newTestEnv(t, checkpointSink(), func(c *Config) {
		gate.Store = c.Store
		c.Store = gate
		c.writeTimeout = 300 * time.Millisecond
	})
	first, second := payload(2000, 8), payload(500, 9)
	src := dial(t, e.addr)
	ack := src.hello(token("src", 1), false)
	src.sendData(out, 0, first)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1000, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 1000 }, "released 1000")
	src.close()
	e.restart()

	gate.set(true)
	src = dial(t, e.addr)
	src.send(&wire.Hello{Token: token("src", 2)})
	src.expectError(wire.KindStore)
	gate.set(false)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.LessOrEqual(t, logReleased(t, e, "src"), uint64(1000), "released beyond attempt 2's start")

	src = dial(t, e.addr)
	ack = src.hello(token("src", 2), false)
	sink.waitInput(1000)
	src.sendData(out, 1000, second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{}`)
	sink.waitInput(1500)
	require.True(t, bytes.Equal(append(first[:1000:1000], second...), sink.input))
}

// TestReaderReleaseNeedsCheckpointEpochWithoutRecords: the 7e4c869 guard
// on its own, for a run without attempt records (started by an older
// version): attempt 1 live on stale A, attempt 2 ran on B from attempt 1's
// checkpoint and checkpointed 1500. With no records the newest attempt is
// unknown; a reader's HELLO on A chooses attempt 2's checkpoint, whose
// epoch A's view lacks: nothing beyond attempt 1's checkpoint is released.
func TestReaderReleaseNeedsCheckpointEpochWithoutRecords(t *testing.T) {
	a, b := twoServersOf(t, pipeline(stream.ModeCheckpoint))
	first, second := payload(2000, 8), payload(500, 9)
	stale := dial(t, a.addr)
	ack := stale.hello(token("src", 1), false)
	stale.sendData(out, 0, first)
	checkpointTo(stale, ack.NextCheckpointSeq, 0, 1000, `{}`)
	stale.waitAck(out, 2000)
	a.eventually(func() bool { return a.status("src").Ports[0].Released == 1000 }, "A released 1000")

	src := dial(t, b.addr)
	ack = src.hello(token("src", 2), false)
	src.sendData(out, 1000, second)
	checkpointTo(src, ack.NextCheckpointSeq, 0, 1500, `{}`)
	b.eventually(func() bool { return b.status("src").Ports[0].Released == 1500 }, "B released 1500")
	src.close()
	// A run of an older version: no attempt records.
	objs, err := a.mem.List(context.Background(), stream.AttemptsPrefix("p", testNS, testRun, "src"))
	require.NoError(t, err)
	require.NotEmpty(t, objs)
	for _, o := range objs {
		require.NoError(t, a.mem.Delete(context.Background(), o.Key))
	}

	sink := dial(t, a.addr)
	sink.hello(token("sink", 1), false)
	require.EqualValues(t, 1000, a.status("src").Ports[0].Released, "A released attempt 1's bytes that attempt 2 replaced")
	sink.grant(1 << 20)
	sink.waitInput(1000)
	require.True(t, bytes.Equal(first[:1000], sink.input))
}

// logReleased is the released offset of node's output log as e holds it
// (0 when the run or the log is not loaded), whether or not the node has
// said HELLO there.
func logReleased(t *testing.T, e *testEnv, node string) uint64 {
	t.Helper()
	r := e.srv.lookupRun(testNS, testRun)
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[node]
	if n == nil || len(n.outputs) == 0 || n.outputs[0].log == nil {
		return 0
	}
	return n.outputs[0].log.Released()
}
