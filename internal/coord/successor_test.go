package coord

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// hookGate is a stream.Options.SuccessorHook that stops the first call at
// point on node/port until the test releases it. The hook runs inside a
// HELLO or an EOS of its coordinator, holding the Log's write token: what
// the test does meanwhile goes to another coordinator or another Log.
// Every wait is bounded, so a mistake fails instead of hanging.
type hookGate struct {
	node, port, point string
	fired             sync.Once
	released          sync.Once
	reached, proceed  chan struct{}
}

func newHookGate(t *testing.T, node, port, point string) *hookGate {
	g := &hookGate{node: node, port: port, point: point, reached: make(chan struct{}), proceed: make(chan struct{})}
	// A server's shutdown waits for a session held in the hook: let it go
	// first (cleanups run last-registered first).
	t.Cleanup(g.release)
	return g
}

func (g *hookGate) hook(k stream.Key, point string) {
	if k.Node != g.node || k.Port != g.port || point != g.point {
		return
	}
	first := false
	g.fired.Do(func() { first = true })
	if !first {
		return
	}
	close(g.reached)
	select {
	case <-g.proceed:
	case <-time.After(waitFor):
	}
}

// wait returns once the hook is reached.
func (g *hookGate) wait(t *testing.T) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(waitFor):
		t.Fatalf("hook %s of %s/%s not reached", g.point, g.node, g.port)
	}
}

// release lets the held call go on.
func (g *hookGate) release() { g.released.Do(func() { close(g.proceed) }) }

// gatedServers starts two servers over one store, as twoServersOf does,
// with gateA as A's successor hook and gateB as B's (nil: none).
func gatedServers(t *testing.T, nodes []NodeSpec, gateA, gateB *hookGate, tune ...func(*Config)) (a, b *testEnv) {
	t.Helper()
	a = newTestEnv(t, nodes, append(tune, func(c *Config) {
		if gateA != nil {
			c.Segment.SuccessorHook = gateA.hook
		}
	})...)
	bcfg := a.cfg
	bcfg.Segment.SuccessorHook = nil
	if gateB != nil {
		bcfg.Segment.SuccessorHook = gateB.hook
	}
	b = &testEnv{t: t, mem: a.mem, cfg: bcfg}
	b.start()
	return a, b
}

// successor returns the content of the successor key of epoch pred of
// node/port, "" when there is none.
func (e *testEnv) successor(node, port string, pred int) string {
	e.t.Helper()
	data, _, err := e.mem.Get(context.Background(), stream.SuccessorKey(e.cfg.Prefix, e.key(node, port), pred))
	if errors.Is(err, objstore.ErrNotFound) {
		return ""
	}
	require.NoError(e.t, err)
	return string(data)
}

// TestSealRefusedByAStartAfterItsListing: as TestZombieSealRefused, but
// attempt 2 starts on B between the zombie's seal listing on A (which so
// sees no epoch 2) and its successor key write. The key decides: the seal
// is refused, nothing is sealed, and attempt 2 ends the stream.
func TestSealRefusedByAStartAfterItsListing(t *testing.T) {
	logs := &logLines{}
	gate := newHookGate(t, "src", "output", stream.PointSealKey)
	a, b := gatedServers(t, pipeline(stream.ModeAtomic), gate, nil, func(c *Config) { c.Logf = logs.logf })
	first, second := payload(2000, 8), payload(500, 9)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, first)
	zombie.waitAck(out, 2000)

	zombie.send(&wire.EOS{Port: out, Bytes: 2000})
	gate.wait(t)
	src := dial(t, b.addr)
	ack := src.hello(token("src", 2), false)
	require.Equal(t, 2, ack.Epoch)
	gate.release()

	zombie.expectError(wire.KindNotOwner)
	require.False(t, a.exists(stream.SealedKey("p", a.key("src", "output"))), "the zombie wrote sealed.json")
	require.Positive(t, logs.count("seal of epoch 1 of src/output is refused: epoch 2 started"), "the refusal is logged")

	src.sendData(out, 0, second)
	src.send(&wire.EOS{Port: out, Bytes: 500})
	src.waitEOSEcho(out, 1)
	src.close()
	sink := dial(t, b.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.EqualValues(t, 500, sink.waitInputEOS())
	require.True(t, bytes.Equal(second, sink.input))
}

// TestStartRefusedByASealAfterItsLook: the mirror. Attempt 2's HELLO on B
// has read the stream (epoch 1, unsealed) when the zombie on A seals it;
// its epoch start then finds the seal in the successor key, starts
// nothing and is answered retryably. The retried HELLO finds the node
// complete, and a reader gets the zombie's whole output.
func TestStartRefusedByASealAfterItsLook(t *testing.T) {
	gate := newHookGate(t, "src", "output", stream.PointStartKey)
	a, b := gatedServers(t, pipeline(stream.ModeAtomic), nil, gate)
	first := payload(2000, 8)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, first)
	zombie.waitAck(out, 2000)

	src := dial(t, b.addr)
	src.send(&wire.Hello{Token: token("src", 2)})
	gate.wait(t)
	zombie.send(&wire.EOS{Port: out, Bytes: 2000})
	zombie.waitEOSEcho(out, 1)
	gate.release()
	src.expectError(wire.KindStore)
	require.False(t, b.exists(stream.EpochKey("p", b.key("src", "output"), 2, 0)), "epoch 2 started")

	src = dial(t, b.addr)
	ack := src.expectComplete(&wire.Hello{Token: token("src", 2)})
	require.Equal(t, 2, ack.Epoch)
	src.close()
	sink := dial(t, b.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.EqualValues(t, 2000, sink.waitInputEOS())
	require.True(t, bytes.Equal(first, sink.input))
}

// putRecorder records the keys of the objects created through it, in
// order.
type putRecorder struct {
	objstore.Store
	mu   sync.Mutex
	keys []string
}

func (r *putRecorder) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	err := r.Store.PutIfAbsent(ctx, key, data, crc)
	if err == nil {
		r.mu.Lock()
		r.keys = append(r.keys, key)
		r.mu.Unlock()
	}
	return err
}

// index is the position of key among the created objects, -1 if absent.
func (r *putRecorder) index(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Index(r.keys, key)
}

// TestEOSSealsEarlierPortsFirst: an EOS on the second port seals the first
// port, then the second, and echoes only its own. The shim's later EOS on
// the first port meets a sealed stream: echoed at its length, refused at
// another.
func TestEOSSealsEarlierPortsFirst(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			rec := &putRecorder{}
			e := newTestEnv(t, twoOutputs(mode), func(c *Config) {
				rec.Store = c.Store
				c.Store = rec
			})
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			da, db := payload(1500, 70), payload(800, 71)
			c.sendData(1, 0, da)
			c.sendData(2, 0, db)
			c.send(&wire.EOS{Port: 2, Bytes: 800})
			c.waitEOSEcho(2, 1)
			c.ping()
			require.Empty(t, c.eosEchoes[1], "the first port's EOS echoed without being sent")

			for _, port := range []string{"a", "b"} {
				require.True(t, e.exists(stream.SealedKey(e.cfg.Prefix, e.key("src", port))), "%s not sealed", port)
			}
			ia := rec.index(stream.SuccessorKey(e.cfg.Prefix, e.key("src", "a"), 1))
			ib := rec.index(stream.SuccessorKey(e.cfg.Prefix, e.key("src", "b"), 1))
			require.NotEqual(t, -1, ia, "a's successor key not written")
			require.NotEqual(t, -1, ib, "b's successor key not written")
			require.Less(t, ia, ib, "b's successor key written before a's")
			require.Equal(t, da, e.content("src", "a"))
			require.Equal(t, db, e.content("src", "b"))

			c.send(&wire.EOS{Port: 1, Bytes: 1500})
			require.Equal(t, []uint64{1500}, c.waitEOSEcho(1, 1))
			c.send(&wire.EOS{Port: 1, Bytes: 1400})
			c.expectError(wire.KindProtocol)
		})
	}
}

// TestTwoPortsStartBothOrNeither: a zombie's EOS on the second port of an
// atomic node races a newer attempt on another coordinator. The first
// port's successor key decides for the node: the newer attempt starts both
// ports or neither.
func TestTwoPortsStartBothOrNeither(t *testing.T) {
	da, db := payload(1500, 72), payload(800, 73)
	zombieWrites := func(t *testing.T, a *testEnv) *testClient {
		zombie := dial(t, a.addr)
		zombie.hello(token("src", 1), false)
		zombie.sendData(1, 0, da)
		zombie.sendData(2, 0, db)
		zombie.waitAck(1, 1500)
		zombie.waitAck(2, 800)
		return zombie
	}

	t.Run("start wins", func(t *testing.T) {
		gate := newHookGate(t, "src", "a", stream.PointSealKey)
		a, b := gatedServers(t, twoOutputs(stream.ModeAtomic), gate, nil)
		zombie := zombieWrites(t, a)
		zombie.send(&wire.EOS{Port: 2, Bytes: 800})
		gate.wait(t)
		src := dial(t, b.addr)
		ack := src.hello(token("src", 2), false)
		gate.release()
		zombie.expectError(wire.KindNotOwner)

		require.Equal(t, 2, ack.Epoch)
		require.False(t, ack.Complete)
		require.Len(t, ack.Outputs, 2)
		for i, port := range []string{"a", "b"} {
			require.False(t, ack.Outputs[i].Sealed, port)
			require.EqualValues(t, 0, ack.Outputs[i].Durable, port)
			require.False(t, a.exists(stream.SealedKey("p", a.key("src", port))), "%s sealed", port)
			require.True(t, a.exists(stream.EpochKey("p", a.key("src", port), 2, 0)), "epoch 2 not started on %s", port)
			require.Equal(t, string(stream.StartSuccessor(2, 0).Encode()), a.successor("src", port, 1), port)
		}
	})

	t.Run("seal wins", func(t *testing.T) {
		gate := newHookGate(t, "src", "a", stream.PointStartKey)
		a, b := gatedServers(t, twoOutputs(stream.ModeAtomic), nil, gate)
		zombie := zombieWrites(t, a)
		src := dial(t, b.addr)
		src.send(&wire.Hello{Token: token("src", 2)})
		gate.wait(t)
		zombie.send(&wire.EOS{Port: 2, Bytes: 800})
		zombie.waitEOSEcho(2, 1)
		gate.release()
		src.expectError(wire.KindStore)

		src = dial(t, b.addr)
		src.expectComplete(&wire.Hello{Token: token("src", 2)})
		for port, want := range map[string][]byte{"a": da, "b": db} {
			require.False(t, b.exists(stream.EpochKey("p", b.key("src", port), 2, 0)), "epoch 2 started on %s", port)
			require.True(t, b.exists(stream.SealedKey("p", b.key("src", port))), "%s not sealed", port)
			require.Equal(t, want, b.content("src", port))
		}
		b.eventually(func() bool { return b.status("src").Done }, "done")
	})
}

// TestLostStartIsRetryable: an epoch start that loses its predecessor's
// successor key to another start is answered with the retryable store
// error and does not fence the run; the retried HELLO reads the store,
// where the lost start's winner has been completed, and is superseded.
func TestLostStartIsRetryable(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeAtomic))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(1200, 74))
	c.waitAck(out, 1200)
	c.close()

	body := stream.StartSuccessor(3, 0).Encode()
	require.NoError(t, e.mem.PutIfAbsent(context.Background(), stream.SuccessorKey("p", e.key("src", "output"), 1), body, wire.CRC32C(body)))

	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	m := c.expectError(wire.KindStore)
	require.Contains(t, m.Message, "lost")
	require.Equal(t, 1, e.status("src").Attempt, "the run is not fenced, and attempt 2 did not start")
	require.True(t, e.exists(stream.EpochKey("p", e.key("src", "output"), 3, 0)), "the winning start was not completed")
	require.False(t, e.exists(stream.EpochKey("p", e.key("src", "output"), 2, 0)), "epoch 2 started")

	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindSuperseded)
}

// TestPortSealedByKeyAlone: a replay node's port whose writer died between
// the successor key saying "sealed" and sealed.json reads as sealed: a new
// attempt's HELLO_ACK lists it sealed with its segments, and the store's
// view (stream.StoredNode, which the read API's /streams uses for a run no
// coordinator holds) says sealed.
func TestPortSealedByKeyAlone(t *testing.T) {
	e := newTestEnv(t, twoOutputs(stream.ModeReplay))
	ctx := context.Background()
	da, db := payload(1300, 75), payload(600, 76)

	// a: epoch 1, sealed by key; its writer stops before sealed.json (its
	// write fails and the writer's context ends, so it is not retried).
	sealCtx, stop := context.WithCancel(ctx)
	defer stop()
	opts := e.cfg.Segment
	opts.SuccessorHook = func(k stream.Key, point string) {
		if k.Port == "a" && point == stream.PointSealMarker {
			e.mem.FailNext(objstore.OpPut, 1, errors.New("test: the writer died"))
			stop()
		}
	}
	la, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", "a"), stream.ModeReplay, opts)
	require.NoError(t, err)
	require.NoError(t, la.StartEpoch(ctx, 1, 0))
	require.NoError(t, la.Append(0, da))
	require.Error(t, la.Seal(sealCtx))
	require.NoError(t, la.Close())
	require.False(t, e.exists(stream.SealedKey(e.cfg.Prefix, e.key("src", "a"))), "sealed.json written")
	require.Equal(t, "sealed 1300", e.successor("src", "a", 1)[:len("sealed 1300")])

	// b: epoch 1, then epoch 2 (the mixed state a replay node proceeds
	// from), unsealed.
	lb, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", "b"), stream.ModeReplay, e.cfg.Segment)
	require.NoError(t, err)
	require.NoError(t, lb.StartEpoch(ctx, 1, 0))
	require.NoError(t, lb.Append(0, db))
	require.NoError(t, lb.Flush(ctx))
	require.NoError(t, lb.StartEpoch(ctx, 2, 600))
	require.NoError(t, lb.Close())

	stored, err := stream.StoredNode(ctx, e.mem, e.cfg.Prefix, testNS, testRun, "src", []string{"a", "b"}, stream.ModeReplay)
	require.NoError(t, err)
	require.True(t, stored["a"].Sealed, "a not sealed in the store's view")
	require.EqualValues(t, 1300, stored["a"].Index.End)
	require.False(t, stored["b"].Sealed)

	c := dial(t, e.addr)
	ack := c.hello(token("src", 3), false)
	require.False(t, ack.Complete)
	pa := ack.Outputs[0]
	require.True(t, pa.Sealed, "a not listed sealed")
	require.EqualValues(t, 1300, pa.Durable)
	require.NotEmpty(t, pa.Segments)
	var total uint64
	for _, s := range pa.Segments {
		total += s.Len
	}
	require.EqualValues(t, 1300, total, "a's segments")
	require.False(t, ack.Outputs[1].Sealed)
	require.EqualValues(t, 600, ack.Outputs[1].Durable)
	require.True(t, e.status("src").Ports[0].Sealed)
}
