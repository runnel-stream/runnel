package coord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// failingOwner starts two servers over one store, as twoServersOf does:
// A, a stale coordinator, and B, the true owner, whose store fails every
// write of key while the returned gate is armed. B's writes are bounded
// short, so that a HELLO whose write keeps failing is answered soon.
func failingOwner(t *testing.T, nodes []NodeSpec, key string) (a, b *testEnv, gate *failPut) {
	t.Helper()
	a = newTestEnv(t, nodes)
	gate = &failPut{Store: a.mem, key: key}
	bcfg := a.cfg
	bcfg.Store = gate
	bcfg.writeTimeout = 300 * time.Millisecond
	b = &testEnv{t: t, mem: a.mem, cfg: bcfg}
	b.start()
	return a, b, gate
}

// epochMarkers lists the epoch markers of epoch in node/port's stream, by
// their offsets.
func (e *testEnv) epochMarkers(node, port string, epoch int) []uint64 {
	var at []uint64
	for _, k := range e.mem.Keys(stream.PortPrefix(e.cfg.Prefix, e.key(node, port))) {
		if ep, start, ok := stream.ParseEpochKey(k); ok && ep == epoch {
			at = append(at, start)
		}
	}
	return at
}

// startPending reports whether e's Log of node/port in the test run holds
// an epoch start whose outcome it does not know.
func (e *testEnv) startPending(node, port string) bool {
	e.t.Helper()
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(e.t, r, "the run is not loaded")
	st := r.stream(node, port)
	require.NotNil(e.t, st, "no stream %s/%s", node, port)
	r.mu.Lock()
	l := st.log
	r.mu.Unlock()
	require.NotNil(e.t, l, "%s/%s has no Log", node, port)
	return l.StartPending()
}

// TestReconnectAfterAPendingStartServedElsewhere: attempt 2's first HELLO at
// the true owner B fails while starting its epoch (the successor key never
// landed, or it landed and the marker did not), so B keeps the start as
// pending. Stale A then serves attempt 2, which writes; the pod reconnects
// to B. B settles its pending start of epoch 2 against the store before
// judging the reconnect, and serves it on the store's view: the run
// completes with attempt 2's output, and B's run was never fenced.
func TestReconnectAfterAPendingStartServedElsewhere(t *testing.T) {
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}
	cases := map[string]struct {
		failing   string
		keyLanded bool
	}{
		"key never landed":           {stream.SuccessorKey("p", k, 1), false},
		"key landed, marker did not": {stream.EpochKey("p", k, 2, 0), true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, b, gate := failingOwner(t, pipeline(stream.ModeAtomic), tc.failing)
			src := dial(t, a.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, payload(2000, 80))
			src.waitAck(out, 2000)
			src.close()

			gate.set(true)
			c := dial(t, b.addr)
			c.send(&wire.Hello{Token: token("src", 2)})
			c.expectError(wire.KindStore)
			gate.set(false)
			require.True(t, b.startPending("src", "output"), "the failed HELLO left no pending start on B")
			require.Equal(t, tc.keyLanded, b.exists(stream.SuccessorKey("p", k, 1)), "epoch 1's successor key in the store")
			onB := b.srv.lookupRun(testNS, testRun)
			require.NotNil(t, onB)

			data := payload(1200, 81)
			c = dial(t, a.addr)
			ack := c.hello(token("src", 2), false)
			require.Equal(t, 2, ack.Epoch)
			c.sendData(out, 0, data[:500])
			c.waitAck(out, 500)
			c.close()

			c = dial(t, b.addr)
			ack = c.helloWith(&wire.Hello{Token: token("src", 2), Reconnect: true, Sent: map[string]uint64{"output": 500}})
			require.Equal(t, 2, ack.Epoch)
			require.EqualValues(t, 500, ack.Outputs[0].Durable)
			c.sendData(out, 500, data[500:])
			c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
			c.waitEOSEcho(out, 1)
			c.close()

			got, length := readAll(t, b, len(data))
			require.Equal(t, data, got)
			require.Equal(t, uint64(len(data)), length)
			require.Equal(t, data, b.content("src", "output"))
			require.Same(t, onB, b.srv.lookupRun(testNS, testRun), "B fenced the run")
		})
	}
}

// TestRetriedFirstHelloResumesItsPendingStart: attempt 2's first HELLO
// fails on its epoch marker after the successor key landed, at the
// coordinator that serves the run alone. The same HELLO, retried there,
// settles the pending start from the key: the epoch is in the store and has
// written nothing, so the settle writes its marker and the HELLO resumes it
// at its start. The store holds one marker of epoch 2, and the attempt
// produces, seals and is read by a sink.
func TestRetriedFirstHelloResumesItsPendingStart(t *testing.T) {
	gate := &failPut{}
	e := newTestEnv(t, pipeline(stream.ModeAtomic), func(c *Config) {
		gate.Store = c.Store
		c.Store = gate
		c.writeTimeout = 300 * time.Millisecond
	})
	k := e.key("src", "output")
	gate.key = stream.EpochKey("p", k, 2, 0)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(2000, 86))
	c.waitAck(out, 2000)
	c.close()

	gate.set(true)
	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindStore)
	gate.set(false)
	require.True(t, e.startPending("src", "output"), "the failed HELLO left no pending start")
	require.Equal(t, string(stream.StartSuccessor(2, 0).Encode()), e.successor("src", "output", 1))
	require.Empty(t, e.epochMarkers("src", "output", 2), "epoch 2's marker written by the failed HELLO")

	data := payload(1200, 87)
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, 2, ack.Epoch)
	require.EqualValues(t, 0, ack.Outputs[0].Durable, "attempt 2 resumes epoch 2 at its start")
	require.False(t, e.startPending("src", "output"))
	require.Equal(t, []uint64{0}, e.epochMarkers("src", "output", 2))
	c.sendData(out, 0, data)
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitEOSEcho(out, 1)
	c.close()

	got, length := readAll(t, e, len(data))
	require.Equal(t, data, got)
	require.Equal(t, uint64(len(data)), length)
	require.Equal(t, data, e.content("src", "output"))
	require.Equal(t, []uint64{0}, e.epochMarkers("src", "output", 2))
}

// TestReconnectWhenTheSecondCoordinatorChoseAnotherOffset: a replay node.
// Attempt 2's first HELLO at B claims epoch 1's successor key ("start 2
// 2000") but its marker fails. The zombie attempt 1 on A then writes on to
// 2500, so attempt 2's first HELLO at A would start the epoch at 2500: the
// key makes it lose, A completes B's start and, having released bytes the
// store's epoch 2 cuts off, is fenced. Its retried HELLO resumes epoch 2 at
// 2000. The store holds one start of epoch 2, a reconnect to B is served
// and the stream builds.
func TestReconnectWhenTheSecondCoordinatorChoseAnotherOffset(t *testing.T) {
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}
	a, b, gate := failingOwner(t, pipeline(stream.ModeReplay), stream.EpochKey("p", k, 2, 2000))
	data := payload(3000, 82)
	zombie := dial(t, a.addr)
	zombie.hello(token("src", 1), false)
	zombie.sendData(out, 0, data[:2000])
	zombie.waitAck(out, 2000)

	gate.set(true)
	c := dial(t, b.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindStore)
	gate.set(false)
	require.True(t, b.startPending("src", "output"), "the failed HELLO left no pending start on B")
	require.Equal(t, string(stream.StartSuccessor(2, 2000).Encode()), a.successor("src", "output", 1))

	zombie.sendData(out, 2000, data[2000:2500])
	zombie.waitAck(out, 2500)

	c = dial(t, a.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	m := c.recv()
	e, ok := m.(*wire.ErrorMsg)
	require.True(t, ok, "want ERROR, got %#v", m)
	require.Contains(t, []string{wire.KindStore, wire.KindNotOwner}, e.Kind, "error: %s", e.Message)
	t.Logf("attempt 2's first HELLO at A: %s: %s", e.Kind, e.Message)
	c.expectClosed()

	c = dial(t, a.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, 2, ack.Epoch)
	require.EqualValues(t, 2000, ack.Outputs[0].Durable, "attempt 2 resumes epoch 2 where it started")
	require.Equal(t, []uint64{2000}, a.epochMarkers("src", "output", 2))
	c.sendData(out, 2000, data[2000:2300])
	c.waitAck(out, 2300)
	c.close()

	c = dial(t, b.addr)
	ack = c.helloWith(&wire.Hello{Token: token("src", 2), Reconnect: true, Sent: map[string]uint64{"output": 2300}})
	require.Equal(t, 2, ack.Epoch)
	require.EqualValues(t, 2300, ack.Outputs[0].Durable)
	c.sendData(out, 2300, data[2300:])
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitEOSEcho(out, 1)
	c.close()

	got, length := readAll(t, b, len(data))
	require.Equal(t, data, got)
	require.Equal(t, uint64(len(data)), length)
	require.Equal(t, data, b.content("src", "output"))
	require.Equal(t, []uint64{2000}, b.epochMarkers("src", "output", 2))
}

// TestPendingStartBesideASealedPortEnds: attempt 2's first HELLO fails on
// the first port's successor key, leaving a start of epoch 2 pending there.
// The second port is then sealed in the store by hand (the port order of
// the seal no longer produces this state). The next HELLO settles the
// pending start, seals the first port at its durable length and answers
// complete, instead of failing on the pending start for good.
func TestPendingStartBesideASealedPortEnds(t *testing.T) {
	gate := &failPut{}
	e := newTestEnv(t, twoOutputs(stream.ModeAtomic), func(c *Config) {
		gate.Store = c.Store
		c.Store = gate
		c.writeTimeout = 300 * time.Millisecond
	})
	gate.key = stream.SuccessorKey("p", e.key("src", "a"), 1)
	da, db := payload(1500, 83), payload(800, 84)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(1, 0, da)
	c.sendData(2, 0, db)
	c.waitAck(1, 1500)
	c.waitAck(2, 800)
	c.close()

	gate.set(true)
	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindStore)
	gate.set(false)
	require.True(t, e.startPending("src", "a"), "the failed HELLO left no pending start on a")
	require.False(t, e.exists(gate.key), "a's successor key of epoch 1 in the store")

	ctx := context.Background()
	kb := e.key("src", "b")
	crc := wire.CRC32C(db)
	succ := stream.SealSuccessor(800, crc).Encode()
	require.NoError(t, e.mem.PutIfAbsent(ctx, stream.SuccessorKey("p", kb, 1), succ, wire.CRC32C(succ)))
	marker, err := stream.SealedMarker(800, crc)
	require.NoError(t, err)
	require.NoError(t, e.mem.PutIfAbsent(ctx, stream.SealedKey("p", kb), marker, wire.CRC32C(marker)))

	var complete bool
	for i := 0; i < 3 && !complete; i++ {
		c = dial(t, e.addr)
		c.send(&wire.Hello{Token: token("src", 2)})
		switch m := c.recv().(type) {
		case *wire.HelloAck:
			require.True(t, m.Complete, "HELLO_ACK not complete: %+v", m)
			complete = true
		case *wire.ErrorMsg:
			require.Equal(t, wire.KindStore, m.Kind, "error: %s", m.Message)
			t.Logf("HELLO %d: %s", i+1, m.Message)
		default:
			t.Fatalf("want HELLO_ACK or ERROR, got %#v", m)
		}
		c.close()
	}
	require.True(t, complete, "no HELLO of attempt 2 answered complete")
	for port, want := range map[string][]byte{"a": da, "b": db} {
		require.True(t, e.exists(stream.SealedKey("p", e.key("src", port))), "%s not sealed", port)
		require.Equal(t, want, e.content("src", port))
	}
	require.False(t, e.exists(stream.EpochKey("p", e.key("src", "a"), 2, 0)), "epoch 2 started on a")
}

// TestReconnectOfAnEpochNobodyStarted: attempt 2's first HELLO at B fails
// on the successor key, which never lands, and no coordinator serves the
// attempt. Its reconnect to B is refused: the settle drops the pending
// start, and the store does not show epoch 2.
func TestReconnectOfAnEpochNobodyStarted(t *testing.T) {
	k := stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}
	a, b, gate := failingOwner(t, pipeline(stream.ModeAtomic), stream.SuccessorKey("p", k, 1))
	src := dial(t, a.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(2000, 85))
	src.waitAck(out, 2000)
	src.close()

	gate.set(true)
	c := dial(t, b.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindStore)
	gate.set(false)
	require.True(t, b.startPending("src", "output"), "the failed HELLO left no pending start on B")
	require.False(t, b.exists(stream.SuccessorKey("p", k, 1)), "epoch 1's successor key in the store")

	c = dial(t, b.addr)
	c.send(&wire.Hello{Token: token("src", 2), Reconnect: true, Sent: map[string]uint64{"output": 0}})
	m := c.expectError(wire.KindProtocol)
	require.Contains(t, m.Message, "reconnect of attempt 2, stream output is at epoch 1")
	require.False(t, b.exists(stream.SuccessorKey("p", k, 1)), "epoch 1's successor key written")
}
