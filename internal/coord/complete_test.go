package coord

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

var allModes = []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic}

// expectComplete sends a HELLO and expects a HELLO_ACK for a complete node,
// with no WINDOW, ACK or input after it.
func (c *testClient) expectComplete(h *wire.Hello) *wire.HelloAck {
	c.t.Helper()
	c.send(h)
	m := c.recv()
	ack, ok := m.(*wire.HelloAck)
	require.True(c.t, ok, "want HelloAck, got %#v", m)
	require.True(c.t, ack.Complete, "HELLO_ACK not complete: %+v", ack)
	require.Empty(c.t, ack.Outputs)
	c.ping() // nothing but the PING reply comes
	return ack
}

// F1: once every output is sealed, a new attempt or a reconnect of the
// newest attempt is answered complete, on the same coordinator and on a
// fresh one, and the node is done.
func TestNewAttemptAfterAllOutputsSealedIsComplete(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newTestEnv(t, pipeline(mode))
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			data := payload(3000, 50)
			c.sendData(out, 0, data)
			c.send(&wire.EOS{Port: out, Bytes: 3000})
			c.waitEOSEcho(out, 1)
			c.conn.Close() // the pod dies before it exits 0

			c = dial(t, e.addr)
			ack := c.expectComplete(&wire.Hello{Token: token("src", 2)})
			require.Equal(t, 2, ack.Epoch)
			e.eventually(func() bool { return e.status("src").Done }, "done")
			require.Equal(t, 2, e.status("src").Attempt)
			c.close()

			c = dial(t, e.addr)
			c.expectComplete(&wire.Hello{Token: token("src", 2), Reconnect: true})
			c.close()

			e.restart()
			c = dial(t, e.addr)
			c.expectComplete(&wire.Hello{Token: token("src", 3)})
			st := e.status("src")
			require.True(t, st.Done)
			require.Equal(t, 3, st.Attempt)
			require.Equal(t, data, e.content("src", "output"))
			c.close()

			// An older attempt is still superseded.
			c = dial(t, e.addr)
			c.send(&wire.Hello{Token: token("src", 2)})
			c.expectError(wire.KindSuperseded)
		})
	}
}

// F1: a node with input whose outputs are all sealed is complete even if
// its input EOS was never recorded; its consumer is marked finished.
func TestCompleteMarksConsumerFinished(t *testing.T) {
	const lag, window = 1024, 1024
	e := newTestEnv(t, fedPipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	up := dial(t, e.addr)
	up.hello(token("up", 1), false)
	held := fillWindow(up, 1<<20)

	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.grant(held)
	c.waitInput(held)
	c.sendData(out, 0, []byte("done"))
	c.send(&wire.EOS{Port: out, Bytes: 4})
	c.waitEOSEcho(out, 1)
	c.close()
	require.Greater(t, held+4*window, fillWindow(up, int(held)+8*window), "src still lags: up throttled")

	c = dial(t, e.addr)
	c.expectComplete(&wire.Hello{Token: token("src", 2)})
	e.eventually(func() bool { return e.status("src").Done }, "done")
	require.Greater(t, fillWindow(up, int(held)+8*window), held+4*window, "producer still throttled")
}

// F1: a node without outputs whose input EOS was recorded is complete.
func TestLoaderWithFinishedConsumerIsComplete(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(2000, 51))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	n := sink.waitInputEOS()
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: n})
	sink.ping()
	sink.conn.Close()

	for _, h := range []*wire.Hello{{Token: token("sink", 2)}, {Token: token("sink", 2), Reconnect: true}, {Token: token("sink", 3)}} {
		c := dial(t, e.addr)
		ack := c.expectComplete(h)
		require.True(t, ack.HasInput)
		c.close()
	}
	st := e.status("sink")
	require.True(t, st.Done)
	require.Equal(t, 3, st.Attempt)
	require.Equal(t, uint64(2000), st.InputPosition)
}

// sealFirstOfTwo runs attempt 1 of src, whose ports are a and b: it writes a
// to port 1 and b to port 2, waits until both are durable, sends the EOS of
// port 1 only and closes once it is echoed, as a pod that dies between its
// seals.
func sealFirstOfTwo(t *testing.T, e *testEnv, a, b []byte) {
	t.Helper()
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(1, 0, a)
	c.sendData(2, 0, b)
	c.waitAck(1, uint64(len(a)))
	c.waitAck(2, uint64(len(b)))
	c.send(&wire.EOS{Port: 1, Bytes: uint64(len(a))})
	c.waitEOSEcho(1, 1)
	c.close()
}

// requireSealedAsAttempt1 checks that both ports of src hold exactly a and
// b, are sealed, have no epoch-2 marker, and that src is done.
func requireSealedAsAttempt1(t *testing.T, e *testEnv, a, b []byte) {
	t.Helper()
	for port, want := range map[string][]byte{"a": a, "b": b} {
		require.False(t, e.exists(stream.EpochKey(e.cfg.Prefix, e.key("src", port), 2, uint64(len(want)))), "epoch 2 started on %s", port)
		require.Equal(t, want, e.content("src", port), port)
	}
	e.eventually(func() bool { return e.status("src").Done }, "done")
	for _, ps := range e.status("src").Ports {
		require.True(t, ps.Sealed, ps.Name)
	}
}

// R47: a node with some outputs sealed and every output at the epoch that
// sealed them is complete: the next attempt's HELLO seals the others at
// their durable length and is answered complete, on the same coordinator and
// on a fresh one, so no port ever mixes in another attempt's output.
func TestPartiallySealedNodeIsComplete(t *testing.T) {
	for _, mode := range allModes {
		for _, fresh := range []bool{false, true} {
			name := string(mode) + "/same"
			if fresh {
				name = string(mode) + "/fresh"
			}
			t.Run(name, func(t *testing.T) {
				e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}})
				a, b := payload(1500, 52), payload(700, 53)
				sealFirstOfTwo(t, e, a, b)
				if fresh {
					e.restart()
				}
				c := dial(t, e.addr)
				ack := c.expectComplete(&wire.Hello{Token: token("src", 2)})
				require.Equal(t, 2, ack.Epoch)
				c.close()
				requireSealedAsAttempt1(t, e, a, b)
				require.Equal(t, 2, e.status("src").Attempt)
			})
		}
	}
}

// R47: a reconnect of the attempt that sealed one of two ports is answered
// complete, on the same coordinator and on a fresh one that has no live
// epoch on the unsealed port.
func TestPartiallySealedNodeReconnectIsComplete(t *testing.T) {
	for _, mode := range allModes {
		for _, fresh := range []bool{false, true} {
			name := string(mode) + "/same"
			if fresh {
				name = string(mode) + "/fresh"
			}
			t.Run(name, func(t *testing.T) {
				e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}})
				a, b := payload(1500, 52), payload(700, 53)
				sealFirstOfTwo(t, e, a, b)
				if fresh {
					e.restart()
				}
				c := dial(t, e.addr)
				c.expectComplete(&wire.Hello{Token: token("src", 1), Reconnect: true, Sent: map[string]uint64{"a": 1500, "b": 700}})
				c.close()
				requireSealedAsAttempt1(t, e, a, b)
				require.Equal(t, 1, e.status("src").Attempt)
			})
		}
	}
}

// R47: the first output EOS of an attempt makes every output durable before
// its port is sealed: what the other ports accepted is durable once the
// echo arrives, however long their segments would otherwise be buffered.
func TestOutputEOSFlushesEveryPort(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}}, func(c *Config) {
				c.Segment = slowSegments
			})
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			b := payload(700, 56)
			c.sendData(2, 0, b)
			c.sendData(1, 0, payload(100, 57))
			c.ping() // both DATA frames were acted on
			require.Equal(t, uint64(0), e.status("src").Ports[1].Durable, "b flushed before the EOS")
			c.send(&wire.EOS{Port: 1, Bytes: 100})
			c.waitEOSEcho(1, 1)
			st := e.status("src")
			require.True(t, st.Ports[0].Sealed)
			require.False(t, st.Ports[1].Sealed)
			require.Equal(t, uint64(700), st.Ports[1].Durable)
			require.Equal(t, b, e.content("src", "b"))
		})
	}
}

// R47: once an attempt has sent an output EOS, DATA on any of its output
// ports is a protocol error.
func TestDataAfterOutputEOSRejected(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}})
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			c.sendData(1, 0, payload(100, 58))
			c.sendData(2, 0, payload(50, 59))
			c.send(&wire.EOS{Port: 1, Bytes: 100})
			c.waitEOSEcho(1, 1)
			c.sendData(2, 50, []byte("late"))
			c.expectError(wire.KindProtocol)
			require.Equal(t, uint64(50), e.status("src").Ports[1].Durable)
		})
	}
}

// R47: port a sealed by epoch 1 while port b is at epoch 2, a state the
// coordinator no longer produces. A checkpoint or atomic node fails
// permanently, naming the port and the epoch that sealed it; a replay node
// proceeds, its sealed port verified by the shim.
func TestPartiallySealedEpochMismatch(t *testing.T) {
	for _, mode := range allModes {
		t.Run(string(mode), func(t *testing.T) {
			e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: mode, Outputs: []string{"a", "b"}}})
			ctx := context.Background()
			open := func(port string) *stream.Log {
				l, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", port), mode, e.cfg.Segment)
				require.NoError(t, err)
				t.Cleanup(func() { _ = l.Close() })
				return l
			}
			la := open("a")
			require.NoError(t, la.StartEpoch(ctx, 1, 0))
			require.NoError(t, la.Append(0, payload(300, 60)))
			require.NoError(t, la.Seal(ctx))
			lb := open("b")
			require.NoError(t, lb.StartEpoch(ctx, 1, 0))
			require.NoError(t, lb.StartEpoch(ctx, 2, 0))
			require.NoError(t, lb.Append(0, payload(200, 61)))
			require.NoError(t, lb.Flush(ctx))
			require.NoError(t, la.Close())
			require.NoError(t, lb.Close())

			c := dial(t, e.addr)
			if mode == stream.ModeReplay {
				ack := c.hello(token("src", 3), false)
				require.False(t, ack.Complete)
				require.True(t, ack.Outputs[0].Sealed)
				require.Equal(t, uint64(300), ack.Outputs[0].Durable)
				require.False(t, ack.Outputs[1].Sealed)
				require.Equal(t, uint64(200), ack.Outputs[1].Durable)
				return
			}
			c.send(&wire.Hello{Token: token("src", 3)})
			m := c.expectError(wire.KindProtocol)
			require.Contains(t, m.Message, "a sealed by epoch 1")
			require.Contains(t, m.Message, "b at epoch 2")
			st := e.status("src")
			require.Equal(t, 3, st.Attempt)
			require.NotNil(t, st.LastError)
			require.Equal(t, m.Message, st.LastError.Message)
			require.False(t, e.exists(stream.EpochKey(e.cfg.Prefix, e.key("src", "b"), 3, 0)), "epoch 3 started")
			require.False(t, e.exists(stream.SealedKey(e.cfg.Prefix, e.key("src", "b"))), "b sealed")
		})
	}
}

// F1: a checkpoint naming a port sealed by the attempt's own EOS at another
// offset than its length is rejected.
func TestCheckpointSealedPortAtOtherOffsetRejected(t *testing.T) {
	nodes := []NodeSpec{{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"a", "b"}}}
	e := newTestEnv(t, nodes)
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	c.sendData(1, 0, payload(100, 54))
	c.send(&wire.EOS{Port: 1, Bytes: 100})
	c.waitEOSEcho(1, 1)
	c.send(&wire.Checkpoint{Seq: ack.NextCheckpointSeq, Out: map[string]uint64{"a": 50, "b": 0}})
	c.expectError(wire.KindBadControl)
}

// stallFirstSeal holds the first sealed-marker write until its context
// ends, then lets it land anyway, as a write whose reply was lost.
type stallFirstSeal struct {
	objstore.Store
	entered chan struct{}
	once    sync.Once
}

func (g *stallFirstSeal) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, "sealed.json") {
		first := false
		g.once.Do(func() { first = true })
		if first {
			close(g.entered)
			<-ctx.Done()
			if err := g.Store.PutIfAbsent(context.Background(), key, data, crc); err != nil {
				return err
			}
			return ctx.Err()
		}
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

// F1: a new attempt that supersedes a session while it seals leaves the
// seal unconfirmed; the HELLO completes it rather than failing on the
// sealed log. With a second port, that port is then sealed as well (R47)
// and the node is complete either way.
func TestInterruptedSealCompletedByNextAttempt(t *testing.T) {
	for _, last := range []bool{true, false} {
		name := "only port"
		if !last {
			name = "one of two ports"
		}
		t.Run(name, func(t *testing.T) {
			gate := &stallFirstSeal{entered: make(chan struct{})}
			outputs := []string{"output"}
			if !last {
				outputs = append(outputs, "other")
			}
			e := newTestEnv(t, []NodeSpec{{ID: "src", Mode: stream.ModeReplay, Outputs: outputs}}, func(c *Config) {
				gate.Store = c.Store
				c.Store = gate
			})
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			data := payload(2000, 55)
			c.sendData(out, 0, data)
			c.waitAck(out, 2000)
			c.send(&wire.EOS{Port: out, Bytes: 2000})
			<-gate.entered
			c.close() // the pod dies; its session still seals

			c = dial(t, e.addr)
			c.expectComplete(&wire.Hello{Token: token("src", 2)})
			for _, ps := range e.status("src").Ports {
				require.True(t, ps.Sealed, ps.Name)
			}
			require.Equal(t, data, e.content("src", "output"))
		})
	}
}
