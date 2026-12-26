package coord

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// A first HELLO whose HELLO_ACK was lost to a coordinator restart is retried
// on the fresh coordinator and answered exactly as the first time.
func TestRetriedFirstHelloAfterRestart(t *testing.T) {
	for _, mode := range []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			e := newTestEnv(t, pipeline(mode))
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			first := payload(2000, 30)
			c.sendData(out, 0, first)
			c.waitAck(out, 2000)
			if mode == stream.ModeCheckpoint {
				checkpointTo(c, 1, 0, 1500, `{"k":1}`)
				e.eventually(func() bool { return e.status("src").Ports[0].Released == 1500 }, "released 1500")
			}
			c.close()

			c = dial(t, e.addr)
			want := c.hello(token("src", 2), false)
			wantWindow := c.firstWindow(out)
			e.restart()

			c = dial(t, e.addr)
			got := c.hello(token("src", 2), false)
			require.Equal(t, want, got)
			require.Equal(t, wantWindow, c.firstWindow(out))
			at := got.Outputs[0].Durable
			tail := []byte("tail")
			c.sendData(out, at, tail)
			c.send(&wire.EOS{Port: out, Bytes: at + uint64(len(tail))})
			e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
			require.Equal(t, append(first[:at:at], tail...), e.content("src", "output"))
		})
	}
}

func TestRetriedFirstHelloAfterEpochWroteData(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.close()
	c = dial(t, e.addr)
	c.hello(token("src", 2), false)
	c.sendData(out, 0, payload(100, 31))
	c.waitAck(out, 100)
	e.restart()

	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindProtocol)
	// The live attempt can still reconnect.
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), true)
	require.Equal(t, uint64(100), ack.Outputs[0].Durable)
}

// A zombie of an older attempt reaching a fresh coordinator is rejected for
// good and does not block the live attempt.
func TestZombieAttemptAfterRestart(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.close()
	c = dial(t, e.addr)
	c.hello(token("src", 2), false)
	c.sendData(out, 0, payload(100, 32))
	c.waitAck(out, 100)
	e.restart()

	for _, reconnect := range []bool{false, true} {
		z := dial(t, e.addr)
		z.send(&wire.Hello{Token: token("src", 1), Reconnect: reconnect})
		z.expectError(wire.KindSuperseded)
	}
	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), true)
	require.Equal(t, 2, ack.Epoch)
	require.Equal(t, uint64(100), ack.Outputs[0].Durable)
	require.Equal(t, 2, e.status("src").Attempt)
}

// A retried first HELLO after a restart where only some ports got their
// epoch-start marker resumes those and starts the others.
func TestRetriedFirstHelloPartialMarkers(t *testing.T) {
	nodes := []NodeSpec{{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"a", "b"}}}
	e := newTestEnv(t, nodes)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	a, b := payload(100, 33), payload(50, 34)
	c.sendData(1, 0, a)
	c.sendData(2, 0, b)
	c.waitAck(1, 100)
	c.waitAck(2, 50)
	e.restart()
	// Attempt 2's first HELLO wrote port a's marker, then the coordinator died.
	ctx := context.Background()
	require.NoError(t, e.mem.PutIfAbsent(ctx, stream.EpochKey(e.cfg.Prefix, e.key("src", "a"), 2, 100), nil, wire.CRC32C(nil)))

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, 2, ack.Epoch)
	require.Len(t, ack.Outputs, 2)
	require.Equal(t, uint64(100), ack.Outputs[0].Durable)
	require.Equal(t, uint64(100), ack.Outputs[0].Released)
	require.Equal(t, uint64(50), ack.Outputs[1].Durable)
	require.Equal(t, uint64(50), ack.Outputs[1].Released)
	require.True(t, e.exists(stream.EpochKey(e.cfg.Prefix, e.key("src", "b"), 2, 50)))

	c.sendData(1, 100, []byte("A"))
	c.sendData(2, 50, []byte("B"))
	c.send(&wire.EOS{Port: 1, Bytes: 101})
	c.send(&wire.EOS{Port: 2, Bytes: 51})
	e.eventually(func() bool {
		st := e.status("src")
		return st.Ports[0].Sealed && st.Ports[1].Sealed
	}, "sealed")
	require.Equal(t, append(a, 'A'), e.content("src", "a"))
	require.Equal(t, append(b, 'B'), e.content("src", "b"))
}

// TestStalledEpochStartIsBounded: an epoch start whose marker write the
// store does not answer holds the node's HELLO (and its helloMu) no longer
// than the write timeout: the HELLO is answered with the retryable store
// error, and the retry, once the store answers, starts the epoch.
func TestStalledEpochStartIsBounded(t *testing.T) {
	const bound = 200 * time.Millisecond
	st := &stallingStore{match: ".epoch"}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), withWriteTimeout(bound), func(c *Config) {
		st.Store = c.Store
		c.Store = st
	})
	st.stalled.Store(true)
	start := time.Now()
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 1)})
	c.expectError(wire.KindStore)
	require.Less(t, time.Since(start), bound+waitFor/2, "HELLO not bounded by the write timeout")

	st.stalled.Store(false)
	c = dial(t, e.addr)
	c.hello(token("src", 1), false)
}

// TestHelloRefreshWaitsForAFlushInFlight (review M3): no session of src is
// live, its log is behind the store (another owner started epoch 3), and a
// stand-in flusher holds the log's write token when attempt 2's HELLO
// refreshes the log. The refresh waits for that write rather than skip, so
// the HELLO sees epoch 3 and refuses attempt 2 as superseded, writing no
// marker the store contradicts.
func TestHelloRefreshWaitsForAFlushInFlight(t *testing.T) {
	ctx := context.Background()
	var (
		hold atomic.Pointer[chan struct{}]
		held = make(chan struct{}, 1)
	)
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.Segment.FlushHook = func() {
			if ch := hold.Load(); ch != nil {
				held <- struct{}{}
				<-*ch
			}
		}
		c.Segment.TokenBusyHook = func() {
			if ch := hold.Swap(nil); ch != nil {
				close(*ch)
			}
		}
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(1000, 48))
	src.waitAck(out, 1000)
	src.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "src gone")

	other, err := stream.Open(ctx, e.mem, e.cfg.Prefix, e.key("src", "output"), stream.ModeReplay, stream.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	require.NoError(t, other.StartEpoch(ctx, 3, 1000))
	require.NoError(t, other.Append(1000, payload(100, 49)))
	require.NoError(t, other.Flush(ctx))

	l := e.srv.lookupRun(testNS, testRun).stream("src", "output").log
	ch := make(chan struct{})
	hold.Store(&ch)
	flushed := make(chan error, 1)
	go func() { flushed <- l.Flush(ctx) }() // the stand-in flusher
	<-held

	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2)})
	c.expectError(wire.KindSuperseded)
	require.NoError(t, <-flushed)
	require.False(t, e.exists(stream.EpochKey(e.cfg.Prefix, e.key("src", "output"), 2, 1000)), "no marker of epoch 2")
}
