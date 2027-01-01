package coord

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const out uint8 = 1 // port ID of "output"

func TestHelloRequiresValidToken(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: "garbage"})
	c.expectError(wire.KindAuth)
}

func TestHelloEmptyToken(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.send(&wire.Hello{})
	c.expectError(wire.KindAuth)
}

func TestHelloFirstFrameMustBeHello(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.send(&wire.Ping{})
	c.expectError(wire.KindAuth)
}

func TestHelloOversizeFirstFrame(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	var hdr [5]byte
	hdr[0] = byte(wire.THello)
	binary.BigEndian.PutUint32(hdr[1:], 64<<10+1)
	_, err := c.conn.Write(hdr[:])
	require.NoError(t, err)
	c.expectError(wire.KindAuth)
}

func TestHelloTimeout(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.helloTimeout = 50 * time.Millisecond })
	c := dial(t, e.addr)
	c.expectError(wire.KindAuth)
}

func TestHelloNodeNotInTopology(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("ghost", 1)})
	c.expectError(wire.KindAuth)
}

func TestPendingConnectionsCapped(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.MaxPendingConns = 1 })
	held := dial(t, e.addr) // holds the only pending slot
	e.eventually(func() bool { return len(e.srv.pending) == 1 }, "first connection pending")
	refused := dial(t, e.addr)
	refused.expectClosed()
	held.hello(token("src", 1), false)
	late := dial(t, e.addr)
	late.hello(token("sink", 1), false)
}

func TestProducerAckAfterDurable(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	require.Equal(t, "replay", ack.Mode)
	require.Equal(t, 1, ack.Epoch)
	require.False(t, ack.HasInput)
	require.Equal(t, uint64(1), ack.NextCheckpointSeq)
	require.Equal(t, []wire.PortState{{Name: "output", ID: out}}, ack.Outputs)

	data := payload(3000, 1)
	c.sendData(out, 0, data)
	c.waitAck(out, 3000)
	require.Equal(t, data, e.content("src", "output"))
}

func TestProducerWindowIsAbsolute(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.ProducerWindow = 4096
		c.Segment = slowSegments
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.waitWindow(out, 4096)
	require.Equal(t, uint64(4096), c.windows[out])
	c.sendData(out, 0, payload(2048, 2))
	c.waitAck(out, 2048)
	c.waitWindow(out, 2048+4096)
	require.Equal(t, uint64(2048+4096), c.windows[out])
}

func TestDefaultWindowAndLagLimit(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.RunBudget = 0 })
	require.Equal(t, uint64(16<<20), e.srv.cfg.ProducerWindow)
	require.Equal(t, uint64(1<<30), e.srv.cfg.DefaultLagLimit)
	require.Equal(t, 256, e.srv.cfg.MaxPendingConns)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.waitWindow(out, 16<<20)
}

func TestDataBeyondWindow(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.ProducerWindow = 1000 })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.waitWindow(out, 1000)
	c.send(&wire.Data{Port: out, Offset: 0, Bytes: payload(1001, 3)})
	c.expectError(wire.KindProtocol)
}

func TestDataOnUnknownPort(t *testing.T) {
	for _, port := range []uint8{wire.InputPort, 2} {
		e := newTestEnv(t, pipeline(stream.ModeReplay))
		c := dial(t, e.addr)
		c.hello(token("src", 1), false)
		c.send(&wire.Data{Port: port, Offset: 0, Bytes: []byte("x")})
		c.expectError(wire.KindProtocol)
	}
}

func TestDataOffsetGap(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.send(&wire.Data{Port: out, Offset: 10, Bytes: []byte("x")})
	c.expectError(wire.KindProtocol)
}

func TestPing(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.send(&wire.Ping{})
	for {
		if _, ok := c.recv().(*wire.Ping); ok {
			return
		}
	}
}

func TestResendAfterReconnect(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(6000, 4)
	c.sendData(out, 0, data[:5000])
	c.waitAck(out, 4096)
	c.close()

	e.eventually(func() bool { return !e.status("src").Connected }, "old session gone")
	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, 1, ack.Epoch)
	// The ended session's buffered bytes were flushed.
	require.Equal(t, uint64(5000), ack.Outputs[0].Durable)
	// A resend overlapping what is durable is accepted.
	c.sendData(out, 4096, data[4096:])
	c.send(&wire.EOS{Port: out, Bytes: 6000})
	c.waitAck(out, 6000)
	require.Equal(t, data, e.content("src", "output"))
}

func TestReconnectToFreshServer(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(6000, 5)
	c.sendData(out, 0, data[:5000])
	c.waitAck(out, 4096)
	e.restart() // buffered bytes beyond 4096 are lost

	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, 1, ack.Epoch)
	require.Equal(t, uint64(4096), ack.Outputs[0].Durable)
	require.Equal(t, uint64(4096), ack.Outputs[0].Released)
	c.sendData(out, 4096, data[4096:])
	c.send(&wire.EOS{Port: out, Bytes: 6000})
	c.waitAck(out, 6000)
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, data, e.content("src", "output"))
}

func TestReconnectWithWrongAttemptOnFreshServer(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 6))
	c.waitAck(out, 100)
	e.restart()
	c = dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 2), Reconnect: true})
	c.expectError(wire.KindProtocol)
}

func TestNewAttemptReplayState(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(3000, 7)
	c.sendData(out, 0, data)
	c.waitAck(out, 3000)
	c.close()

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, 2, ack.Epoch)
	require.Equal(t, uint64(0), ack.InputStart)
	p := ack.Outputs[0]
	require.Equal(t, uint64(3000), p.Released)
	require.Equal(t, uint64(3000), p.Durable)
	require.Equal(t, []wire.SegmentRef{
		{Start: 0, Len: 1024, CRC: wire.CRC32C(data[:1024])},
		{Start: 1024, Len: 1024, CRC: wire.CRC32C(data[1024:2048])},
		{Start: 2048, Len: 952, CRC: wire.CRC32C(data[2048:])},
	}, p.Segments)
	c.waitWindow(out, 3000+floorWindow)
}

func TestNewAttemptClosesOlderConnection(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	old := dial(t, e.addr)
	old.hello(token("src", 1), false)
	c := dial(t, e.addr)
	c.hello(token("src", 2), false)
	old.expectError(wire.KindSuperseded)
	require.Equal(t, 2, e.status("src").Attempt)
}

func TestStaleAttemptRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 2), false)
	stale := dial(t, e.addr)
	stale.send(&wire.Hello{Token: token("src", 1)})
	stale.expectError(wire.KindSuperseded)
	stale = dial(t, e.addr)
	stale.send(&wire.Hello{Token: token("src", 1), Reconnect: true})
	stale.expectError(wire.KindSuperseded)
}

// fedPipeline is pipeline(mode) with src reading the output of "up", a
// replay-mode extractor, so that src's checkpoints can cover input.
func fedPipeline(mode stream.Mode) []NodeSpec {
	return append([]NodeSpec{{ID: "up", Mode: stream.ModeReplay, Outputs: []string{"output"}}},
		NodeSpec{ID: "src", Mode: mode, Outputs: []string{"output"}, Input: &EdgeRef{Node: "up", Port: "output"}},
		NodeSpec{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}})
}

// feed has "up" produce n bytes as a sealed stream, once per test env.
func feed(e *testEnv, n int) {
	e.t.Helper()
	up := dial(e.t, e.addr)
	up.hello(token("up", 1), false)
	produce(up, payload(n, 99))
}

// receiveAll has src's client c take its whole input, up to the input EOS.
func receiveAll(c *testClient) uint64 {
	c.t.Helper()
	c.grant(1 << 30)
	return c.waitInputEOS()
}

// checkpointTo sends a valid checkpoint for "output".
func checkpointTo(c *testClient, seq, in, outAt uint64, state string) {
	c.send(&wire.Checkpoint{Seq: seq, In: in, Out: map[string]uint64{"output": outAt}, State: json.RawMessage(state)})
}

func TestNewAttemptCheckpointState(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	feed(e, 1000)
	c := dial(t, e.addr)
	ack := c.hello(token("src", 1), false)
	require.Equal(t, "checkpoint", ack.Mode)
	require.Nil(t, ack.State)
	receiveAll(c)
	first := payload(1000, 8)
	c.sendData(out, 0, first)
	checkpointTo(c, 1, 700, 500, `{"c":1}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 500 }, "released 500")
	c.close()

	c = dial(t, e.addr)
	ack = c.hello(token("src", 2), false)
	require.Equal(t, uint64(700), ack.InputStart)
	require.JSONEq(t, `{"c":1}`, string(ack.State))
	require.Equal(t, uint64(2), ack.NextCheckpointSeq)
	require.Equal(t, uint64(500), ack.Outputs[0].Durable)
	require.Equal(t, uint64(500), ack.Outputs[0].Released)
	require.Nil(t, ack.Outputs[0].Segments)
	more := payload(300, 9)
	c.sendData(out, 500, more)
	c.send(&wire.EOS{Port: out, Bytes: 800})
	c.waitAck(out, 800)
	require.Equal(t, append(first[:500:500], more...), e.content("src", "output"))
}

func TestCheckpointFreshServerReappliesRelease(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(1000, 10))
	checkpointTo(c, 1, 0, 500, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 500 }, "released 500")

	e.restart()
	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, uint64(500), ack.Outputs[0].Released)
	require.Equal(t, uint64(500), e.status("src").Ports[0].Released)

	e.restart()
	c = dial(t, e.addr)
	ack = c.hello(token("src", 2), false)
	require.Equal(t, uint64(500), ack.Outputs[0].Released)
	require.Equal(t, uint64(500), ack.Outputs[0].Durable)
	require.Equal(t, uint64(500), e.status("src").Ports[0].Released)
}

func TestNextCheckpointSeqAfterRestart(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(1000, 11))
	checkpointTo(c, 1, 0, 100, `{}`)
	checkpointTo(c, 2, 0, 200, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 200 }, "released 200")

	e.restart()
	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, uint64(3), ack.NextCheckpointSeq)
	checkpointTo(c, 3, 0, 300, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 300 }, "released 300")
	checkpointTo(c, 3, 0, 400, `{}`) // not above the last accepted seq
	c.expectError(wire.KindBadControl)

	c = dial(t, e.addr)
	ack = c.hello(token("src", 2), false)
	require.Equal(t, uint64(4), ack.NextCheckpointSeq)
}

func TestNewAttemptAtomicStartsAtZero(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeAtomic))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(3000, 12))
	c.waitAck(out, 3000)
	c.close()

	c = dial(t, e.addr)
	ack := c.hello(token("src", 2), false)
	require.Equal(t, "atomic", ack.Mode)
	require.Equal(t, uint64(0), ack.InputStart)
	require.Equal(t, uint64(0), ack.Outputs[0].Durable)
	require.Equal(t, uint64(0), ack.Outputs[0].Released)
	c.sendData(out, 0, []byte("fresh"))
	c.send(&wire.EOS{Port: out, Bytes: 5})
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, []byte("fresh"), e.content("src", "output"))
}

func TestCheckpointReleasesAfterDurable(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(600, 13))
	checkpointTo(c, 1, 0, 500, `{"s":1}`)
	ckKey := stream.CheckpointKey(e.cfg.Prefix, testNS, testRun, "src", 1)
	c.ping() // the checkpoint has been accepted; it waits for durability
	require.False(t, e.exists(ckKey))
	require.Equal(t, uint64(0), e.status("src").Ports[0].Released)

	c.sendData(out, 600, payload(500, 14)) // completes the first segment
	c.waitAck(out, 1024)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 500 }, "released 500")
	require.True(t, e.exists(ckKey))
}

func TestCheckpointValidation(t *testing.T) {
	cases := map[string]func(c *testClient){
		"out beyond next": func(c *testClient) { checkpointTo(c, 1, 0, 1001, `{}`) },
		"seq zero":        func(c *testClient) { checkpointTo(c, 0, 0, 10, `{}`) },
		"seq repeated": func(c *testClient) {
			checkpointTo(c, 1, 0, 10, `{}`)
			checkpointTo(c, 1, 0, 20, `{}`)
		},
		"in beyond delivered": func(c *testClient) { checkpointTo(c, 1, 1001, 10, `{}`) },
		"in backwards": func(c *testClient) {
			checkpointTo(c, 1, 700, 10, `{}`)
			checkpointTo(c, 2, 600, 20, `{}`)
		},
		"out backwards": func(c *testClient) {
			checkpointTo(c, 1, 0, 20, `{}`)
			checkpointTo(c, 2, 0, 10, `{}`)
		},
		"missing port": func(c *testClient) { c.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{}}) },
		"unknown port": func(c *testClient) {
			c.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{"output": 1, "other": 1}})
		},
		"state too large": func(c *testClient) {
			big := `"` + string(bytesOf('a', stream.MaxStateBytes)) + `"`
			checkpointTo(c, 1, 0, 10, big)
		},
	}
	for name, send := range cases {
		t.Run(name, func(t *testing.T) {
			e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
			feed(e, 1000)
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			require.Equal(t, uint64(1000), receiveAll(c))
			c.sendData(out, 0, payload(1000, 15))
			send(c)
			c.expectError(wire.KindBadControl)
		})
	}
}

func bytesOf(b byte, n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = b
	}
	return p
}

func TestCheckpointInReplayModeRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	checkpointTo(c, 1, 0, 0, `{}`)
	c.expectError(wire.KindBadControl)
}

func TestEOSSeals(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 16))
	c.send(&wire.EOS{Port: out, Bytes: 100})
	c.waitEOSEcho(out, 1)
	require.True(t, e.exists(stream.SealedKey(e.cfg.Prefix, e.key("src", "output"))), "sealed.json")
	c.send(&wire.Data{Port: out, Offset: 100, Bytes: []byte("late")})
	c.expectError(wire.KindProtocol)
}

func TestEOSCountMismatch(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 17))
	c.send(&wire.EOS{Port: out, Bytes: 99})
	c.expectError(wire.KindProtocol)
}

func TestLagHoldsWindow(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = 1000
		c.ProducerWindow = 4096
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.waitWindow(out, 4096)
	c.sendData(out, 0, payload(2048, 18))
	c.waitAck(out, 2048) // a WINDOW granted at 2048 would precede this ACK
	require.Equal(t, uint64(4096), c.windows[out], "window held while the consumer lags")

	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(t, r)
	r.updateConsumer("src", "output", "sink", 2048, false)
	c.waitWindow(out, 2048+4096)
}

func TestEdgeLagLimitZeroIsUnlimited(t *testing.T) {
	zero := uint64(0)
	nodes := pipeline(stream.ModeReplay)
	nodes[1].Input.LagLimit = &zero
	e := newTestEnv(t, nodes, func(c *Config) {
		c.DefaultLagLimit = 1
		c.ProducerWindow = 4096
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(2048, 19))
	c.waitWindow(out, 2048+4096)
}

func TestFencedRunSendsNotOwner(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	// Another writer already holds this attempt's first segment.
	key := stream.SegmentKey(e.cfg.Prefix, e.key("src", "output"), 1, 0)
	other := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(context.Background(), key, other, wire.CRC32C(other)))
	c.sendData(out, 0, payload(1024, 20)) // a whole segment: the flusher writes it and is fenced
	// No further DATA: the background fence alone must reach every session.
	c.expectError(wire.KindNotOwner)
	sink.expectError(wire.KindNotOwner)
	require.Nil(t, e.srv.lookupRun(testNS, testRun))
}

func TestNodeStatusAfterEOS(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	_, ok := e.srv.NodeStatus(testNS, testRun, "src")
	require.False(t, ok)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	st := e.status("src")
	require.Equal(t, 1, st.Attempt)
	require.True(t, st.Connected)
	require.False(t, st.Done)

	c.sendData(out, 0, payload(100, 21))
	c.send(&wire.EOS{Port: out, Bytes: 100})
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	c.close()
	e.eventually(func() bool { return e.status("src").Done }, "done")
	st = e.status("src")
	require.False(t, st.Connected)
	require.Nil(t, st.LastError)
	require.Equal(t, []PortStatus{{Name: "output", Durable: 100, Released: 100, Sealed: true}}, st.Ports)
}

func TestNodeStatusAfterShimError(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	sent := wire.ErrorMsg{Kind: wire.KindExit, Message: "boom", ExitCode: 3}
	c.send(&sent)
	c.expectClosed()
	e.eventually(func() bool { return !e.status("src").Connected }, "disconnected")
	st := e.status("src")
	require.Equal(t, &sent, st.LastError)
	require.False(t, st.Done)
}

// TestFailedAttemptOutputDurableWhenEnded: once the status shows a failed
// attempt's session ended, every byte it delivered is durable and, in
// replay mode, released, without waiting for the segment age. The
// operator's restart rule reads progress right then; output still buffered
// would surface as progress of the next attempt instead.
func TestFailedAttemptOutputDurableWhenEnded(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 24))
	c.send(&wire.ErrorMsg{Kind: wire.KindExit, Message: "boom", ExitCode: 1})
	c.expectClosed()
	e.eventually(func() bool { return !e.status("src").Connected }, "disconnected")
	require.Equal(t, []PortStatus{{Name: "output", Durable: 100, Released: 100}}, e.status("src").Ports)
}

// TestDroppedConnectionOutputDurableWhenEnded: the same for a connection
// that just ends, as when the shim is killed.
func TestDroppedConnectionOutputDurableWhenEnded(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 25))
	c.ping() // the DATA has been acted on
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "disconnected")
	require.Equal(t, []PortStatus{{Name: "output", Durable: 100, Released: 100}}, e.status("src").Ports)
}

func TestShutdownDoesNotSeal(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 22))
	c.waitAck(out, 100)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, e.srv.Shutdown(ctx))
	c.expectClosed()
	require.False(t, e.exists(stream.SealedKey(e.cfg.Prefix, e.key("src", "output"))))
	_, err := net.Dial("tcp", e.addr)
	require.Error(t, err)
}

func TestNewAttemptWindowStartsAtEpoch(t *testing.T) {
	const window = 1024
	e := newTestEnv(t, pipeline(stream.ModeAtomic), func(c *Config) { c.ProducerWindow = window })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	data := payload(3*window, 23)
	for i := uint64(0); i < 3; i++ {
		c.waitWindow(out, (i+1)*window)
		c.sendData(out, i*window, data[i*window:(i+1)*window])
		c.waitAck(out, (i+1)*window)
	}
	c.close()

	c = dial(t, e.addr)
	c.hello(token("src", 2), false)
	require.Equal(t, uint64(window), c.firstWindow(out))
	c.send(&wire.Data{Port: out, Offset: 0, Bytes: payload(window+1, 24)})
	c.expectError(wire.KindProtocol)
}

func TestCheckpointRestartWindowStartsAtCheckpoint(t *testing.T) {
	const window = 1024
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) { c.ProducerWindow = window })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(window, 25))
	checkpointTo(c, 1, 0, 100, `{}`)
	c.waitAck(out, window)
	c.waitWindow(out, 2*window)
	// Neither says that the checkpoint is stored, and an attempt started
	// before that rightly resumes at 0. The release follows the store.
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 100 }, "released 100")
	c.close()

	c = dial(t, e.addr)
	c.hello(token("src", 2), false)
	require.Equal(t, uint64(100+window), c.firstWindow(out))
}

func TestCheckpointSeqMaySkip(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(1000, 26))
	checkpointTo(c, 1, 0, 100, `{}`)
	checkpointTo(c, 5, 0, 200, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 200 }, "released 200")
	c.close()
	e.eventually(func() bool { return !e.status("src").Connected }, "disconnected")

	c = dial(t, e.addr)
	ack := c.hello(token("src", 1), true)
	require.Equal(t, uint64(6), ack.NextCheckpointSeq, "last accepted + 1")
}

func TestPendingCheckpointsCoalesce(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint), func(c *Config) { c.Segment = slowSegments })
	feed(e, 1024) // a whole segment: durable and released at once
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	receiveAll(c)
	c.sendData(out, 0, payload(100, 27)) // buffered: not durable
	pad := bytesOf('a', 200<<10)
	const n = 1000

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 1; i <= n; i++ {
		// Built by hand: encoding 200 KiB of JSON per frame is slow under -race.
		p := fmt.Appendf(nil, `{"seq":%d,"in":%d,"out":{"output":100},"state":{"i":%d,"pad":"`, i, i, i)
		p = append(append(p, pad...), `"}}`...)
		require.NoError(t, wire.WriteFrame(c.conn, wire.Frame{Type: wire.TCheckpoint, Payload: p}))
	}
	c.ping()
	runtime.GC()
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	require.Less(t, growth, int64(8<<20), "pending checkpoints must not accumulate")
	require.Equal(t, uint64(0), e.status("src").Ports[0].Released)

	c.sendData(out, 100, payload(924, 28)) // completes a segment
	ctx := context.Background()
	e.eventually(func() bool {
		ck, err := stream.LatestCheckpoint(ctx, e.mem, e.cfg.Prefix, testNS, testRun, "src")
		return err == nil && ck != nil && ck.Seq == n
	}, "last checkpoint stored")
	ck, err := stream.LatestCheckpoint(ctx, e.mem, e.cfg.Prefix, testNS, testRun, "src")
	require.NoError(t, err)
	require.Equal(t, uint64(n), ck.In)
	require.Contains(t, string(ck.State), fmt.Sprintf(`"i":%d,`, n))
	require.Equal(t, ck.Out["output"], e.status("src").Ports[0].Released)
}

// storedCheckpoints counts the node's stored checkpoint objects.
func (e *testEnv) storedCheckpoints(node string) int {
	e.t.Helper()
	seqs, err := stream.ListCheckpoints(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, node)
	require.NoError(e.t, err)
	return len(seqs)
}

// gatedSegments holds every segment write until the test grants it, so the
// test decides when flushes complete. Other objects are written at once.
type gatedSegments struct {
	objstore.Store
	tokens chan struct{}
	open   atomic.Bool
}

func (g *gatedSegments) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, ".seg") && !g.open.Load() {
		select {
		case <-g.tokens:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return g.Store.PutIfAbsent(ctx, key, data, crc)
}

// A shim that checkpoints at Next while producing, with each checkpoint
// arriving before the flush that would make the previous one durable, still
// gets checkpoints stored and released as it goes.
func TestCheckpointsProgressUnderSteadyLoad(t *testing.T) {
	const segment = 64
	clock := newFakeClock()
	gate := &gatedSegments{tokens: make(chan struct{}, 1<<16)}
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: segment, SegmentAge: time.Hour, Now: clock.Now}
		gate.Store = c.Store
		c.Store = gate
	})
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	// Next stays 1 past a segment boundary (65, then 64 per iteration): the
	// newest checkpoint's Out is never durable before the next DATA and
	// checkpoint arrive.
	const iterations = 400
	var sent uint64
	var stored []int
	for i := 1; i <= iterations; i++ {
		chunk := uint64(segment)
		if i == 1 {
			chunk++
		}
		c.send(&wire.Data{Port: out, Offset: sent, Bytes: payload(int(chunk), byte(i))})
		checkpointTo(c, uint64(i), 0, sent+chunk, `{}`)
		c.ping() // DATA and checkpoint are accepted; only now may the flush complete
		for range (sent+chunk)/segment - sent/segment {
			gate.tokens <- struct{}{}
		}
		sent += chunk
		clock.Advance(time.Second) // stays far below SegmentAge during the loop
		if i%50 == 0 {
			whole := sent / segment * segment
			e.eventually(func() bool { return e.status("src").Ports[0].Durable == whole }, "segments flushed")
			prev := 0
			if len(stored) > 0 {
				prev = stored[len(stored)-1]
			}
			e.eventually(func() bool { return e.storedCheckpoints("src") > prev }, "a checkpoint stored while producing")
			stored = append(stored, e.storedCheckpoints("src"))
			require.Greater(t, e.status("src").Ports[0].Released, uint64(0), "released while producing")
		}
	}

	gate.open.Store(true)
	clock.Advance(2 * time.Hour) // the tail ages and is flushed
	ctx := context.Background()
	e.eventually(func() bool {
		ck, err := stream.LatestCheckpoint(ctx, e.mem, e.cfg.Prefix, testNS, testRun, "src")
		return err == nil && ck != nil && ck.Seq == iterations
	}, "final checkpoint stored")
	e.eventually(func() bool { return e.status("src").Ports[0].Released == sent }, "released == final Out")
}

func TestCheckpointSeqBounded(t *testing.T) {
	cases := map[string]struct {
		seqs []uint64
		ok   bool
	}{
		"max uint64":        {[]uint64{math.MaxUint64}, false},
		"largest jump":      {[]uint64{1 << 20}, true},
		"jump too large":    {[]uint64{1<<20 + 1}, false},
		"jump from last":    {[]uint64{5, 5 + 1<<20}, true},
		"too far from last": {[]uint64{5, 5 + 1<<20 + 1}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
			c := dial(t, e.addr)
			c.hello(token("src", 1), false)
			c.sendData(out, 0, payload(10, 35))
			for _, seq := range tc.seqs {
				checkpointTo(c, seq, 0, 10, `{}`)
			}
			if !tc.ok {
				c.expectError(wire.KindBadControl)
				return
			}
			c.ping()
			last := tc.seqs[len(tc.seqs)-1]
			e.eventually(func() bool { return e.status("src").Ports[0].Released == 10 }, "released")
			e.eventually(func() bool {
				ck, err := stream.LatestCheckpoint(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src")
				return err == nil && ck != nil && ck.Seq == last
			}, "stored")
		})
	}
}

func TestStoredCheckpointAtMaxSeq(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	require.NoError(t, stream.SaveCheckpoint(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src",
		stream.Checkpoint{Seq: math.MaxUint64, Epoch: 1, Out: map[string]uint64{"output": 0}}))
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("src", 1)})
	m := c.expectError(wire.KindStore)
	require.Contains(t, m.Message, "sequence")
}

// A watcher of a superseded session that read Durable before the new epoch
// truncated the stream must not raise the new epoch's window.
func TestSupersededWatcherCannotGrant(t *testing.T) {
	const window = 1024
	var (
		armed   atomic.Bool
		entered = make(chan struct{})
		release = make(chan struct{})
	)
	e := newTestEnv(t, pipeline(stream.ModeAtomic), func(c *Config) {
		c.ProducerWindow = window
		c.watchHook = func(attempt int) {
			if attempt == 1 && armed.CompareAndSwap(true, false) {
				close(entered)
				<-release
			}
		}
	})
	old := dial(t, e.addr)
	old.hello(token("src", 1), false)
	data := payload(3*window, 36)
	for i := uint64(0); i < 3; i++ {
		old.waitWindow(out, (i+1)*window)
		old.sendData(out, i*window, data[i*window:(i+1)*window])
		old.waitAck(out, (i+1)*window)
	}
	armed.Store(true)
	e.srv.lookupRun(testNS, testRun).updateConsumer("src", "output", "sink", 0, false) // wakes the old watcher
	<-entered                                                                          // it has read Durable == 3*window and waits before granting

	c := dial(t, e.addr)
	c.hello(token("src", 2), false)
	require.Equal(t, uint64(window), c.firstWindow(out))
	close(release)
	old.expectError(wire.KindSuperseded)
	c.send(&wire.Data{Port: out, Offset: 0, Bytes: payload(window+1, 37)})
	c.expectError(wire.KindProtocol)
}

// M1: a node without input checkpoints In 0 (the bound with input is a
// TestCheckpointValidation case).
func TestCheckpointInWithoutInputRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 45))
	checkpointTo(c, 1, 0, 10, `{}`)
	c.ping()
	checkpointTo(c, 2, 1, 20, `{}`)
	c.expectError(wire.KindBadControl)
}

// M1: after a reconnect, input received before it counts as delivered.
func TestCheckpointInAfterReconnect(t *testing.T) {
	e := newTestEnv(t, fedPipeline(stream.ModeCheckpoint))
	feed(e, 1000)
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.grant(600)
	c.waitInput(600)
	c.close()
	e.restart()
	c = dial(t, e.addr)
	c.helloWith(&wire.Hello{Token: token("src", 1), Reconnect: true, InputReceived: 600})
	checkpointTo(c, 1, 600, 0, `{}`)
	c.ping()
	checkpointTo(c, 2, 601, 0, `{}`)
	c.expectError(wire.KindBadControl)
}
