package coord

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// sendBig sends b at offset off on port in frames of at most 64 KiB.
func (c *testClient) sendBig(port uint8, off uint64, b []byte) {
	c.t.Helper()
	for len(b) > 0 {
		n := min(len(b), 64<<10)
		c.send(&wire.Data{Port: port, Offset: off, Bytes: b[:n]})
		off += uint64(n)
		b = b[n:]
	}
}

// produce has a src client write data as one sealed stream.
func produce(c *testClient, data []byte) {
	c.t.Helper()
	c.sendData(out, 0, data)
	c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	c.waitAck(out, uint64(len(data)))
}

// fillWindow has a producer send up to its window, waiting for each ACK,
// until the window stops rising. It returns the bytes sent.
func fillWindow(c *testClient, limit int) uint64 {
	c.t.Helper()
	var sent uint64
	for sent < uint64(limit) {
		w := min(c.windows[out], uint64(limit))
		if w <= sent {
			c.settle() // a raised WINDOW may follow the ACK
			if c.windows[out] <= sent {
				return sent
			}
			continue
		}
		c.sendBig(out, sent, payload(int(w-sent), byte(sent)))
		sent = w
		c.waitAck(out, sent)
	}
	return sent
}

func TestConsumerReceivesReleasedBytes(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(5000, 1)
	src.sendData(out, 0, data)
	src.waitAck(out, 5000)

	sink := dial(t, e.addr)
	ack := sink.hello(token("sink", 1), false)
	require.True(t, ack.HasInput)
	require.Equal(t, uint64(0), ack.InputStart)
	sink.grant(1 << 20)
	sink.waitInput(5000)
	require.Equal(t, data, sink.input)
	sink.expectNoInput()

	src.send(&wire.EOS{Port: out, Bytes: 5000})
	require.Equal(t, uint64(5000), sink.waitInputEOS())
}

func TestConsumerRespectsWindow(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(5000, 2)
	produce(src, data)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.expectNoInput() // no WINDOW yet
	sink.grant(1000)
	sink.waitInput(1000)
	sink.expectNoInput()
	sink.grant(3000)
	sink.waitInput(3000)
	sink.expectNoInput()
	require.Equal(t, data[:3000], sink.input)
}

func TestConsumerNeverSeesUnreleased(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(1000, 3)
	src.sendData(out, 0, data)
	src.waitAck(out, 1000)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.expectNoInput()
	checkpointTo(src, 1, 0, 600, `{}`)
	sink.waitInput(600)
	sink.expectNoInput()
	require.Equal(t, data[:600], sink.input)
}

func TestConsumerReconnectResumes(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(5000, 4)
	produce(src, data)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(2000)
	sink.waitInput(2000)
	sink.close()
	e.eventually(func() bool { return !e.status("sink").Connected }, "disconnected")

	sink = dial(t, e.addr)
	ack := sink.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 2000})
	require.Equal(t, uint64(2000), ack.InputStart)
	require.Equal(t, uint64(2000), e.status("sink").InputPosition)
	sink.grant(1 << 20)
	require.Equal(t, uint64(5000), sink.waitInputEOS())
	require.Equal(t, data[2000:], sink.input)
}

func TestNewConsumerAttemptReplaysFromZero(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 5)
	produce(src, data)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(2000)
	sink.waitInput(2000)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 2000})
	e.eventually(func() bool { return e.status("sink").InputPosition == 2000 }, "position 2000")

	sink2 := dial(t, e.addr)
	ack := sink2.hello(token("sink", 2), false)
	require.Equal(t, uint64(0), ack.InputStart)
	require.Equal(t, uint64(0), e.status("sink").InputPosition)
	sink.expectError(wire.KindSuperseded)
	sink2.grant(1 << 20)
	require.Equal(t, uint64(3000), sink2.waitInputEOS())
	require.Equal(t, data, sink2.input)
}

func TestTwoConsumersOnePort(t *testing.T) {
	nodes := append(pipeline(stream.ModeReplay),
		NodeSpec{ID: "sink2", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}})
	e := newTestEnv(t, nodes)
	a, b := dial(t, e.addr), dial(t, e.addr)
	a.hello(token("sink", 1), false)
	b.hello(token("sink2", 1), false)
	a.grant(1 << 20)
	b.grant(1000)

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(4000, 6)
	produce(src, data)

	require.Equal(t, uint64(4000), a.waitInputEOS())
	require.Equal(t, data, a.input)
	b.waitInput(1000)
	b.expectNoInput()
	b.send(&wire.Ack{Port: wire.InputPort, Durable: 500})
	a.send(&wire.Ack{Port: wire.InputPort, Durable: 4000})
	e.eventually(func() bool {
		return e.status("sink").InputPosition == 4000 && e.status("sink2").InputPosition == 500
	}, "independent positions")
	b.grant(1 << 20)
	require.Equal(t, uint64(4000), b.waitInputEOS())
	require.Equal(t, data, b.input)
}

func TestLagThrottlesProducer(t *testing.T) {
	const lag, window = 4096, 2048
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false) // grants no window

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	sent := fillWindow(src, 1<<20)
	require.Greater(t, sent, uint64(lag), "throttled only beyond the lag limit")
	require.LessOrEqual(t, sent, uint64(lag+2*window), "throttled near the lag limit")
	require.Equal(t, sent, src.windows[out], "window held")

	sink.grant(sent)
	sink.waitInput(sent)
	src.settle() // still held: delivery is not consumption
	require.Equal(t, sent, src.windows[out])
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: sent})
	src.waitWindow(out, sent+window)
	require.Equal(t, sent, e.status("sink").InputPosition)
}

func TestFinishedConsumerLeavesLag(t *testing.T) {
	const lag, window = 1024, 1024
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 0})
	sink.ping()

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	require.Equal(t, uint64(16<<10), fillWindow(src, 16<<10), "never throttled")
}

// Task 8 review: the lag of a stream whose consumers have all finished.
func TestLagAfterAllConsumersFinished(t *testing.T) {
	const lag, window = 1024, 1024
	nodes := append(pipeline(stream.ModeReplay),
		NodeSpec{ID: "sink2", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}})
	e := newTestEnv(t, nodes, func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	held := fillWindow(src, 1<<20)
	require.Less(t, held, uint64(1<<20), "throttled by unfinished consumers")

	a, b := dial(t, e.addr), dial(t, e.addr)
	a.hello(token("sink", 1), false)
	b.hello(token("sink2", 1), false)
	a.send(&wire.EOS{Port: wire.InputPort, Bytes: 0})
	a.ping()
	src.settle()
	require.Equal(t, held, src.windows[out], "one consumer still lags")
	b.send(&wire.EOS{Port: wire.InputPort, Bytes: 0})
	b.ping()
	src.waitWindow(out, held+window)
	src.sendBig(out, held, payload(window, 7))
	src.waitAck(out, held+window)
	src.waitWindow(out, held+2*window)
}

func TestStalledConsumerBoundsMemory(t *testing.T) {
	const lag = 1 << 20
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = 1 << 20
		c.Segment = stream.Options{SegmentBytes: 256 << 10, SegmentAge: 20 * time.Millisecond}
	})
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false) // never grants

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	sent := fillWindow(src, 64<<20)
	runtime.GC()
	runtime.ReadMemStats(&after)
	require.Less(t, sent, uint64(4<<20), "producer blocked near the lag limit")
	require.Greater(t, sent, uint64(lag))
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	require.Less(t, growth, int64(48<<20))
	sink.expectNoInput()
}

func TestUnreadPortHasNoLag(t *testing.T) {
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"output", "unread"}},
		{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
	e := newTestEnv(t, nodes, func(c *Config) {
		c.DefaultLagLimit = 1
		c.ProducerWindow = 1024
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	const unread uint8 = 2
	var sent uint64
	for range 8 {
		src.waitWindow(unread, sent+1024)
		src.sendData(unread, sent, payload(1024, byte(sent)))
		sent += 1024
		src.waitAck(unread, sent)
	}
	src.waitWindow(unread, sent+1024)
}

func TestConsumerAttachesBeforeProducer(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(t, r)
	st := r.stream("src", "output")
	r.mu.Lock()
	opened := st.log
	r.mu.Unlock()
	require.NotNil(t, opened, "the consumer opened the upstream log")

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	r.mu.Lock()
	require.Same(t, opened, st.log, "producer and consumer share one Log")
	r.mu.Unlock()
	data := payload(3000, 8)
	produce(src, data)
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
}

func TestReconnectBeyondReleasedRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(out, 0, payload(1000, 9))
	src.waitAck(out, 1000)

	sink := dial(t, e.addr)
	sink.send(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 1001})
	sink.expectError(wire.KindProtocol)
}

func TestConsumerAckBeyondDeliveredRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(2000, 10))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 1001})
	sink.expectError(wire.KindProtocol)
}

func TestConsumerAckNonMonotonicRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(2000, 11))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 800})
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 500})
	sink.expectError(wire.KindProtocol)
	require.Equal(t, uint64(800), e.status("sink").InputPosition)
}

func TestConsumerEOSBeyondDeliveredRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(2000, 12))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 1001})
	sink.expectError(wire.KindProtocol)
}

func TestDoneRequiresInputEOS(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(5000, 13))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.Equal(t, uint64(5000), sink.waitInputEOS())
	sink.close()
	e.eventually(func() bool { return !e.status("sink").Connected }, "disconnected")
	st := e.status("sink")
	require.Nil(t, st.LastError)
	require.False(t, st.Done, "ended cleanly but sent no input EOS")

	sink = dial(t, e.addr)
	sink.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 5000})
	require.Equal(t, uint64(5000), sink.waitInputEOS())
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 5000})
	sink.ping()
	require.False(t, e.status("sink").Done, "still connected")
	sink.close()
	e.eventually(func() bool { return e.status("sink").Done }, "done")
	require.Equal(t, uint64(5000), e.status("sink").InputPosition)
}

func TestNodeWithoutInputOrOutputsRejected(t *testing.T) {
	nodes := append(pipeline(stream.ModeReplay), NodeSpec{ID: "idle", Mode: stream.ModeReplay})
	e := newTestEnv(t, nodes)
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: token("idle", 1)})
	c.expectError(wire.KindAuth)
}

func TestBadInputEdgeRejected(t *testing.T) {
	for name, edge := range map[string]EdgeRef{
		"unknown node": {Node: "nope", Port: "output"},
		"unknown port": {Node: "src", Port: "nope"},
		"self":         {Node: "sink", Port: "x"},
	} {
		t.Run(name, func(t *testing.T) {
			nodes := pipeline(stream.ModeReplay)
			nodes[1].Outputs = []string{"x"}
			nodes[1].Input = &edge
			e := newTestEnv(t, nodes)
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: token("sink", 1)})
			c.expectError(wire.KindAuth)
		})
	}
}

// flakyGets fails the next fails Gets of segment objects.
type flakyGets struct {
	objstore.Store
	fails atomic.Int32
}

func (f *flakyGets) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, ".seg") && f.fails.Add(-1) >= 0 {
		return nil, 0, errors.New("transient store failure")
	}
	return f.Store.Get(ctx, key)
}

func TestColdReadErrorRetried(t *testing.T) {
	flaky := &flakyGets{}
	var (
		mu     sync.Mutex
		sleeps []time.Duration
	)
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		flaky.Store = c.Store
		c.Store = flaky
		c.Sleep = func(d time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			sleeps = append(sleeps, d)
		}
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 14)
	produce(src, data)
	src.close()
	e.restart() // a fresh Log has no cached segments: reads go to the store

	flaky.fails.Store(3)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}, sleeps)
}

func TestUpstreamFenceReachesConsumer(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) { c.Segment = slowSegments })
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	key := stream.SegmentKey(e.cfg.Prefix, e.key("src", "output"), 1, 0)
	other := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(context.Background(), key, other, wire.CRC32C(other)))
	src.sendData(out, 0, payload(1024, 15))
	sink.expectError(wire.KindNotOwner)
	require.Empty(t, sink.input)
	require.Nil(t, e.srv.lookupRun(testNS, testRun))
}

func TestChunksAtMost256KiB(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1 << 20, SegmentAge: 20 * time.Millisecond}
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(1<<20+1000, 16)
	src.sendBig(out, 0, data)
	src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	src.waitAck(out, uint64(len(data)))

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(4 << 20)
	require.Equal(t, uint64(len(data)), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
	require.Equal(t, deliveryChunk, sink.maxChunk)
	require.Equal(t, 256<<10, deliveryChunk)
}

// Task 8 review: a newer producer attempt discards the older attempt's
// checkpoint that was still waiting for its output to become durable.
func TestNewAttemptDiscardsWaitingCheckpoint(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint), func(c *Config) { c.Segment = slowSegments })
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	c.sendData(out, 0, payload(100, 17)) // buffered: never durable in this attempt
	checkpointTo(c, 1, 0, 100, `{"old":1}`)
	c.ping()

	c2 := dial(t, e.addr)
	ack := c2.hello(token("src", 2), false)
	c.expectError(wire.KindSuperseded)
	require.Nil(t, ack.State)
	require.Equal(t, uint64(0), ack.Outputs[0].Durable)
	// Attempt 2 makes more than 100 bytes durable: the old checkpoint's Out
	// would now be satisfied if it were still held.
	c2.sendData(out, 0, payload(2048, 18))
	c2.waitAck(out, 2048)
	c2.settle()
	require.Equal(t, 0, e.storedCheckpoints("src"))
	require.Equal(t, uint64(0), e.status("src").Ports[0].Released)
}

// Fix round 1, item 1: a repeated first HELLO of an attempt that finished
// its input leaves the node finished; since F1 it is answered complete.
func TestRepeatedFirstHelloAfterInputEOSComplete(t *testing.T) {
	const lag, window = 1024, 1024
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	held := fillWindow(src, 1<<20)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(held)
	sink.waitInput(held)
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: held})
	sink.ping()
	sink.close()
	e.eventually(func() bool { return e.status("sink").Done }, "done")

	again := dial(t, e.addr)
	again.expectComplete(&wire.Hello{Token: token("sink", 1)})
	st := e.status("sink")
	require.True(t, st.Done, "still done")
	require.Equal(t, held, st.InputPosition)
	require.Greater(t, fillWindow(src, int(held)+8*window), held+4*window, "producer not throttled")
}

// Fix round 1, item 1: a repeated first HELLO of an attempt that has
// consumed input is rejected without disturbing the live session.
func TestRepeatedFirstHelloAfterConsumptionRejected(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 19)
	produce(src, data)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)
	sink.send(&wire.Ack{Port: wire.InputPort, Durable: 500})
	sink.ping()

	again := dial(t, e.addr)
	again.send(&wire.Hello{Token: token("sink", 1)})
	again.expectError(wire.KindProtocol)
	require.Equal(t, uint64(500), e.status("sink").InputPosition)
	sink.grant(1 << 20)
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
}

// Fix round 1, item 2: a reconnect with a bad InputReceived is rejected
// before the live session is disturbed.
func TestBadReconnectLeavesLiveSession(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 20)
	produce(src, data)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1000)
	sink.waitInput(1000)

	bad := dial(t, e.addr)
	bad.send(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 3001})
	bad.expectError(wire.KindProtocol)
	sink.grant(1 << 20)
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
	require.True(t, e.status("sink").Connected)
}

// Fix round 1, item 3: read errors are visible in NodeStatus, the retry
// wait ends with the session, and delivery resumes once the store recovers.
func TestReadErrorVisibleAndRetryInterruptible(t *testing.T) {
	flaky := &flakyGets{}
	gate := make(chan struct{})
	var gateOnce sync.Once
	openGate := func() { gateOnce.Do(func() { close(gate) }) }
	t.Cleanup(openGate)
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		flaky.Store = c.Store
		c.Store = flaky
		c.Sleep = func(time.Duration) { <-gate } // a backoff that lasts until the gate opens
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 21)
	produce(src, data)
	src.close()
	e.restart()

	flaky.fails.Store(1 << 30)
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	e.eventually(func() bool { return e.status("sink").InputError != "" }, "read error visible")
	require.Contains(t, e.status("sink").InputError, "transient store failure")

	start := time.Now()
	sink.close()
	e.eventually(func() bool { return !e.status("sink").Connected }, "session ended")
	require.Less(t, time.Since(start), time.Second, "session teardown waited out the backoff")

	sink = dial(t, e.addr)
	sink.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true})
	sink.grant(1 << 20)
	e.eventually(func() bool { return e.status("sink").InputError != "" }, "read error visible again")
	flaky.fails.Store(0)
	openGate()
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
	require.Empty(t, e.status("sink").InputError)
}

// Fix round 1, item 4a: a consumer of a checkpoint-mode upstream reconnects
// to a fresh server before the producer does.
func TestConsumerReconnectsToFreshServerBeforeCheckpointProducer(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeCheckpoint))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(1500, 22)
	src.sendData(out, 0, data[:1000])
	checkpointTo(src, 1, 0, 600, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == 600 }, "released 600")
	src.waitAck(out, 1000)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(600)
	e.restart()

	sink = dial(t, e.addr)
	ack := sink.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 600})
	require.Equal(t, uint64(600), ack.InputStart)
	sink.grant(1 << 20)
	sink.expectNoInput()

	src = dial(t, e.addr)
	pack := src.hello(token("src", 1), true)
	require.Equal(t, uint64(1000), pack.Outputs[0].Durable)
	src.sendData(out, 1000, data[1000:])
	src.send(&wire.EOS{Port: out, Bytes: 1500})
	require.Equal(t, uint64(1500), sink.waitInputEOS())
	require.Equal(t, data[600:], sink.input)
}

// Fix round 1, item 4b: a reconnect of an attempt that already finished
// gets no input and stays out of the lag calculation.
func TestReconnectOfFinishedConsumer(t *testing.T) {
	const lag, window = 1024, 1024
	e := newTestEnv(t, pipeline(stream.ModeReplay), func(c *Config) {
		c.DefaultLagLimit = lag
		c.ProducerWindow = window
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	held := fillWindow(src, 1<<20)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(held)
	sink.waitInput(held)
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: held})
	sink.ping()
	sink.close()
	e.eventually(func() bool { return !e.status("sink").Connected }, "disconnected")

	sink = dial(t, e.addr)
	sink.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: 0})
	sink.grant(1 << 20)
	require.Greater(t, fillWindow(src, int(held)+8*window), held+4*window, "producer not throttled")
	sink.expectNoInput()
	require.Equal(t, held, e.status("sink").InputPosition)
	sink.close()
	e.eventually(func() bool { return e.status("sink").Done }, "still done")
}

// Fix round 1, item 4c: an atomic-mode upstream releases nothing before its
// EOS seals the stream.
func TestAtomicUpstreamReleasedOnlyAtSeal(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeAtomic))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(3000, 23)
	src.sendData(out, 0, data)
	src.waitAck(out, 3000)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.expectNoInput()
	src.send(&wire.EOS{Port: out, Bytes: 3000})
	require.Equal(t, uint64(3000), sink.waitInputEOS())
	require.Equal(t, data, sink.input)
}
