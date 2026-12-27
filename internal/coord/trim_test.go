package coord

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// trimConsumed has the test run's pipeline set retention.trimConsumed with
// nodes.
func trimConsumed(nodes []NodeSpec) func(*Config) {
	return func(c *Config) {
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes, TrimConsumed: true}}
		c.Segment = slowSegments
	}
}

// trimPass runs one timed trim pass of the run's janitor and waits for the
// deleter.
func (e *testEnv) trimPass() {
	e.t.Helper()
	r := e.srv.lookupRun(testNS, testRun)
	require.NotNil(e.t, r, "run not held")
	r.janitor.trimPass()
	require.NoError(e.t, e.srv.deleter.flush(context.Background()))
}

// view is node's port as the store holds it.
func (e *testEnv) view(node, port string) stream.Index {
	e.t.Helper()
	objs, err := e.mem.List(context.Background(), stream.PortPrefix(e.cfg.Prefix, e.key(node, port)))
	require.NoError(e.t, err)
	ix, err := stream.BuildIndex(objs)
	require.NoError(e.t, err)
	return ix
}

// segmentsBelow lists the segment objects of node's port that start below
// off.
func (e *testEnv) segmentsBelow(node, port string, off uint64) []string {
	var out []string
	for _, k := range e.mem.Keys(stream.PortPrefix(e.cfg.Prefix, e.key(node, port))) {
		if _, at, ok := stream.ParseSegmentKey(k); ok && at < off {
			out = append(out, k)
		}
	}
	return out
}

// consumerHello has a consumer attempt say HELLO as a shim of this
// version and grants it all its input.
func consumerHello(t *testing.T, e *testEnv, node string, attempt int) *testClient {
	t.Helper()
	c := dial(t, e.addr)
	c.helloWith(&wire.Hello{Token: token(node, attempt), Features: []string{names.FeatureLost}})
	c.grant(1 << 30)
	return c
}

// consumeTo has consumer client c of node receive its input up to in,
// confirm it and checkpoint it under seq, waiting until it is stored.
func consumeTo(e *testEnv, c *testClient, node string, seq, in uint64) {
	e.t.Helper()
	for c.inputEnd() < in {
		if m, ok := c.recv().(*wire.ErrorMsg); ok {
			e.t.Fatalf("waiting for input %d: %+v", in, m)
		}
	}
	c.send(&wire.Ack{Port: wire.InputPort, Durable: in})
	c.send(&wire.Checkpoint{Seq: seq, In: in, Out: map[string]uint64{}})
	e.eventually(func() bool { return slices.Contains(e.checkpointSeqs(node), seq) }, "consumer checkpoint stored")
}

// produceTo has src's client write up to n bytes (from off) of data and
// checkpoint out at n under seq, waiting until it is released.
func produceTo(e *testEnv, c *testClient, data []byte, off, n, seq uint64) {
	e.t.Helper()
	c.sendData(out, off, data[off:n])
	c.waitAck(out, n)
	checkpointTo(c, seq, 0, n, `{}`)
	e.eventually(func() bool { return e.status("src").Ports[0].Released == n }, "producer checkpoint released")
}

// TestTrimHoldsToCheckpoints (design B3, "Cost of the rule"): a checkpoint
// source and a checkpoint sink with trimConsumed. After each janitor pass
// the trim point is the greatest segment start at or below the sink's last
// checkpointed in, the segments below it are gone, and the stream's stored
// bytes stay under lag limit + one checkpoint interval + one segment while
// 50 times that much flows (the sink is slower: the lag limit holds the
// source back).
func TestTrimHoldsToCheckpoints(t *testing.T) {
	const (
		lag      = 4096
		interval = 2048
		segment  = 1024
		bound    = lag + interval + segment
	)
	limit := uint64(lag)
	nodes := checkpointPipeline()
	nodes[1].Input.LagLimit = &limit
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) { c.ProducerWindow = segment })
	data := payload(60*bound, 3)
	prefix := stream.PortPrefix(e.cfg.Prefix, e.key("src", "output"))

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	sink := consumerHello(t, e, "sink", 1)
	var written, sinkIn, srcSeq, sinkSeq uint64
	for i := 0; written < 50*bound; i++ {
		src.ping() // the windows granted so far
		wrote := false
		if src.windows[out] >= written+segment {
			srcSeq++
			produceTo(e, src, data, written, written+segment, srcSeq)
			written += segment
			wrote = true
		}
		// The sink takes interval bytes every third round, or whenever the
		// source is held back.
		if (i%3 == 0 || !wrote) && written >= sinkIn+interval {
			sinkSeq++
			sinkIn += interval
			consumeTo(e, sink, "sink", sinkSeq, sinkIn)
		}
		before := e.view("src", "output")
		want := before.Start
		for _, s := range before.Segments {
			if s.Start <= sinkIn {
				want = s.Start
			}
		}
		e.trimPass()
		require.Equal(t, want, e.view("src", "output").Start, "round %d: sink at %d", i, sinkIn)
		require.Empty(t, e.segmentsBelow("src", "output", want), "round %d", i)
		require.Less(t, e.mem.Bytes(prefix), int64(bound), "round %d: written %d, sink at %d", i, written, sinkIn)
	}
	require.Greater(t, e.status("src").Ports[0].Trimmed, uint64(40*bound))
	// What remains is the stream's tail, intact.
	ix := e.view("src", "output")
	require.Equal(t, data[ix.Start:written], e.content("src", "output"))
}

// trimScenario has src write and checkpoint n bytes and sink consume and
// checkpoint in of them; it returns both clients, connected.
func trimScenario(t *testing.T, e *testEnv, n, in uint64) (src, sink *testClient) {
	t.Helper()
	src = dial(t, e.addr)
	src.hello(token("src", 1), false)
	produceTo(e, src, payload(int(n), 51), 0, n, 1)
	sink = consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, in)
	return src, sink
}

// TestTrimOffByDefault: without trimConsumed nothing is trimmed.
func TestTrimOffByDefault(t *testing.T) {
	e := newTestEnv(t, checkpointPipeline(), func(c *Config) { c.Segment = slowSegments })
	trimScenario(t, e, 6*1024, 4*1024)
	e.trimPass()
	require.Zero(t, e.view("src", "output").Start)
	require.Len(t, e.segmentsBelow("src", "output", 1<<20), 6)
}

// TestTrimNeedsEveryMember: while a member of the membership does not
// announce the capability trim, nothing is trimmed; once every one does
// (here with no settle period), trimming starts.
func TestTrimNeedsEveryMember(t *testing.T) {
	var all atomic.Bool
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) {
		c.CanTrim = all.Load
		c.TrimSettle = -1
	})
	trimScenario(t, e, 6*1024, 4*1024)
	e.trimPass()
	require.Zero(t, e.view("src", "output").Start, "a member without the capability")
	all.Store(true)
	e.trimPass()
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start)
	require.Empty(t, e.segmentsBelow("src", "output", 4*1024))
}

// TestTrimWithReplayConsumer (design done criterion 6): an edge with one
// replay consumer is not trimmed; another port of the same producer, read
// only by a checkpoint consumer, is.
func TestTrimWithReplayConsumer(t *testing.T) {
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output", "side"}},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
		{ID: "rsink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}},
		{ID: "bsink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "side"}},
	}
	e := newTestEnv(t, nodes, trimConsumed(nodes))
	const n = 6 * 1024
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(1, 0, payload(n, 1))
	src.sendData(2, 0, payload(n, 2))
	src.waitAck(1, n)
	src.waitAck(2, n)
	src.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{"output": n, "side": n}, State: []byte(`{}`)})
	e.eventually(func() bool { return e.status("src").Ports[1].Released == n }, "released")
	consumeTo(e, consumerHello(t, e, "sink", 1), "sink", 1, 4*1024)
	consumeTo(e, consumerHello(t, e, "bsink", 1), "bsink", 1, 4*1024)
	rs := dial(t, e.addr)
	rs.hello(token("rsink", 1), false)

	e.trimPass()
	require.Zero(t, e.view("src", "output").Start, "an edge with a replay consumer")
	require.Len(t, e.segmentsBelow("src", "output", n), 6)
	require.Equal(t, uint64(4*1024), e.view("src", "side").Start)
}

// TestTrimTwoConsumers: the trim point follows the slower consumer.
func TestTrimTwoConsumers(t *testing.T) {
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output"}},
		{ID: "a", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
		{ID: "b", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
	e := newTestEnv(t, nodes, trimConsumed(nodes))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produceTo(e, src, payload(8*1024, 5), 0, 8*1024, 1)
	a, b := consumerHello(t, e, "a", 1), consumerHello(t, e, "b", 1)
	consumeTo(e, a, "a", 1, 6*1024)
	e.trimPass()
	require.Zero(t, e.view("src", "output").Start, "b has no safe offset yet")
	consumeTo(e, b, "b", 1, 2*1024)
	e.trimPass()
	require.Equal(t, uint64(2*1024), e.view("src", "output").Start)
	consumeTo(e, b, "b", 2, 7*1024)
	e.trimPass()
	require.Equal(t, uint64(6*1024), e.view("src", "output").Start, "now a is the slower one")
}

// TestTrimDecidesFromTheStore (Review Focus 2): the consumer moved to a
// second coordinator, where it checkpointed further; the first still holds
// its old position in memory. Both compute the same trim point from the
// store, and both trimming at once is harmless: one marker, the segments
// below it gone, the stream intact.
func TestTrimDecidesFromTheStore(t *testing.T) {
	nodes := checkpointPipeline()
	a := newTestEnv(t, nodes, trimConsumed(nodes))
	const n = 4 * 1024
	data := payload(n, 51)
	src, sink := trimScenario(t, a, n, 1024)
	_ = src
	sink.close()

	b := &testEnv{t: t, mem: a.mem, cfg: a.cfg}
	b.start()
	moved := dial(t, b.addr)
	moved.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: n, Features: []string{names.FeatureLost}})
	moved.send(&wire.Checkpoint{Seq: 2, In: 3 * 1024, Out: map[string]uint64{}})
	b.eventually(func() bool { return slices.Contains(b.checkpointSeqs("sink"), 2) }, "checkpoint stored at b")
	require.Equal(t, uint64(1024), a.status("sink").InputPosition, "a's memory is stale")

	upTo := func(e *testEnv) uint64 {
		t.Helper()
		r := e.srv.lookupRun(testNS, testRun)
		up, ok, err := trimUpTo(context.Background(), e.mem, e.cfg.Prefix, r.topo, nodes[0], "output", r.janitor.memo, false)
		require.NoError(t, err)
		require.True(t, ok)
		return up
	}
	require.Equal(t, uint64(3*1024), upTo(a))
	require.Equal(t, upTo(a), upTo(b))

	var wg sync.WaitGroup
	for _, e := range []*testEnv{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.srv.lookupRun(testNS, testRun).janitor.trimPass()
		}()
	}
	wg.Wait()
	// The owner whose pass met the other's marker write decides nothing
	// in that pass: its next pass takes the point.
	for _, e := range []*testEnv{a, b} {
		r := e.srv.lookupRun(testNS, testRun)
		e.eventually(func() bool {
			r.janitor.trimPass()
			return r.stream("src", "output").log.TrimPoint() == 3*1024
		}, "the trim point reached both owners")
	}
	require.NoError(t, a.srv.deleter.flush(context.Background()))
	require.NoError(t, b.srv.deleter.flush(context.Background()))
	require.Equal(t, uint64(3*1024), a.view("src", "output").Start)
	require.Empty(t, a.segmentsBelow("src", "output", 3*1024))
	require.Equal(t, data[3*1024:], a.content("src", "output"))
	var markers int
	for _, k := range a.mem.Keys(stream.PortPrefix(a.cfg.Prefix, a.key("src", "output"))) {
		if _, ok := stream.ParseTrimKey(k); ok {
			markers++
		}
	}
	require.Equal(t, 1, markers)
	for _, e := range []*testEnv{a, b} {
		r := e.srv.lookupRun(testNS, testRun)
		require.NotNil(t, r, "neither owner was fenced")
		require.Equal(t, uint64(3*1024), r.stream("src", "output").log.TrimPoint())
	}
}

// TestTrimCrash (Review Focus 1): the coordinator dies after the marker,
// after one delete, or after all of them; every restart opens a consistent
// stream, and the next pass finishes what is left.
func TestTrimCrash(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deleted int // objects the deletion gets through; -1: all
	}{{"after the marker", 0}, {"after one delete", 1}, {"after all", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			nodes := checkpointPipeline()
			e := newTestEnv(t, nodes, trimConsumed(nodes))
			const n = 6 * 1024
			data := payload(n, 51)
			src, sink := trimScenario(t, e, n, 4*1024)
			if tc.deleted >= 0 {
				e.mem.FailDeleteManyAfter(tc.deleted, errors.New("the coordinator died"))
			}
			e.trimPass()
			left := 0
			if tc.deleted >= 0 {
				left = 4 - tc.deleted
			}
			require.Len(t, e.segmentsBelow("src", "output", 4*1024), left)
			src.close()
			sink.close()
			e.restart()

			// The stream opens at its marker, its tail intact.
			l, err := stream.Open(context.Background(), e.mem, e.cfg.Prefix, e.key("src", "output"), stream.ModeCheckpoint, slowSegments)
			require.NoError(t, err)
			require.Equal(t, uint64(4*1024), l.TrimPoint())
			require.NoError(t, l.Close())
			require.Equal(t, data[4*1024:], e.content("src", "output"))

			// The consumer comes back to the new coordinator; the next pass
			// deletes what the crash left.
			back := dial(t, e.addr)
			back.helloWith(&wire.Hello{Token: token("sink", 1), Reconnect: true, InputReceived: n, Features: []string{names.FeatureLost}})
			e.trimPass()
			require.Empty(t, e.segmentsBelow("src", "output", 4*1024))
			require.Equal(t, uint64(4*1024), e.view("src", "output").Start)
			require.Equal(t, data[4*1024:], e.content("src", "output"))
		})
	}
}

// TestResumeBelowTrimPoint (design B3, "Reads below the trim point"):
// objects changed by hand so that a checkpoint lies below the trim point.
// The consumer's next attempt, which would resume its input there, and the
// producer's, which would start its epoch there, each fail for good
// (lost; protocol to an older shim) with both offsets first in the
// message; neither is served a gap or retried for ever.
func TestResumeBelowTrimPoint(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features []string
		kind     string
	}{
		{"a shim of this version", []string{names.FeatureLost}, wire.KindLost},
		{"an older shim", nil, wire.KindProtocol},
	} {
		t.Run("consumer/"+tc.name, func(t *testing.T) {
			e := newTestEnv(t, checkpointPipeline(), func(c *Config) { c.Segment = slowSegments })
			src, sink := trimScenario(t, e, 4*1024, 1024)
			src.close()
			sink.close()
			e.trimOutside(3*1024, 4*1024)
			e.restart()
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: token("sink", 2), Features: tc.features})
			m := c.expectError(tc.kind)
			require.Contains(t, m.Message, "input start 1024")
			require.Contains(t, m.Message, "trim point 3072")
			require.Empty(t, c.input)
		})
		t.Run("producer/"+tc.name, func(t *testing.T) {
			e := newTestEnv(t, checkpointPipeline(), func(c *Config) { c.Segment = slowSegments })
			src := dial(t, e.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, payload(4*1024, 51))
			src.waitAck(out, 4*1024)
			checkpointTo(src, 1, 0, 1024, `{}`)
			e.eventually(func() bool { return e.status("src").Ports[0].Released == 1024 }, "released")
			src.close()
			e.trimOutside(3*1024, 4*1024)
			e.restart()
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: token("src", 2), Features: tc.features})
			m := c.expectError(tc.kind)
			require.Regexp(t, `^epoch 2 start 1024 below trim point 3072`, m.Message)
		})
	}
}

// TestLateCheckpointDoesNotTrim (Review Focus 3): while the consumer's
// attempt 2 has stored no checkpoint, the trim point does not move,
// whatever attempt 1's late write says; once attempt 2 checkpoints, it
// does.
func TestLateCheckpointDoesNotTrim(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes))
	src, sink := trimScenario(t, e, 6*1024, 1024)
	_ = src
	e.trimPass()
	require.Equal(t, uint64(1024), e.view("src", "output").Start)
	sink.close()

	two := consumerHello(t, e, "sink", 2)
	e.lateCheckpoint("sink", stream.Checkpoint{Seq: 7, Epoch: 1, In: 5 * 1024, Out: map[string]uint64{}})
	e.trimPass()
	require.Equal(t, uint64(1024), e.view("src", "output").Start, "attempt 1's late checkpoint is not used")

	consumeTo(e, two, "sink", 8, 3*1024)
	e.trimPass()
	require.Equal(t, uint64(3*1024), e.view("src", "output").Start)
}

// TestProducerBoundPreventsContradiction (rulings P15 and P17): attempt 1
// of the producer, live here, checkpointed 1024 and then 4096, released,
// and the consumer consumed it all; then a second owner's attempt 2
// recorded itself and its epoch landed at 1024, below what was released.
// (Attempt 2 recorded before attempt 1's checkpoint at 4096 was stored no
// longer gets it released: saveCheckpoints lists the attempt records
// first. An epoch at 1024 after it stands for a defect, objects changed
// by hand, or a hazard not yet closed, which the bound and detection still
// answer.) With the
// producer's bound nothing is trimmed (attempt 2 has stored nothing). With
// the bound switched off (a test hook), the stream is trimmed above 1024,
// attempt 2's epoch contradicts the marker, and detection fails both nodes
// for good.
func TestProducerBoundPreventsContradiction(t *testing.T) {
	for _, prevent := range []bool{true, false} {
		name := "prevented"
		if !prevent {
			name = "detected"
		}
		t.Run(name, func(t *testing.T) {
			nodes := checkpointPipeline()
			e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) { c.trimNoProducerBound = !prevent })
			const n = 4 * 1024
			src := dial(t, e.addr)
			src.hello(token("src", 1), false)
			src.sendData(out, 0, payload(n, 51))
			src.waitAck(out, n)
			checkpointTo(src, 1, 0, 1024, `{}`)
			e.eventually(func() bool { return slices.Contains(e.checkpointSeqs("src"), 1) }, "stored")
			checkpointTo(src, 2, 0, n, `{}`)
			e.eventually(func() bool { return e.status("src").Ports[0].Released == n }, "released")
			sink := consumerHello(t, e, "sink", 1)
			consumeTo(e, sink, "sink", 1, n)
			// The second owner's HELLO of attempt 2: recorded.
			require.NoError(t, stream.RecordAttempt(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src", 2))

			e.trimPass()
			// The second owner's epoch 2 lands at 1024.
			k := e.key("src", "output")
			require.NoError(t, e.mem.PutIfAbsent(context.Background(), stream.EpochKey(e.cfg.Prefix, k, 2, 1024), nil, wire.CRC32C(nil)))
			src.close()
			sink.close()
			e.restart()
			if prevent {
				require.Zero(t, e.view("src", "output").Start, "no trim while the producer's newest attempt has stored nothing")
				_, err := stream.Open(context.Background(), e.mem, e.cfg.Prefix, k, stream.ModeCheckpoint, slowSegments)
				require.NoError(t, err)
				return
			}
			objs, err := e.mem.List(context.Background(), stream.PortPrefix(e.cfg.Prefix, k))
			require.NoError(t, err)
			start, ok := uint64(0), false
			for _, o := range objs {
				if at, isTrim := stream.ParseTrimKey(o.Key); isTrim {
					start, ok = at, true
				}
			}
			require.True(t, ok, "trimmed without the bound")
			require.Greater(t, start, uint64(1024))
			for _, node := range []string{"sink", "src"} {
				c := dial(t, e.addr)
				c.send(&wire.Hello{Token: token(node, 3), Features: []string{names.FeatureLost}})
				m := c.expectError(wire.KindLost)
				require.Contains(t, m.Message, "epoch 2 starts at 1024, below the trim marker")
			}
		})
	}
}

// TestTrimmedFiniteRunSeals (design done criterion 6): a finite run with
// trimming seals its stream with the checksum of the whole stream, the
// bytes trimmed included, and the stored view (what the read API lists)
// reports the full length and the trim offset.
func TestTrimmedFiniteRunSeals(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes))
	const n = 6 * 1024
	data := payload(n, 51)
	src, sink := trimScenario(t, e, n, 4*1024)
	e.trimPass()
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start)
	src.send(&wire.EOS{Port: out, Bytes: n})
	e.eventually(func() bool { return e.status("src").Ports[0].Sealed }, "sealed")
	require.Equal(t, uint64(n), sink.waitInputEOS())

	k := e.key("src", "output")
	body, _, err := e.mem.Get(context.Background(), stream.SealedKey(e.cfg.Prefix, k))
	require.NoError(t, err)
	length, crc, err := stream.ParseSealedMarker(body)
	require.NoError(t, err)
	require.Equal(t, uint64(n), length)
	require.Equal(t, wire.CRC32C(data), crc, "the checksum of the whole stream")

	ports, err := stream.StoredNode(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, "src", []string{"output"}, stream.ModeCheckpoint)
	require.NoError(t, err)
	p := ports["output"]
	require.True(t, p.Sealed)
	require.Equal(t, uint64(n), p.Index.End)
	require.Equal(t, uint64(4*1024), p.Index.Start)
	require.Equal(t, uint64(4*1024), e.status("src").Ports[0].Trimmed)
}

// TestTrimMetrics: the stream's trim point is its trimmed-bytes gauge, and
// the segments a trim deletes are counted under the reason trim.
func TestTrimMetrics(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, withMetrics(m), func(c *Config) {
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Run: "run-1", Pipeline: testPipeline,
			Nodes: nodes, TrimConsumed: true}}
		c.Segment = slowSegments
	})
	trimScenario(t, e, 6*1024, 4*1024)
	got, ok := value(collect(), metricStreamTrimmed, portLabels("src", "output")...)
	require.True(t, ok)
	require.Zero(t, got)
	e.trimPass()
	rm := collect()
	got, _ = value(rm, metricStreamTrimmed, portLabels("src", "output")...)
	require.Equal(t, int64(4*1024), got)
	deleted, _ := value(rm, metricDeletedObjects, attrReason, reasonTrim)
	require.Equal(t, int64(4), deleted)
}

// gateClosingStore closes the trim gate (close) at the first listing of
// port after it is armed: the listing Log.Trim makes before its marker.
type gateClosingStore struct {
	objstore.Store
	port  string
	armed atomic.Bool
	close func()
}

func (s *gateClosingStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if prefix == s.port && s.armed.CompareAndSwap(true, false) {
		s.close()
	}
	return s.Store.List(ctx, prefix)
}

// TestTrimGateClosesDuringTheListing (fix round 1): the gate is open when
// the trim is decided and closes while Log.Trim lists the port: Trim's
// guard, asked immediately before the marker write, finds it closed, so no
// marker is written and nothing is deleted. Once it reopens, the next pass
// trims.
func TestTrimGateClosesDuringTheListing(t *testing.T) {
	var open atomic.Bool
	open.Store(true)
	gs := &gateClosingStore{close: func() { open.Store(false) }}
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) {
		gs.Store = c.Store
		gs.port = stream.PortPrefix(c.Prefix, stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"})
		c.Store = gs
		c.CanTrim = open.Load
		c.TrimSettle = -1
	})
	trimScenario(t, e, 6*1024, 4*1024)
	gs.armed.Store(true)
	e.trimPass()
	require.False(t, gs.armed.Load(), "Trim listed the port")
	require.Zero(t, e.view("src", "output").Start, "no marker")
	require.Empty(t, e.mem.Keys(stream.PortPrefix(e.cfg.Prefix, e.key("src", "output"))+"trim/"))
	require.Len(t, e.segmentsBelow("src", "output", 1<<20), 6, "nothing deleted")
	open.Store(true)
	e.trimPass()
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start)
}

// TestTrimRetryInProcess (carry-in 9, in one process; from the review):
// the deletes fail; the next pass of the same janitor, without a restart,
// finishes them.
func TestTrimRetryInProcess(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes))
	trimScenario(t, e, 6*1024, 4*1024)
	e.mem.FailDeleteManyAfter(0, errors.New("store down"))
	e.trimPass()
	require.Len(t, e.segmentsBelow("src", "output", 4*1024), 4)
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start)
	e.trimPass()
	require.Empty(t, e.segmentsBelow("src", "output", 4*1024))
}

// TestTrimDroppedByGuard (carry-in 9, from the review): the gate is open
// for the decision and the marker, and closed when the delete job runs,
// which its guard drops; once the gate reopens the next pass finishes.
func TestTrimDroppedByGuard(t *testing.T) {
	nodes := checkpointPipeline()
	var (
		reopened atomic.Bool
		mem      *objstore.Mem
	)
	marker := stream.TrimKey("p", stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"}, 4*1024)
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) {
		mem = c.Store.(*objstore.Mem)
		c.TrimSettle = -1
		c.CanTrim = func() bool {
			if reopened.Load() {
				return true
			}
			_, _, err := mem.Head(context.Background(), marker)
			return errors.Is(err, objstore.ErrNotFound) // closes once the marker is written
		}
	})
	require.Equal(t, "p", e.cfg.Prefix)
	trimScenario(t, e, 6*1024, 4*1024)
	e.trimPass()
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start, "marker written")
	require.Len(t, e.segmentsBelow("src", "output", 4*1024), 4, "job dropped by its guard")
	reopened.Store(true)
	e.trimPass()
	require.Empty(t, e.segmentsBelow("src", "output", 4*1024))
}

// TestTrimOnTheTimer: the janitor's timer trims by itself (no pass called
// by the test), at Config.TrimInterval.
func TestTrimOnTheTimer(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) { c.TrimInterval = 10 * time.Millisecond })
	trimScenario(t, e, 6*1024, 4*1024)
	e.eventually(func() bool {
		return e.view("src", "output").Start == 4*1024 && len(e.segmentsBelow("src", "output", 4*1024)) == 0
	}, "trimmed by the timer")
}

// TestTrimWithParallelConsumer: a stream with a parallel consumer is
// trimmed by the timer (Task 10 gives a parallel consumer a safe offset:
// one byte before its first unreleased batch) as is a sibling port read
// only by a checkpoint consumer; while the parallel consumer has released
// nothing, its stream is not trimmed.
func TestTrimWithParallelConsumer(t *testing.T) {
	par := kindNode("par", "parallel", &EdgeRef{Node: "src", Port: "output"}, "output")
	par.Parallel.BatchBytes = 1024
	nodes := []NodeSpec{
		{ID: "src", Mode: stream.ModeCheckpoint, Outputs: []string{"output", "side"}},
		{ID: "sink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "output"}},
		par,
		{ID: "bsink", Mode: stream.ModeCheckpoint, Input: &EdgeRef{Node: "src", Port: "side"}},
	}
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) {
		c.TrimInterval = 10 * time.Millisecond
		c.Sleep = func(time.Duration) { time.Sleep(time.Millisecond) }
		c.BatchAge = time.Hour
	})
	require.True(t, trimmable(RunTopology{Nodes: nodes}, "src", "output"), "trimmable by the design's rule")
	const n = 6 * 1024
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.sendData(1, 0, payload(n, 1))
	src.sendData(2, 0, payload(n, 2))
	src.waitAck(1, n)
	src.waitAck(2, n)
	src.send(&wire.Checkpoint{Seq: 1, Out: map[string]uint64{"output": n, "side": n}, State: []byte(`{}`)})
	e.eventually(func() bool { return e.status("src").Ports[1].Released == n }, "released")
	consumeTo(e, consumerHello(t, e, "sink", 1), "sink", 1, 4*1024)
	consumeTo(e, consumerHello(t, e, "bsink", 1), "bsink", 1, 4*1024)
	e.eventually(func() bool { return e.view("src", "side").Start == 4*1024 }, "the sibling port is trimmed by the timer")
	r := e.srv.lookupRun(testNS, testRun)
	r.janitor.trimPass() // and once more for certain
	require.Zero(t, e.view("src", "output").Start, "the parallel consumer has released nothing")

	rep := dialReplicaOf(t, e, "par", 0, 1)
	for range 4 {
		rep.run(rep.take())
	}
	e.eventually(func() bool { return e.view("src", "output").Start == 3*1024 }, "trimmed to the segment start at or below 4095")
	// The deleter works behind the marker.
	e.eventually(func() bool { return len(e.segmentsBelow("src", "output", n)) == 3 }, "the segments below the marker deleted")
}

// staleView models the coordinator command's CanTrim with --kube
// (trimAllowed over kube.LeaseMembers): every member announces the
// capability, and the view is fresh while its last successful list is less
// than leaseDuration old by clock.
type staleView struct {
	clock    *fakeClock
	duration time.Duration
	mu       sync.Mutex
	listed   time.Time
}

func (v *staleView) list() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.listed = v.clock.Now()
}

func (v *staleView) canTrim() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.clock.Now().Sub(v.listed) < v.duration
}

// TestTrimGateStaleView (final review B, Minor 1): a membership view whose
// last successful list is a Lease duration old closes the gate at once;
// a fresh view reopens it only after a whole settle period.
func TestTrimGateStaleView(t *testing.T) {
	const settle, lease = time.Minute, 15 * time.Second
	clock := newFakeClock()
	v := &staleView{clock: clock, duration: lease}
	v.list()
	g := newTrimGate(v.canTrim, nil, settle, clock.Now)
	defer g.close()
	clock.Advance(settle)
	v.list() // the API server answers the renewals
	require.True(t, g.open())
	clock.Advance(lease - time.Millisecond)
	require.True(t, g.open(), "less than a Lease duration since the last list")
	clock.Advance(time.Millisecond)
	require.False(t, g.open(), "the view is a Lease duration old")

	v.list() // the API server is back
	require.False(t, g.open(), "the settle period starts again")
	clock.Advance(settle - time.Millisecond)
	v.list()
	require.False(t, g.open())
	clock.Advance(time.Millisecond)
	require.True(t, g.open())
}

// TestTrimGateClosesOnAStaleViewDuringTheListing: the view goes stale while
// Log.Trim lists the port (the API server stopped answering a Lease
// duration ago): the guard asked immediately before the marker write finds
// the gate closed, so no marker is written and nothing is deleted.
func TestTrimGateClosesOnAStaleViewDuringTheListing(t *testing.T) {
	const lease = 15 * time.Second
	clock := newFakeClock()
	v := &staleView{clock: clock, duration: lease}
	v.list()
	gs := &gateClosingStore{close: func() { clock.Advance(lease) }}
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumed(nodes), func(c *Config) {
		gs.Store = c.Store
		gs.port = stream.PortPrefix(c.Prefix, stream.Key{Namespace: testNS, RunUID: testRun, Node: "src", Port: "output"})
		c.Store = gs
		c.CanTrim = v.canTrim
		c.TrimSettle = -1
	})
	trimScenario(t, e, 6*1024, 4*1024)
	gs.armed.Store(true)
	e.trimPass()
	require.False(t, gs.armed.Load(), "Trim listed the port")
	require.Zero(t, e.view("src", "output").Start, "no marker")
	require.Len(t, e.segmentsBelow("src", "output", 1<<20), 6, "nothing deleted")
	v.list()
	e.trimPass()
	require.Equal(t, uint64(4*1024), e.view("src", "output").Start, "a fresh view: the next pass trims")
}

// trimConsumedKeeping is trimConsumed with retention.recordBytes keep.
func trimConsumedKeeping(nodes []NodeSpec, keep uint64) func(*Config) {
	return func(c *Config) {
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes, TrimConsumed: true, RecordBytes: keep}}
		c.Segment = slowSegments
	}
}

// TestTrimKeepsRecordBytes (retention.recordBytes, scaled down from the
// default 256 MiB): the trim point moves as without it, but the segments
// that start below recordBytes stay in the store, readable, while those
// between recordBytes and the trim point are deleted; later passes keep
// them too.
func TestTrimKeepsRecordBytes(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumedKeeping(nodes, 2*1024+512))
	data := payload(6*1024, 51)
	trimScenario(t, e, 6*1024, 5*1024)
	e.trimPass()
	require.Equal(t, uint64(5*1024), e.view("src", "output").Start)
	below := e.segmentsBelow("src", "output", 5*1024)
	require.Len(t, below, 3, "the segments at 0, 1024 and 2048 start below 2560")
	for i, k := range below {
		_, at, _ := stream.ParseSegmentKey(k)
		require.Equal(t, uint64(i*1024), at)
		body, _, err := e.mem.Get(context.Background(), k)
		require.NoError(t, err)
		require.Equal(t, data[at:at+1024], body)
	}
	e.trimPass()
	require.Len(t, e.segmentsBelow("src", "output", 5*1024), 3, "kept by later passes")
	require.Equal(t, data[5*1024:], e.content("src", "output"))
}

// TestRecordBytesZero: recordBytes 0 keeps nothing: every segment below
// the trim point is deleted, as before recordBytes.
func TestRecordBytesZero(t *testing.T) {
	nodes := checkpointPipeline()
	e := newTestEnv(t, nodes, trimConsumedKeeping(nodes, 0))
	trimScenario(t, e, 6*1024, 5*1024)
	e.trimPass()
	require.Equal(t, uint64(5*1024), e.view("src", "output").Start)
	require.Empty(t, e.segmentsBelow("src", "output", 5*1024))
}
