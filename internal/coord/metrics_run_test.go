package coord

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const testPipeline = "pipe"

// pipeTopology serves nodes as the test run, a Run named "run-1" of
// testPipeline.
func pipeTopology(nodes []NodeSpec) func(*Config) {
	return func(c *Config) {
		c.Topology = staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Run: "run-1", Pipeline: testPipeline, Nodes: nodes}}
	}
}

// pipeRuns serves nodes for any run of testNS as a Run of testPipeline
// named after its UID; tokens are multiAuth's.
func pipeRuns(nodes []NodeSpec) func(*Config) {
	return func(c *Config) {
		c.Auth = multiAuth{}
		c.Topology = pipeTopo{nodes}
	}
}

type pipeTopo struct{ nodes []NodeSpec }

func (p pipeTopo) Get(_ context.Context, ns, run string) (RunTopology, error) {
	if ns != testNS {
		return RunTopology{}, errors.New("no such run")
	}
	return RunTopology{Namespace: ns, RunUID: run, Run: run, Pipeline: testPipeline, Nodes: p.nodes}, nil
}

// Label sets of the test pipeline's series.
func nodeLabels(node string) []string {
	return []string{attrNamespace, testNS, attrPipeline, testPipeline, attrNode, node}
}

func portLabels(node, port string) []string { return append(nodeLabels(node), attrPort, port) }

func edgeLabels(node, port, consumer string) []string {
	return append(portLabels(node, port), attrConsumer, consumer)
}

func reasonLabels(node, port, reason string) []string {
	return append(portLabels(node, port), attrReason, reason)
}

// fvalue is value for float64 sums and gauges.
func fvalue(rm metricdata.ResourceMetrics, name string, kv ...string) (float64, bool) {
	var sum float64
	found := false
	for _, m := range metrics(rm, name) {
		var pts []metricdata.DataPoint[float64]
		switch d := m.Data.(type) {
		case metricdata.Sum[float64]:
			pts = d.DataPoints
		case metricdata.Gauge[float64]:
			pts = d.DataPoints
		default:
			panic(fmt.Sprintf("%s: %T", name, m.Data))
		}
		for _, p := range pts {
			if matches(p.Attributes, kv) {
				sum += p.Value
				found = true
			}
		}
	}
	return sum, found
}

// pointSets returns the attribute sets of every point of name, in every
// scope.
func pointSets(rm metricdata.ResourceMetrics, name string) []attribute.Set {
	var sets []attribute.Set
	for _, m := range metrics(rm, name) {
		switch d := m.Data.(type) {
		case metricdata.Sum[int64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		case metricdata.Gauge[int64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		case metricdata.Sum[float64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		case metricdata.Gauge[float64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		case metricdata.Histogram[float64]:
			for _, p := range d.DataPoints {
				sets = append(sets, p.Attributes)
			}
		default:
			panic(fmt.Sprintf("%s: %T", name, m.Data))
		}
	}
	return sets
}

// runMetricNames are the series about streams, nodes and batches.
var runMetricNames = []string{
	metricStreamReceived, metricStreamReleased, metricStreamDelivered, metricStreamLag,
	metricStreamBackpressure, metricStreamStored, metricCheckpointAge, metricNodeSessions,
	metricHelloRefused, metricBatchBacklog, metricBatchesRunning, metricBatchOldest,
	metricBatchesCommitted, metricBatchFailures, metricLeasesLapsed, metricBatchDuration, metricBatchesGivenBack,
}

// seriesCount is the number of series about streams, nodes and batches.
func seriesCount(rm metricdata.ResourceMetrics) int {
	n := 0
	for _, name := range runMetricNames {
		n += len(pointSets(rm, name))
	}
	return n
}

// TestStreamMetricsOfARun: a run's stream counts what its producer sent,
// what was released and what was delivered to the consumer; the lag is
// positive while the consumer withholds credit and 0 once it has read
// everything; the series carry the pipeline, not the run.
func TestStreamMetricsOfARun(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeTopology(pipeline(stream.ModeReplay)))
	data := payload(3000, 1)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, data)

	port, edge := portLabels("src", "output"), edgeLabels("src", "output", "sink")
	rm := collect()
	for _, c := range []struct {
		name string
		want int64
	}{{metricStreamReceived, 3000}, {metricStreamReleased, 3000}, {metricStreamStored, 3000}} {
		got, ok := value(rm, c.name, port...)
		require.True(t, ok, c.name)
		require.Equal(t, c.want, got, c.name)
	}
	lag, ok := value(rm, metricStreamLag, edge...)
	require.True(t, ok)
	require.Equal(t, int64(3000), lag, "the consumer has read nothing")
	sessions, _ := value(rm, metricNodeSessions, nodeLabels("src")...)
	require.Equal(t, int64(1), sessions)

	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.expectNoInput() // no credit granted
	lag, _ = value(collect(), metricStreamLag, edge...)
	require.Equal(t, int64(3000), lag, "lag while the consumer withholds credit")
	_, ok = value(collect(), metricStreamDelivered, edge...)
	require.False(t, ok, "nothing delivered yet")

	sink.grant(1 << 20)
	sink.waitInput(uint64(len(data)))
	sink.waitInputEOS()
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: uint64(len(data))})
	sink.ping()
	rm = collect()
	lag, _ = value(rm, metricStreamLag, edge...)
	require.Equal(t, int64(0), lag, "lag after the consumer read everything")
	delivered, _ := value(rm, metricStreamDelivered, edge...)
	require.Equal(t, int64(len(data)), delivered, "delivered equals the stream's length")
	for _, name := range runMetricNames {
		for _, set := range pointSets(rm, name) {
			_, has := set.Value(attrRun)
			require.False(t, has, "%s has a run label without --metrics-run-label", name)
		}
	}
}

// TestBackpressureSecondsByReason: the time a producer has no credit is
// counted by why, on the server's clock: lag while a consumer is further
// behind than its lag limit, durability while its bytes are not yet
// durable; the time is counted when the state ends, also when the session
// closes in it, and a scrape in the middle sees the time so far.
func TestBackpressureSecondsByReason(t *testing.T) {
	t.Run("lag", func(t *testing.T) {
		clk := newFakeClock()
		m, collect := testMetrics(t)
		e := newTestEnv(t, nil, withMetrics(m), pipeTopology(pipeline(stream.ModeReplay)), func(c *Config) {
			c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour, Now: clk.Now}
			c.DefaultLagLimit = 1024
			c.ProducerWindow = 4096
		})
		lag, durability := reasonLabels("src", "output", reasonLag), reasonLabels("src", "output", reasonDurability)
		seconds := func(kv []string) float64 {
			v, _ := fvalue(collect(), metricStreamBackpressure, kv...)
			return v
		}
		src := dial(t, e.addr)
		src.hello(token("src", 1), false)
		src.sendData(out, 0, payload(2048, 1))
		src.waitAck(out, 2048) // released 2048, the sink at 0: throttled
		require.Zero(t, seconds(lag), "the producer still has credit")
		sent := fillFrom(src, 2048) // up to the window, held while the sink lags
		clk.Advance(3 * time.Second)
		require.Equal(t, 3.0, seconds(lag), "a scrape sees the time so far")
		require.Equal(t, 3.0, seconds(lag), "and counts it once")

		sink := dial(t, e.addr)
		sink.hello(token("sink", 1), false)
		sink.grant(1 << 20)
		sink.waitInput(sent)
		sink.send(&wire.Ack{Port: wire.InputPort, Durable: sent})
		src.waitWindow(out, sent+1)
		clk.Advance(time.Second) // credit again: not counted
		require.Equal(t, 3.0, seconds(lag))

		fillFrom(src, sent) // the sink stops at its ACK
		clk.Advance(2 * time.Second)
		src.close() // closes while throttled
		// No scrape until the server has ended the session: a scrape would
		// count the open interval's time so far and could satisfy the check
		// before the close is acted on, leaving the interval open across the
		// clock step below. The node shows not connected only after
		// endPressure has closed it.
		e.eventually(func() bool { return !e.status("src").Connected }, "the session ended")
		require.Equal(t, 5.0, seconds(lag), "time up to the close counted")
		clk.Advance(time.Hour)
		require.Equal(t, 5.0, seconds(lag), "nothing after the close")
		require.Zero(t, seconds(durability))
	})

	t.Run("durability", func(t *testing.T) {
		clk := newFakeClock()
		m, collect := testMetrics(t)
		gate := &gatedSegments{tokens: make(chan struct{}, 16)}
		nodes := pipeline(stream.ModeReplay)
		unlimited := uint64(0)
		nodes[1].Input.LagLimit = &unlimited
		e := newTestEnv(t, nil, withMetrics(m), pipeTopology(nodes), func(c *Config) {
			c.Store = gate
			c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour, Now: clk.Now}
			c.ProducerWindow = 4096
		})
		gate.Store = e.mem
		lag, durability := reasonLabels("src", "output", reasonLag), reasonLabels("src", "output", reasonDurability)
		seconds := func(kv []string) float64 {
			v, _ := fvalue(collect(), metricStreamBackpressure, kv...)
			return v
		}
		src := dial(t, e.addr)
		src.hello(token("src", 1), false)
		src.sendData(out, 0, payload(4096, 1)) // the whole window, none durable
		src.ping()
		clk.Advance(4 * time.Second)
		for range 4 {
			gate.tokens <- struct{}{}
		}
		src.waitWindow(out, 8192)
		e.eventually(func() bool { return seconds(durability) == 4 }, "durability time counted")
		require.Zero(t, seconds(lag))
	})
}

// fillFrom has a producer that has sent sent bytes send up to its window,
// waiting for each ACK, until the window stops rising; it returns the bytes
// sent.
func fillFrom(c *testClient, sent uint64) uint64 {
	c.t.Helper()
	for {
		if w := c.windows[out]; w > sent {
			c.sendData(out, sent, payload(int(w-sent), byte(sent)))
			sent = w
			c.waitAck(out, sent)
			continue
		}
		c.settle() // a raised WINDOW may follow the ACK
		if c.windows[out] <= sent {
			return sent
		}
	}
}

// TestCheckpointAge: a checkpoint-mode node's checkpoint age runs from the
// last checkpoint stored here (from the load before any) until its outputs
// are sealed.
func TestCheckpointAge(t *testing.T) {
	clk := newFakeClock()
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeTopology(pipeline(stream.ModeCheckpoint)), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour, Now: clk.Now}
	})
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	age := func() (float64, bool) { return fvalue(collect(), metricCheckpointAge, nodeLabels("src")...) }
	_, ok := fvalue(collect(), metricCheckpointAge, nodeLabels("sink")...)
	require.False(t, ok, "a replay node has no checkpoint age")
	clk.Advance(5 * time.Second)
	v, ok := age()
	require.True(t, ok)
	require.Equal(t, 5.0, v, "no checkpoint yet: since the run was loaded")

	src.sendData(out, 0, payload(1024, 1))
	checkpointTo(src, 1, 0, 1024, `{"n":1}`)
	e.eventually(func() bool { return !e.status("src").LastCheckpoint.IsZero() }, "checkpoint stored")
	v, _ = age()
	require.Equal(t, 0.0, v)
	clk.Advance(7 * time.Second)
	v, _ = age()
	require.Equal(t, 7.0, v)

	src.send(&wire.EOS{Port: out, Bytes: 1024})
	src.ping()
	_, ok = age()
	require.False(t, ok, "a node whose outputs are sealed has no checkpoint age")
}

// TestBatchMetrics: a parallel node counts its committed batches, failures
// and lapsed leases, times its batches, and shows its backlog and running
// batches.
func TestBatchMetrics(t *testing.T) {
	clk := newFakeClock()
	m, collect := testMetrics(t)
	nodes := parNodes(2, 100)
	e := parEnv(t, nodes, withMetrics(m), withClock(clk), pipeTopology(nodes), func(c *Config) {
		c.BatchLeaseGrace = 30 * time.Second
	})
	source(t, e, payload(300, 1), true)
	node := nodeLabels(parNode)
	gauge := func(name string) int64 {
		v, ok := value(collect(), name, node...)
		require.True(t, ok, name)
		return v
	}

	r0 := dialReplica(t, e, 0, 1)
	require.Equal(t, int64(300), gauge(metricBatchBacklog))
	b := r0.take()
	require.Equal(t, int64(1), gauge(metricBatchesRunning))
	clk.Advance(2 * time.Second)
	oldest, _ := fvalue(collect(), metricBatchOldest, node...)
	require.Equal(t, 2.0, oldest)
	r0.failWith(b, 3, "boom")
	r0.take()
	r0.close()
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "slot 0 gone")
	clk.Advance(30 * time.Second)
	e.eventually(func() bool {
		n, _ := value(collect(), metricLeasesLapsed, node...)
		return n == 1
	}, "the lease lapsed")

	r1 := dialReplica(t, e, 1, 1)
	require.Equal(t, int64(1), gauge(metricNodeSessions))
	for range 2 {
		r1.run(r1.take())
	}
	r1.runLast(r1.take())
	expect[wire.Finish](r1)
	e.eventually(func() bool { return gauge(metricBatchBacklog) == 0 }, "backlog back to 0")
	rm := collect()
	for name, want := range map[string]int64{metricBatchesCommitted: 3, metricBatchFailures: 1, metricLeasesLapsed: 1,
		metricBatchesRunning: 0} {
		got, _ := value(rm, name, node...)
		require.Equal(t, want, got, name)
	}
	require.Equal(t, uint64(3), count(rm, metricBatchDuration, node...))
	received, _ := value(rm, metricStreamReceived, portLabels(parNode, "output")...)
	released, _ := value(rm, metricStreamReleased, portLabels(parNode, "output")...)
	require.Equal(t, int64(300), received)
	require.Equal(t, int64(300), released)
}

// TestHelloRefusedPerNode: a HELLO refused for good is counted for its node.
func TestHelloRefusedPerNode(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := parNodes(2, 100)
	e := parEnv(t, nodes, withMetrics(m), pipeTopology(nodes))
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: rtok(5, 1)})
	c.expectError(wire.KindAuth)
	e.eventually(func() bool {
		n, _ := value(collect(), metricHelloRefused, nodeLabels(parNode)...)
		return n == 1
	}, "refusal counted")
}

// runOnce has src of run write 500 bytes, sealed, and sink read them all;
// then the run is evicted.
func runOnce(t *testing.T, e *testEnv, run string, before func()) {
	t.Helper()
	src := dial(t, e.addr)
	src.hello(runToken(run, "src", 1), false)
	produce(src, payload(500, 1))
	sink := dial(t, e.addr)
	sink.hello(runToken(run, "sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(500)
	sink.waitInputEOS()
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 500})
	sink.ping()
	if before != nil {
		before()
	}
	src.close()
	sink.close()
	require.NoError(t, e.srv.Evict(context.Background(), testNS, run))
}

// TestNoSeriesPerRunByDefault: without the run label, runs of one pipeline
// add no series: after 50 runs, each evicted, there are as many as after
// the first.
func TestNoSeriesPerRunByDefault(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
	runOnce(t, e, "run-0", func() {
		_, ok := value(collect(), metricStreamLag, edgeLabels("src", "output", "sink")...)
		require.True(t, ok, "gauges while the run is held")
	})
	first := seriesCount(collect())
	require.Positive(t, first)
	_, ok := value(collect(), metricStreamLag)
	require.False(t, ok, "no gauge of an evicted run")
	for i := 1; i < 50; i++ {
		runOnce(t, e, fmt.Sprintf("run-%d", i), nil)
	}
	rm := collect()
	require.Equal(t, first, seriesCount(rm))
	received, _ := value(rm, metricStreamReceived, portLabels("src", "output")...)
	require.Equal(t, int64(50*500), received, "the sum over the runs")
}

// TestRunLabel: with the run label, two runs of a pipeline held at once
// have a series each.
func TestRunLabel(t *testing.T) {
	m, collect := testMetricsWith(t, true)
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
	for _, run := range []string{"run-a", "run-b"} {
		src := dial(t, e.addr)
		src.hello(runToken(run, "src", 1), false)
		produce(src, payload(100, 1))
	}
	rm := collect()
	for _, name := range []string{metricStreamReceived, metricStreamLag, metricNodeSessions} {
		for _, run := range []string{"run-a", "run-b"} {
			n := 0
			for _, set := range pointSets(rm, name) {
				if matches(set, append(nodeLabels("src"), attrRun, run)) {
					n++
				}
			}
			require.Equal(t, 1, n, "%s of %s", name, run)
		}
	}
	got, _ := value(rm, metricStreamReceived, append(portLabels("src", "output"), attrRun, "run-a")...)
	require.Equal(t, int64(100), got)
}

// TestCountersNeverGoDown: a run's counts stay when it is evicted; its
// gauges go.
func TestCountersNeverGoDown(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
	port := portLabels("src", "output")
	var before int64
	runOnce(t, e, "run-0", func() {
		before, _ = value(collect(), metricStreamReceived, port...)
	})
	require.Equal(t, int64(500), before)
	rm := collect()
	after, ok := value(rm, metricStreamReceived, port...)
	require.True(t, ok)
	require.Equal(t, before, after)
	delivered, _ := value(rm, metricStreamDelivered, edgeLabels("src", "output", "sink")...)
	require.Equal(t, int64(500), delivered)
	_, ok = value(rm, metricStreamStored, port...)
	require.False(t, ok)
}

// stallable is a store whose calls block, until their context ends, while
// stalled.
type stallable struct {
	objstore.Store
	stalled atomic.Bool
}

func (s *stallable) wait(ctx context.Context) error {
	for s.stalled.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}

func (s *stallable) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if err := s.wait(ctx); err != nil {
		return err
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func (s *stallable) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if err := s.wait(ctx); err != nil {
		return nil, 0, err
	}
	return s.Store.Get(ctx, key)
}

func (s *stallable) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Store.List(ctx, prefix)
}

// churnRun has src of run say HELLO and, if answered with HELLO_ACK, write
// some bytes; then the run is evicted. Errors are returned, not failed on:
// it runs off the test's goroutine.
func churnRun(addr string, srv *Server, run string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(waitFor))
	send := func(msg any) error {
		f, err := wire.Encode(msg)
		if err != nil {
			return err
		}
		return wire.WriteFrame(conn, f)
	}
	if err := send(&wire.Hello{Token: runToken(run, "src", 1)}); err != nil {
		return err
	}
	f, err := wire.ReadFrame(conn)
	if err != nil {
		return err
	}
	msg, err := wire.Decode(f)
	if err != nil {
		return err
	}
	if _, ok := msg.(*wire.HelloAck); ok {
		if err := send(&wire.Data{Port: out, Offset: 0, Bytes: payload(300, 1)}); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	return srv.Evict(ctx, testNS, run)
}

// TestScrapeDuringChurn (review focus 3): while 8 goroutines load and evict
// 200 runs and the store stalls for half the time, 2 000 collections each
// take less than 100 ms: a scrape waits on no store call and no session.
// Counters never go down meanwhile.
func TestScrapeDuringChurn(t *testing.T) {
	m, collect := testMetrics(t)
	store := &stallable{}
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)), func(c *Config) {
		c.Store = store
		c.StoreBound = 200 * time.Millisecond
		c.helloTimeout = time.Second
	})
	store.Store = e.mem
	store.stalled.Store(true)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []string
	)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 25 {
				if err := churnRun(e.addr, e.srv, fmt.Sprintf("churn-%d-%d", g, i)); err != nil {
					mu.Lock()
					errs = append(errs, err.Error())
					mu.Unlock()
				}
			}
		}()
	}
	var (
		slowest      time.Duration
		last         int64
		live, during int // collections that saw a run held; of them, while stalled
	)
	for i := range 2000 {
		if i == 1000 {
			store.stalled.Store(false)
		}
		began := time.Now()
		rm := collect()
		slowest = max(slowest, time.Since(began))
		n, _ := value(rm, metricStreamReceived)
		require.GreaterOrEqual(t, n, last, "a counter went down")
		last = n
		if len(pointSets(rm, metricNodeSessions)) > 0 {
			live++
			if i < 1000 {
				during++
			}
		}
		time.Sleep(time.Millisecond) // spread the collections over the churn
	}
	store.stalled.Store(false)
	wg.Wait()
	require.Empty(t, errs, strings.Join(errs, "\n"))
	require.Less(t, slowest, 100*time.Millisecond, "slowest collection")
	require.Positive(t, during, "collections met runs held while the store stalled")
	t.Logf("slowest collection %v; %d of 2000 met runs held, %d while stalled", slowest, live, during)
	e.eventually(func() bool { return e.srv.gauges().runs == 0 }, "every run evicted")
	_, ok := value(collect(), metricStreamLag)
	require.False(t, ok, "no gauge of an evicted run")
}

// Every helper of the run series does nothing without metrics.
func TestNilRunMetricsIsSafe(t *testing.T) {
	var m *Metrics
	require.Nil(t, m.forRun(RunTopology{Namespace: testNS, RunUID: testRun}))
	var x *runMx
	require.Nil(t, x.stream("src", "output"))
	require.Nil(t, x.consumer("src", "output", "sink"))
	require.Nil(t, x.node("src"))
	var s *streamMx
	s.received(1)
	s.released(1)
	s.backpressure(reasonLag, time.Second)
	var c *consumerMx
	c.delivered(1)
	var n *nodeMx
	n.helloRefused(errMsg(wire.KindAuth, "no"))
	n.batchCommitted(time.Second)
	n.batchFailed()
	n.leaseLapsed()
	n.batchGivenBack()
}

// heldParts holds every part write of a parallel node until the test
// grants it (or the write's context ends).
type heldParts struct {
	objstore.Store
	tokens chan struct{}
}

func (h *heldParts) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.HasSuffix(key, ".part") {
		select {
		case <-h.tokens:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return h.Store.PutIfAbsent(ctx, key, data, crc)
}

// parPressureEnv is a parallel node whose replica's part window is 4096
// bytes, parts of 1 KiB written only when full, part writes held, on clk.
// It returns the replica holding the first batch, its input read.
func parPressureEnv(t *testing.T, clk *fakeClock) (*testEnv, *heldParts, func() metricdata.ResourceMetrics, *replicaClient, *wire.Batch) {
	t.Helper()
	m, collect := testMetrics(t)
	held := &heldParts{tokens: make(chan struct{}, 64)}
	nodes := parNodes(1, 100)
	e := parEnv(t, nodes, withMetrics(m), pipeTopology(nodes), func(c *Config) {
		c.Segment = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour, Now: clk.Now}
		c.ProducerWindow = 4096
		held.Store = c.Store
		c.Store = held
	})
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.in(b)
	return e, held, collect, r, b
}

// TestParallelBackpressureDurability: a replica whose parts are not yet
// durable has used up its part window: the node's port accrues durability
// seconds, a scrape sees them so far, and nothing accrues once the window
// is open again.
func TestParallelBackpressureDurability(t *testing.T) {
	clk := newFakeClock()
	_, held, collect, r, b := parPressureEnv(t, clk)
	durability := reasonLabels(parNode, "output", reasonDurability)
	seconds := func(kv []string) float64 {
		v, _ := fvalue(collect(), metricStreamBackpressure, kv...)
		return v
	}
	out := payload(4096, 2)
	r.sendData(1, 0, out) // the whole window, none durable
	r.ping()
	clk.Advance(3 * time.Second)
	require.Equal(t, 3.0, seconds(durability), "a scrape sees the time so far")
	clk.Advance(time.Second)
	for range 4 {
		held.tokens <- struct{}{}
	}
	r.waitWindow(1, 8192)
	clk.Advance(5 * time.Second) // credit again: not counted
	require.Equal(t, 4.0, seconds(durability))
	_, ok := fvalue(collect(), metricStreamBackpressure, reasonLabels(parNode, "output", reasonLag)...)
	require.False(t, ok, "a parallel node's port shows durability only")
	r.send(&wire.InputDone{At: b.End})
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": uint64(len(out))}})
	r.committedLast(b.Seq)
	clk.Advance(time.Hour)
	require.Equal(t, 4.0, seconds(durability), "nothing after the commit")
}

// TestParallelBackpressureEndsWithLease: a lease that ends while its part
// window is used up closes the interval; no time is added afterwards.
func TestParallelBackpressureEndsWithLease(t *testing.T) {
	clk := newFakeClock()
	e, _, collect, r, b := parPressureEnv(t, clk)
	durability := reasonLabels(parNode, "output", reasonDurability)
	seconds := func() float64 {
		v, _ := fvalue(collect(), metricStreamBackpressure, durability...)
		return v
	}
	r.sendData(1, 0, payload(4096, 2))
	r.ping()
	clk.Advance(2 * time.Second)
	r.failWith(b, 1, "gave up") // the lease ends with its parts still held
	e.eventually(func() bool { return seconds() == 2 }, "interval closed at the lease's end")
	clk.Advance(time.Hour)
	require.Equal(t, 2.0, seconds(), "nothing after the lease ended")

	r.close() // and nothing when the session ends
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "session ended")
	clk.Advance(time.Hour)
	require.Equal(t, 2.0, seconds())
}
