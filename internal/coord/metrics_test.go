package coord

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// testMetrics returns Metrics on a manual reader, and a func that collects
// what it holds.
func testMetrics(t *testing.T) (*Metrics, func() metricdata.ResourceMetrics) {
	t.Helper()
	return testMetricsWith(t, false)
}

// testMetricsWith is testMetrics with the run label on or off.
func testMetricsWith(t *testing.T, runLabel bool) (*Metrics, func() metricdata.ResourceMetrics) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	m, err := NewMetrics(mp, runLabel)
	require.NoError(t, err)
	return m, func() metricdata.ResourceMetrics {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		return rm
	}
}

// withMetrics gives a test env m, observing its store as the coordinator's
// main does.
func withMetrics(m *Metrics) func(*Config) {
	return func(c *Config) {
		c.Store = objstore.Observed(c.Store, m)
		c.Metrics = m
	}
}

func findMetric(rm metricdata.ResourceMetrics, name string) (metricdata.Metrics, bool) {
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

// matches reports whether set holds every key/value of kv (pairs).
func matches(set attribute.Set, kv []string) bool {
	for i := 0; i+1 < len(kv); i += 2 {
		v, ok := set.Value(attribute.Key(kv[i]))
		if !ok || v.AsString() != kv[i+1] {
			return false
		}
	}
	return true
}

// metrics returns the metrics named name of every scope: the process's and
// a namespace's each.
func metrics(rm metricdata.ResourceMetrics, name string) []metricdata.Metrics {
	var out []metricdata.Metrics
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				out = append(out, m)
			}
		}
	}
	return out
}

// value is the sum of the int64 sum or gauge points of name, in every
// scope, whose attributes match kv; ok false when there is none.
func value(rm metricdata.ResourceMetrics, name string, kv ...string) (int64, bool) {
	var sum int64
	found := false
	for _, m := range metrics(rm, name) {
		var pts []metricdata.DataPoint[int64]
		switch d := m.Data.(type) {
		case metricdata.Sum[int64]:
			pts = d.DataPoints
		case metricdata.Gauge[int64]:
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

// count is the number of observations of histogram name, in every scope,
// whose attributes match kv.
func count(rm metricdata.ResourceMetrics, name string, kv ...string) uint64 {
	var n uint64
	for _, m := range metrics(rm, name) {
		for _, p := range m.Data.(metricdata.Histogram[float64]).DataPoints {
			if matches(p.Attributes, kv) {
				n += p.Count
			}
		}
	}
	return n
}

func TestProcessMetrics(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeReplay), withMetrics(m), func(c *Config) { c.Segment = slowSegments })
	m.ObserveMembers(func() int { return 3 })

	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	data := payload(100, 1)
	src.sendData(out, 0, data)
	src.ping()
	rm := collect()
	buffered, _ := value(rm, metricBuffered)
	require.Equal(t, int64(100), buffered, "less than a segment waits in memory")
	sessions, _ := value(rm, metricSessions)
	require.Equal(t, int64(1), sessions)

	src.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
	src.waitAck(out, uint64(len(data)))
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(uint64(len(data)))
	sink.waitInputEOS()
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: uint64(len(data))})
	sink.ping()
	src.close()
	sink.close()

	e.eventually(func() bool {
		v, _ := value(collect(), metricSessions)
		return v == 0
	}, "sessions back to 0")
	rm = collect()
	for _, c := range []struct {
		name string
		kv   []string
		want int64
	}{
		{metricRuns, nil, 1},
		{metricBuffered, nil, 0},
		{metricMembers, nil, 3},
		{metricHellos, []string{attrOutcome, helloAccepted}, 2},
	} {
		got, ok := value(rm, c.name, c.kv...)
		require.True(t, ok, c.name)
		require.Equal(t, c.want, got, c.name)
	}
	require.Positive(t, count(rm, metricStoreRequests, attrOp, objstore.OpPut, attrOutcome, outcomeOK))
	require.Positive(t, count(rm, metricStoreRequests, attrOp, objstore.OpList, attrOutcome, outcomeOK))
	require.Positive(t, count(rm, metricSegmentWrite), "segment writes timed")
	_, ok := value(rm, metricHellos, attrOutcome, helloRefused)
	require.False(t, ok, "no refusals")
}

func TestHelloOutcomes(t *testing.T) {
	m, collect := testMetrics(t)
	own := newFakeOwnership()
	own.others["moved"] = "10.0.0.2:8044"
	e := newTestEnv(t, nil, withMetrics(m), func(c *Config) {
		c.Auth = multiAuth{}
		c.Topology = &multiTopology{}
		c.Ownership = own
	})

	bad := dial(t, e.addr)
	bad.send(&wire.Hello{Token: "nonsense"})
	bad.expectError(wire.KindAuth)

	moved := dial(t, e.addr)
	moved.send(&wire.Hello{Token: runToken("moved", "src", 1)})
	_, isRedirect := moved.recv().(*wire.Redirect)
	require.True(t, isRedirect)

	own.mu.Lock()
	own.known = false
	own.mu.Unlock()
	unknown := dial(t, e.addr)
	unknown.send(&wire.Hello{Token: runToken("r", "src", 1)})
	unknown.expectError(wire.KindStore)

	e.eventually(func() bool {
		rm := collect()
		n, _ := value(rm, metricHellos)
		return n == 3
	}, "three HELLOs answered")
	rm := collect()
	for outcome, want := range map[string]int64{helloRefused: 1, helloRedirected: 1, helloRetry: 1} {
		got, _ := value(rm, metricHellos, attrOutcome, outcome)
		require.Equal(t, want, got, outcome)
	}
	redirects, _ := value(rm, metricRedirects)
	require.Equal(t, int64(1), redirects)
}

// A connection that closes before a whole first frame arrived (a TCP probe,
// a port scan, a partial frame) is no HELLO and records no outcome; a
// whole first frame that is not a valid HELLO is a refusal.
func TestNoHelloNoOutcome(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, pipeline(stream.ModeReplay), withMetrics(m))

	probe := dial(t, e.addr)
	probe.close()
	partial := dial(t, e.addr)
	_, err := partial.conn.Write([]byte{0, 0, 0}) // part of a frame header
	require.NoError(t, err)
	partial.close()
	e.eventually(func() bool {
		return e.srv.connCount() == 0
	}, "both connections handled")
	_, ok := value(collect(), metricHellos)
	require.False(t, ok, "no hellos series without a HELLO")

	ping := dial(t, e.addr)
	ping.send(&wire.Ping{})
	ping.expectError(wire.KindAuth)
	e.eventually(func() bool {
		n, _ := value(collect(), metricHellos, attrOutcome, helloRefused)
		return n == 1
	}, "a frame that is not a HELLO is refused")
}

// connCount is the number of connections the server is handling.
func (s *Server) connCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

func TestStoreOutcomes(t *testing.T) {
	m, collect := testMetrics(t)
	for _, err := range []error{
		nil,
		fmt.Errorf("get x: %w", objstore.ErrNotFound),
		objstore.ErrExists,
		fmt.Errorf("%w: %w", context.DeadlineExceeded, objstore.ErrTimeout),
		context.DeadlineExceeded, // cut short inside the bound
		errors.New("connection reset"),
		context.Canceled,
	} {
		m.ObserveStore(objstore.OpGet, 10*time.Millisecond, err)
	}
	rm := collect()
	for outcome, want := range map[string]uint64{outcomeOK: 1, outcomeNotFound: 1, outcomeExists: 1, outcomeTimeout: 2, outcomeError: 2} {
		require.Equal(t, want, count(rm, metricStoreRequests, attrOp, objstore.OpGet, attrOutcome, outcome), outcome)
	}
}

// The parts of a losing execution are counted as they are deleted.
func TestLoserDeletionCounted(t *testing.T) {
	m, collect := testMetrics(t)
	mem := objstore.NewMem()
	ctx := context.Background()
	k := batch.Key{Prefix: "p", Namespace: testNS, RunUID: testRun, Node: "par"}
	e := batch.Execution{Slot: 0, Attempt: 1}
	require.NoError(t, batch.PutPart(ctx, mem, k, 0, e, "output", 0, payload(300, 1)))
	require.NoError(t, batch.PutPart(ctx, mem, k, 0, e, "output", 1, payload(200, 2)))

	listed, err := batch.ExecutionObjects(ctx, mem, k, 0, e)
	require.NoError(t, err)
	d := newDeleter(mem, m, nil, t.Logf)
	d.start()
	defer d.stop()
	require.NoError(t, d.run(ctx, reasonLoser, listed))
	rm := collect()
	objs, _ := value(rm, metricDeletedObjects, attrReason, reasonLoser)
	bytes, _ := value(rm, metricDeletedBytes, attrReason, reasonLoser)
	require.Equal(t, int64(2), objs)
	require.Equal(t, int64(500), bytes)
	left, err := mem.List(ctx, "p/")
	require.NoError(t, err)
	require.Empty(t, left)
}

// A parallel node's parts are timed as they are written, and the parts of
// the execution that lost its batch are counted as they are deleted.
func TestParallelPartAndLoserMetrics(t *testing.T) {
	m, collect := testMetrics(t)
	e := parEnv(t, parNodes(2, 100), shortGrace, withMetrics(m))
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	e2 := e.second() // shares e's Metrics
	r1 := dialReplica(t, e2, 1, 1)
	b1 := r1.take()
	r1.in(b1)

	r0.commitLast(b0, payload(70, 1))
	r1.commitLastLoses(b1, payload(30, 2))
	e.eventually(func() bool {
		n, _ := value(collect(), metricDeletedBytes, attrReason, reasonLoser)
		return n == 30
	}, "the loser's 30 bytes deleted")
	rm := collect()
	objs, _ := value(rm, metricDeletedObjects, attrReason, reasonLoser)
	require.Equal(t, int64(1), objs)
	require.Equal(t, uint64(2), count(rm, metricPartWrite), "one part per execution")
}

// countDeletes counts each key of a successful DeleteMany with the size a
// listing gave it (0 bytes when none did), and nothing of a failed one.
func TestDeleteManyCounted(t *testing.T) {
	ctx := context.Background()
	m, collect := testMetrics(t)
	mem := objstore.NewMem()
	for k, n := range map[string]int{"d/a": 10, "d/b": 20, "x/c": 5} {
		data := make([]byte, n)
		require.NoError(t, mem.PutIfAbsent(ctx, k, data, wire.CRC32C(data)))
	}
	c := &countDeletes{Store: mem, m: m, reason: reasonLoser}
	_, err := c.List(ctx, "d/")
	require.NoError(t, err)

	mem.FailNext(objstore.OpDeleteMany, 1, errors.New("boom"))
	require.Error(t, c.DeleteMany(ctx, []string{"d/a"}))
	_, ok := value(collect(), metricDeletedObjects, attrReason, reasonLoser)
	require.False(t, ok, "a failed DeleteMany counts nothing")

	require.NoError(t, c.DeleteMany(ctx, []string{"d/a", "d/b", "x/c"}))
	rm := collect()
	objs, _ := value(rm, metricDeletedObjects, attrReason, reasonLoser)
	bytes, _ := value(rm, metricDeletedBytes, attrReason, reasonLoser)
	require.Equal(t, int64(3), objs)
	require.Equal(t, int64(30), bytes, "x/c was never listed: 0 bytes")
	require.Empty(t, mem.Keys(""))

	// Each group of 1000 that succeeds is counted, though a later fails.
	keys := make([]string, 1500)
	for i := range keys {
		keys[i] = fmt.Sprintf("g/%04d", i)
		require.NoError(t, mem.PutIfAbsent(ctx, keys[i], []byte("x"), wire.CRC32C([]byte("x"))))
	}
	c = &countDeletes{Store: &failSecondDeleteMany{Store: mem}, m: m, reason: reasonLoser}
	_, err = c.List(ctx, "g/")
	require.NoError(t, err)
	require.Error(t, c.DeleteMany(ctx, keys))
	rm = collect()
	objs, _ = value(rm, metricDeletedObjects, attrReason, reasonLoser)
	bytes, _ = value(rm, metricDeletedBytes, attrReason, reasonLoser)
	require.Equal(t, int64(3+1000), objs)
	require.Equal(t, int64(30+1000), bytes)
}

// failSecondDeleteMany fails every DeleteMany after the first.
type failSecondDeleteMany struct {
	objstore.Store
	calls int
}

func (f *failSecondDeleteMany) DeleteMany(ctx context.Context, keys []string) error {
	f.calls++
	if f.calls > 1 {
		return errors.New("boom")
	}
	return f.Store.DeleteMany(ctx, keys)
}

// Every method of a nil *Metrics does nothing, and a server without
// metrics (as every other test of this package runs) serves a run.
func TestNilMetricsIsSafe(t *testing.T) {
	var m *Metrics
	m.ObserveStore(objstore.OpPut, time.Millisecond, nil)
	m.ObserveMembers(func() int { return 1 })
	m.hello(nil)
	m.hello(errMsg(wire.KindAuth, "no"))
	m.hello(&wire.Redirect{Addr: "x"})
	m.segmentWritten(time.Millisecond)
	m.partWritten(time.Millisecond)
	m.deleted(reasonLoser, 1, 1)
	m.attach(nil)
	m.deletionDropped(reasonEpoch)
	d := newDeleter(objstore.NewMem(), m, nil, t.Logf)
	d.start()
	require.NoError(t, d.run(context.Background(), reasonLoser, []objstore.ObjectInfo{{Key: "p/x", Size: 1}}))
	d.stop()

	e := newTestEnv(t, pipeline(stream.ModeReplay))
	require.Nil(t, e.cfg.Metrics)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(3000, 1))
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(1 << 20)
	sink.waitInput(3000)
}

// The segment cache reports its requests by result and its size.
func TestSegmentCacheMetrics(t *testing.T) {
	m, collect := testMetrics(t)
	c := segcache.New(1<<20, m)
	fetch := func(context.Context) ([]byte, error) { return payload(300, 1), nil }
	for range 3 {
		_, err := c.Get(context.Background(), "k", fetch)
		require.NoError(t, err)
	}
	c.Add("w", payload(200, 2))
	rm := collect()
	hits, _ := value(rm, metricCacheRequests, attrResult, resultHit)
	misses, _ := value(rm, metricCacheRequests, attrResult, resultMiss)
	size, ok := value(rm, metricCacheBytes)
	require.Equal(t, int64(2), hits)
	require.Equal(t, int64(1), misses)
	require.True(t, ok)
	require.Equal(t, int64(500), size)
}

// The parts a parallel node's executions write enter the process's cache;
// those of the execution that lost its batch leave it when deleted.
func TestLoserPartsLeaveTheCache(t *testing.T) {
	c := segcache.New(1<<20, nil)
	e := parEnv(t, parNodes(2, 100), shortGrace, func(cfg *Config) { cfg.Cache = c })
	source(t, e, payload(100, 1), true)
	r0 := dialReplica(t, e, 0, 1)
	b0 := r0.take()
	r0.in(b0)
	e2 := e.second() // shares e's cache
	r1 := dialReplica(t, e2, 1, 1)
	b1 := r1.take()
	r1.in(b1)
	winner := batch.PartKey(e.parKey(), b0.Start, batch.Execution{Slot: 0, Attempt: 1, Seq: b0.Seq}, "output", 0)
	loser := batch.PartKey(e.parKey(), b1.Start, batch.Execution{Slot: 1, Attempt: 1, Seq: b1.Seq}, "output", 0)

	r0.commitLast(b0, payload(70, 1))
	_, ok := c.Peek(winner)
	require.True(t, ok, "the winner's part entered the cache when written")
	r1.commitLastLoses(b1, payload(30, 2))
	e.eventually(func() bool {
		_, _, err := e.mem.Head(context.Background(), loser)
		return errors.Is(err, objstore.ErrNotFound)
	}, "the loser's part deleted")
	_, ok = c.Peek(loser)
	require.False(t, ok, "the loser's part left the cache")
	_, ok = c.Peek(winner)
	require.True(t, ok)
}
