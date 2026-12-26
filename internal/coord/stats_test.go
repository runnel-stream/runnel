package coord

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/telemetry"
	"runnel.stream/runnel/internal/wire"
)

// promMetrics returns Metrics exported as the coordinator exports them, and
// a func that scrapes them in Prometheus text format.
func promMetrics(t *testing.T) (*Metrics, func() string) {
	t.Helper()
	p, err := telemetry.Setup(context.Background(), telemetry.Options{Service: "test", Getenv: func(string) string { return "" }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	m, err := NewMetrics(p.MeterProvider, false)
	require.NoError(t, err)
	return m, func() string {
		rec := httptest.NewRecorder()
		p.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, names.MetricsPath, nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		return rec.Body.String()
	}
}

// promValue returns the value of the series name of a scrape whose labels
// include every label="value" of labels; ok false when there is none.
func promValue(scrape, name string, labels ...string) (float64, bool) {
	for _, line := range strings.Split(scrape, "\n") {
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		all := true
		for i := 0; i+1 < len(labels); i += 2 {
			all = all && strings.Contains(line, labels[i]+`="`+labels[i+1]+`"`)
		}
		if all {
			v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
			return v, err == nil
		}
	}
	return 0, false
}

// Prometheus names of the extension series.
const (
	promExtCounter = names.ExtCounterMetric + "_total"
	promExtGauge   = names.ExtGaugeMetric
	promExtDropped = names.ExtDroppedMetric + "_total"
)

// extLabels is the label set of node's extension metric name.
func extLabels(node, name string) []string {
	return append(nodeLabels(node), names.LabelExtName, name)
}

func counter(name string, v float64) wire.ExtMetric {
	return wire.ExtMetric{Name: name, Kind: names.ExtCounter, Value: v}
}

func gauge(name string, v float64) wire.ExtMetric {
	return wire.ExtMetric{Name: name, Kind: names.ExtGauge, Value: v}
}

// TestExtMetricsExported: STATS adds replayed bytes, and extension metrics
// to the two fixed instruments with the node's labels and the reduced name
// as the label name; it changes nothing of the stream.
func TestExtMetricsExported(t *testing.T) {
	m, scrape := promMetrics(t)
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes, withMetrics(m), pipeTopology(nodes))
	src := dial(t, e.addr)
	ack := src.hello(token("src", 1), false)
	require.Equal(t, []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureHistory}, ack.Features)

	src.send(&wire.Stats{Replayed: 100, Metrics: []wire.ExtMetric{counter("Rows.Out", 3), gauge("Depth", -2)}})
	src.sendData(out, 0, payload(10, 1))
	src.send(&wire.Stats{Replayed: 5, Metrics: []wire.ExtMetric{counter("rows-out", 4), counter("rows_out", 1), gauge("depth", 9)}})
	src.send(&wire.EOS{Port: out, Bytes: 10})
	src.waitAck(out, 10)
	src.ping()
	require.Equal(t, payload(10, 1), e.content("src", "output"))

	text := scrape()
	scope := `otel_scope_name="` + names.MeterScopeNamespacePrefix + `ns",otel_scope_schema_url="",otel_scope_version=""`
	require.Contains(t, text, promExtCounter+`{name="rows_out",namespace="ns",node="src",`+scope+`,pipeline="pipe"} 8`)
	require.Contains(t, text, promExtGauge+`{name="depth",namespace="ns",node="src",`+scope+`,pipeline="pipe"} 9`)
	replayed, ok := promValue(text, names.Product+"_node_replayed_bytes_total", "node", "src")
	require.True(t, ok, text)
	require.Equal(t, float64(105), replayed)
}

// Review focus 2 at the coordinator: values that cannot be kept are counted
// as dropped, never recorded; an undecodable STATS is a protocol error.
func TestExtHostileValues(t *testing.T) {
	m, scrape := promMetrics(t)
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes, withMetrics(m), pipeTopology(nodes))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.Stats{Metrics: []wire.ExtMetric{
		counter("neg", -1),               // dropped
		{Name: "h", Kind: "histogram"},   // dropped
		counter("", 1),                   // dropped
		counter(names.ExtDroppedName, 7), // the shim's own count
		counter(strings.Repeat("Z", 10<<10), 2),
		gauge("x", 1), counter("x", 2), // both kinds of a name
		gauge("x_total", 3), counter("a__b_", 1),
	}})
	src.ping()
	text := scrape()
	dropped, _ := promValue(text, promExtDropped, "node", "src")
	require.Equal(t, float64(3+7), dropped)
	for _, c := range []struct {
		metric, name string
		want         float64
	}{
		{promExtCounter, strings.Repeat("z", names.MaxExtNameBytes), 2},
		{promExtCounter, "x", 2}, {promExtGauge, "x", 1}, {promExtGauge, "x_total", 3}, {promExtCounter, "a__b_", 1},
	} {
		v, ok := promValue(text, c.metric, "node", "src", "name", c.name)
		require.True(t, ok, "%s %s", c.metric, c.name)
		require.Equal(t, c.want, v, "%s %s", c.metric, c.name)
	}

	f := wire.Frame{Type: wire.TStats, Payload: []byte(`{"metrics":[{"name":"i","kind":"gauge","value":1e999}]}`)}
	require.NoError(t, wire.WriteFrame(src.conn, f))
	src.expectError(wire.KindProtocol)
}

// TestExtNameCap: a node keeps at most 64 names (a counter and a gauge of
// one name are one), across the runs of its pipeline held in memory; the
// 65th goes to dropped. Another node has its own 64. Once no run of the
// node is held its names are forgotten, its counters stay and its gauges
// go.
func TestExtNameCap(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
	var ms []wire.ExtMetric
	for i := range names.MaxExtMetricNames + 1 {
		ms = append(ms, counter(fmt.Sprintf("n%d", i), 1))
	}
	ms = append(ms, gauge("n0", 4))
	a := dial(t, e.addr)
	a.hello(runToken("run-a", "src", 1), false)
	a.send(&wire.Stats{Metrics: ms})
	a.ping()
	b := dial(t, e.addr)
	b.hello(runToken("run-a", "sink", 1), false)
	b.send(&wire.Stats{Metrics: ms[:names.MaxExtMetricNames]})
	b.ping()
	c := dial(t, e.addr)
	c.hello(runToken("run-b", "src", 1), false)
	c.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("n0", 5), counter("other", 1)}})
	c.ping()

	rm := collect()
	for _, node := range []string{"src", "sink"} {
		for i := range names.MaxExtMetricNames {
			_, ok := fvalue(rm, names.ExtCounterMetric, extLabels(node, fmt.Sprintf("n%d", i))...)
			require.True(t, ok, "%s n%d", node, i)
		}
	}
	_, ok := fvalue(rm, names.ExtCounterMetric, extLabels("src", fmt.Sprintf("n%d", names.MaxExtMetricNames))...)
	require.False(t, ok, "the 65th name")
	_, ok = fvalue(rm, names.ExtCounterMetric, extLabels("src", "other")...)
	require.False(t, ok, "a new name of another run of the pipeline")
	n0, _ := fvalue(rm, names.ExtCounterMetric, extLabels("src", "n0")...)
	require.Equal(t, float64(6), n0, "the runs' sum")
	g, ok := fvalue(rm, names.ExtGaugeMetric, extLabels("src", "n0")...)
	require.True(t, ok, "a gauge of a name the node has")
	require.Equal(t, float64(4), g)
	dropped, _ := fvalue(rm, names.ExtDroppedMetric, nodeLabels("src")...)
	require.Equal(t, float64(2), dropped)
	_, ok = fvalue(rm, names.ExtDroppedMetric, nodeLabels("sink")...)
	require.False(t, ok, "sink dropped nothing")
	require.Equal(t, 2, m.extNodes())

	for _, cl := range []*testClient{a, b, c} {
		cl.close()
	}
	require.NoError(t, e.srv.Evict(context.Background(), testNS, "run-a"))
	require.Equal(t, 1, m.extNodes(), "run-b still holds src")
	require.NoError(t, e.srv.Evict(context.Background(), testNS, "run-b"))
	require.Zero(t, m.extNodes(), "no run of the nodes held: their names are forgotten")
	rm = collect()
	n0, _ = fvalue(rm, names.ExtCounterMetric, extLabels("src", "n0")...)
	require.Equal(t, float64(6), n0, "a counter never goes down")
	_, ok = fvalue(rm, names.ExtGaugeMetric, extLabels("src", "n0")...)
	require.False(t, ok, "the gauge of an evicted run is gone")

	d := dial(t, e.addr)
	d.hello(runToken("run-c", "src", 1), false)
	d.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("other", 1)}})
	d.ping()
	other, ok := fvalue(collect(), names.ExtCounterMetric, extLabels("src", "other")...)
	require.True(t, ok)
	require.Equal(t, float64(1), other)
}

// TestExtGaugeLastValue: a gauge is the last value any run of the node
// reported.
func TestExtGaugeLastValue(t *testing.T) {
	m, collect := testMetrics(t)
	e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
	report := func(run string, v float64) {
		c := dial(t, e.addr)
		c.hello(runToken(run, "src", 1), false)
		c.send(&wire.Stats{Metrics: []wire.ExtMetric{gauge("depth", v)}})
		c.ping()
	}
	for _, r := range []struct {
		run string
		v   float64
	}{{"run-a", 5}, {"run-b", 9}, {"run-a", 4}} {
		report(r.run, r.v)
		g, _ := fvalue(collect(), names.ExtGaugeMetric, extLabels("src", "depth")...)
		require.Equal(t, r.v, g)
	}
}

// TestSanitisedCollision: names that reduce to one are one series and take
// one of the node's names.
func TestSanitisedCollision(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes, withMetrics(m), pipeTopology(nodes))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("a-b", 1), counter("a.b", 2), counter("A_B", 3)}})
	var ms []wire.ExtMetric
	for i := range names.MaxExtMetricNames - 1 {
		ms = append(ms, counter(fmt.Sprintf("n%d", i), 1))
	}
	src.send(&wire.Stats{Metrics: ms})
	src.ping()
	rm := collect()
	v, ok := fvalue(rm, names.ExtCounterMetric, extLabels("src", "a_b")...)
	require.True(t, ok)
	require.Equal(t, float64(6), v)
	_, ok = fvalue(rm, names.ExtCounterMetric, extLabels("src", fmt.Sprintf("n%d", names.MaxExtMetricNames-2))...)
	require.True(t, ok, "a_b took one name")
	_, ok = fvalue(rm, names.ExtDroppedMetric, nodeLabels("src")...)
	require.False(t, ok, "nothing dropped")
}

// TestExtKindsDoNotInterfere: the kind one namespace reports a name with
// does not matter to another, in either order.
func TestExtKindsDoNotInterfere(t *testing.T) {
	for _, gaugeFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("gaugeFirst=%v", gaugeFirst), func(t *testing.T) {
			m, scrape := promMetrics(t)
			nodes := pipeline(stream.ModeReplay)
			e := newTestEnv(t, nodes, withMetrics(m), withNamespaces(nodes))
			report := func(ns string, ms ...wire.ExtMetric) {
				c := dial(t, e.addr)
				c.hello(ns+":src#1", false)
				c.send(&wire.Stats{Metrics: ms})
				c.ping()
			}
			a := func() { report("a", gauge("rows", 7)) }
			b := func() { report("b", counter("rows", 3)) }
			if gaugeFirst {
				a()
				b()
			} else {
				b()
				a()
			}
			text := scrape()
			g, ok := promValue(text, promExtGauge, "namespace", "a", "name", "rows")
			require.True(t, ok, text)
			require.Equal(t, float64(7), g)
			c, ok := promValue(text, promExtCounter, "namespace", "b", "name", "rows")
			require.True(t, ok, text)
			require.Equal(t, float64(3), c)
			_, ok = promValue(text, promExtCounter, "namespace", "a")
			require.False(t, ok)
			_, ok = promValue(text, promExtGauge, "namespace", "b")
			require.False(t, ok)
			_, ok = promValue(text, promExtDropped)
			require.False(t, ok, "nothing dropped")
		})
	}
}

// TestExtNoInstrumentFromInput: 10 000 distinct names from many nodes of
// many namespaces create no instrument: the extension instruments are the
// three fixed ones.
func TestExtNoInstrumentFromInput(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes, withMetrics(m), withNamespaces(nodes))
	const namespaces, perNode = 50, 100 // two nodes each: 10 000 names
	for i := range namespaces {
		for _, node := range []string{"src", "sink"} {
			var ms []wire.ExtMetric
			for j := range perNode {
				ms = append(ms, counter(fmt.Sprintf("f_%s_%d_%d", node, i, j), 1), gauge(fmt.Sprintf("g_%s_%d_%d", node, i, j), 1))
			}
			c := dial(t, e.addr)
			c.hello(fmt.Sprintf("ns%d:%s#1", i, node), false)
			c.send(&wire.Stats{Metrics: ms})
			c.ping()
			c.close()
		}
	}
	rm := collect()
	nsScopes := 0
	for _, sm := range rm.ScopeMetrics {
		var ext []string
		for _, mt := range sm.Metrics {
			require.NotContains(t, mt.Name, "f_", "an instrument named from input")
			if strings.HasPrefix(mt.Name, names.Product+"_ext") {
				ext = append(ext, mt.Name)
			}
		}
		if !strings.HasPrefix(sm.Scope.Name, names.MeterScopeNamespacePrefix) {
			require.Empty(t, ext, "scope %s", sm.Scope.Name)
			continue
		}
		nsScopes++
		require.ElementsMatch(t, []string{names.ExtCounterMetric, names.ExtGaugeMetric, names.ExtDroppedMetric}, ext,
			"scope %s", sm.Scope.Name)
	}
	require.Equal(t, namespaces, nsScopes, "a scope per namespace")
	dropped, _ := fvalue(rm, names.ExtDroppedMetric, attrNamespace, "ns0", attrNode, "src")
	require.Equal(t, float64(2*perNode-names.MaxExtMetricNames), dropped, "beyond the node's own 64")
}

// TestStatsFloodIsProtocolError: five STATS within 10 s are accepted, a
// sixth is a protocol error; so is a STATS over 64 KiB.
func TestStatsFloodIsProtocolError(t *testing.T) {
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes)
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	for range maxStatsInWindow {
		src.send(&wire.Stats{Replayed: 1})
	}
	src.ping()
	src.send(&wire.Stats{Replayed: 1})
	src.expectError(wire.KindProtocol)

	big := dial(t, e.addr)
	big.hello(token("src", 2), false)
	f, err := wire.Encode(&wire.Stats{Metrics: []wire.ExtMetric{counter(strings.Repeat("x", 64<<10), 1)}})
	require.NoError(t, err)
	require.Greater(t, len(f.Payload), maxStatsBytes)
	require.NoError(t, wire.WriteFrame(big.conn, f))
	big.expectError(wire.KindProtocol)
}

// TestStatsInEverySession: a consumer-only node and a replica of a
// parallel node may send STATS at any time; it changes nothing of their
// streams and leases.
func TestStatsInEverySession(t *testing.T) {
	m, collect := testMetrics(t)
	nodes := pipeline(stream.ModeReplay)
	e := newTestEnv(t, nodes, withMetrics(m), pipeTopology(nodes))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	produce(src, payload(500, 1))
	sink := dial(t, e.addr)
	ack := sink.hello(token("sink", 1), false)
	require.Equal(t, []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureHistory}, ack.Features)
	sink.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 1)}})
	sink.grant(1 << 20)
	sink.waitInput(500)
	sink.waitInputEOS()
	sink.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 2)}})
	sink.send(&wire.EOS{Port: wire.InputPort, Bytes: 500})
	sink.ping()
	e.eventually(func() bool { return e.status("sink").InputPosition == 500 }, "sink consumed")
	v, _ := fvalue(collect(), names.ExtCounterMetric, extLabels("sink", "rows")...)
	require.Equal(t, float64(3), v)

	pnodes := parNodes(1, 100)
	pe := parEnv(t, pnodes, withMetrics(m), pipeTopology(pnodes))
	source(t, pe, payload(300, 2), true)
	r := dialReplica(t, pe, 0, 1)
	r.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("batches", 1)}})
	for i := range 3 {
		b := r.take()
		r.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("batches", 1)}})
		if i < 2 {
			r.run(b)
		} else {
			r.runLast(b)
		}
	}
	expect[wire.Finish](r)
	require.Equal(t, payload(300, 2), pe.parContent("output"))
	v, _ = fvalue(collect(), names.ExtCounterMetric, extLabels(parNode, "batches")...)
	require.Equal(t, float64(4), v)
}

// TestHelloAckListsFeatures: every HELLO_ACK lists the stats feature: of a
// replica, and of a node found complete.
func TestHelloAckListsFeatures(t *testing.T) {
	pe := parEnv(t, parNodes(1, 100))
	r := dial(t, pe.addr)
	r.send(&wire.Hello{Token: rtok(0, 1)})
	ack, ok := r.recv().(*wire.HelloAck)
	require.True(t, ok)
	require.NotNil(t, ack.Parallel)
	require.Equal(t, []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureHistory}, ack.Features)

	e := newTestEnv(t, pipeline(stream.ModeReplay))
	src := dial(t, e.addr)
	src.hello(token("src", 1), false)
	src.send(&wire.EOS{Port: out, Bytes: 0})
	src.ping()
	src.close()
	e.eventually(func() bool { return e.status("src").Done }, "src done")
	again := dial(t, e.addr)
	again.send(&wire.Hello{Token: token("src", 2)})
	ack, ok = again.recv().(*wire.HelloAck)
	require.True(t, ok)
	require.True(t, ack.Complete)
	require.Equal(t, []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureHistory}, ack.Features)
}

// extNodes is the number of nodes whose extension metric names are kept.
func (m *Metrics) extNodes() int {
	m.ext.mu.Lock()
	defer m.ext.mu.Unlock()
	return len(m.ext.nodes)
}

// nsAuth accepts tokens "<namespace>:<node>#<attempt>" for run testRun of
// any namespace; nsTopology gives every namespace's run the nodes.
type nsAuth struct{}

func (nsAuth) Authenticate(_ context.Context, tok string) (Identity, error) {
	ns, rest, ok1 := strings.Cut(tok, ":")
	node, n, ok2 := strings.Cut(rest, "#")
	attempt, err := strconv.Atoi(n)
	if !ok1 || !ok2 || err != nil {
		return Identity{}, errors.New("unknown token")
	}
	return Identity{Namespace: ns, RunUID: testRun, Node: node, Attempt: attempt}, nil
}

type nsTopology struct{ nodes []NodeSpec }

func (t nsTopology) Get(_ context.Context, ns, run string) (RunTopology, error) {
	return RunTopology{Namespace: ns, RunUID: run, Pipeline: testPipeline, Nodes: t.nodes}, nil
}

func withNamespaces(nodes []NodeSpec) func(*Config) {
	return func(c *Config) {
		c.Auth = nsAuth{}
		c.Topology = nsTopology{nodes}
	}
}
