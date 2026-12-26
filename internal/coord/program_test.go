package coord

import (
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// runMetrics is the program metrics RunStatus reports for node of the test
// run; nil when the run or the node has none.
func (e *testEnv) runMetrics(node string) map[string]float64 {
	st, ok := e.srv.RunStatus(testNS, testRun)
	if !ok {
		return nil
	}
	return st[node].Metrics
}

// TestStatsMetricsAggregate: the program metrics of a run's node, as
// RunStatus reports them, are its counters summed over its replicas and
// attempts and its gauges' last value, kept without the metrics
// instruments.
func TestStatsMetricsAggregate(t *testing.T) {
	pnodes := parNodes(2, 100)
	pe := parEnv(t, pnodes, pipeTopology(pnodes))
	source(t, pe, payload(300, 2), false)
	a := dialReplica(t, pe, 0, 1)
	b := dialReplica(t, pe, 1, 1)
	a.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 10), gauge("depth", 3)}})
	pe.eventually(func() bool { return pe.runMetrics(parNode)["rows"] == 10 }, "first replica's counter")
	b.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 5), gauge("depth", 7)}})
	pe.eventually(func() bool { return pe.runMetrics(parNode)["rows"] == 15 }, "counters summed over replicas")
	require.Equal(t, map[string]float64{"rows": 15, "depth": 7}, pe.runMetrics(parNode))

	e := newTestEnv(t, pipeline(stream.ModeReplay), pipeTopology(pipeline(stream.ModeReplay)))
	c1 := dial(t, e.addr)
	c1.hello(token("src", 1), false)
	c1.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("Rows", 4), gauge("depth", 9)}})
	c1.ping()
	c2 := dial(t, e.addr)
	c2.hello(token("src", 2), false)
	c2.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 6), gauge("depth", 2)}})
	c2.ping()
	require.Equal(t, map[string]float64{"rows": 10, "depth": 2}, e.runMetrics("src"),
		"counters summed over attempts, under the reduced name; the gauge is the last value")
	require.Nil(t, e.runMetrics("sink"))
}

// TestStatsMetricsBounds: values that cannot be kept are left out, and a
// node keeps at most names.MaxExtMetricNames names.
func TestStatsMetricsBounds(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), pipeTopology(pipeline(stream.ModeReplay)))
	c := dial(t, e.addr)
	c.hello(token("src", 1), false)
	ms := []wire.ExtMetric{counter("neg", -1), counter(names.ExtDroppedName, 3), {Name: "odd", Kind: "histogram", Value: 1}}
	for i := range names.MaxExtMetricNames + 5 {
		ms = append(ms, counter("n"+string(rune('a'+i/26))+string(rune('a'+i%26)), 1))
	}
	c.send(&wire.Stats{Metrics: ms})
	c.ping()
	got := e.runMetrics("src")
	require.Len(t, got, names.MaxExtMetricNames)
	require.NotContains(t, got, "neg")
	require.NotContains(t, got, names.ExtDroppedName)
	require.NotContains(t, got, "odd")
}

// TestStatsMetricsKeptUntilRelease: a run evicted from memory (idle, or
// moved and back) keeps its counters when it is loaded again; its release
// drops them.
func TestStatsMetricsKeptUntilRelease(t *testing.T) {
	e := newTestEnv(t, pipeline(stream.ModeReplay), pipeTopology(pipeline(stream.ModeReplay)))
	c1 := dial(t, e.addr)
	c1.hello(token("src", 1), false)
	c1.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 4)}})
	c1.ping()
	require.NoError(t, e.srv.Evict(t.Context(), testNS, testRun))
	c2 := dial(t, e.addr)
	c2.hello(token("src", 2), false)
	c2.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 1)}})
	c2.ping()
	require.Equal(t, map[string]float64{"rows": 5}, e.runMetrics("src"))
	require.NoError(t, e.srv.Release(t.Context(), testNS, testRun, nil))
	e.srv.progMu.Lock()
	defer e.srv.progMu.Unlock()
	require.Empty(t, e.srv.progs, "released: the metrics are dropped")
}
