package coord

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// testMetricsLimit is testMetrics with the SDK's series limit per
// instrument set to limit.
func testMetricsLimit(t *testing.T, limit int) (*Metrics, func() metricdata.ResourceMetrics) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithCardinalityLimit(limit))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	m, err := NewMetrics(mp, false)
	require.NoError(t, err)
	return m, func() metricdata.ResourceMetrics {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		return rm
	}
}

// overflowKey is the attribute the SDK records a measurement under once an
// instrument has as many series as its limit.
const overflowKey = attribute.Key("otel.metric.overflow")

// overflowScopes returns the scopes that hold an overflow series, by
// metric.
func overflowScopes(rm metricdata.ResourceMetrics) map[string][]string {
	out := map[string][]string{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			var sets []attribute.Set
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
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
			case metricdata.Gauge[int64]:
				for _, p := range d.DataPoints {
					sets = append(sets, p.Attributes)
				}
			}
			for _, s := range sets {
				if _, ok := s.Value(overflowKey); ok {
					out[m.Name] = append(out[m.Name], sm.Scope.Name)
				}
			}
		}
	}
	return out
}

// manyNodes serves namespace "a" a run of count nodes n0.. that only
// produce, and every other namespace the test pipeline.
type manyNodes struct{ count int }

func (t manyNodes) Get(_ context.Context, ns, run string) (RunTopology, error) {
	nodes := pipeline(stream.ModeReplay)
	if ns == "a" {
		nodes = nil
		for i := range t.count {
			nodes = append(nodes, NodeSpec{ID: fmt.Sprintf("n%d", i), Mode: stream.ModeReplay, Outputs: []string{"output"}})
		}
	}
	return RunTopology{Namespace: ns, RunUID: run, Pipeline: testPipeline, Nodes: nodes}, nil
}

// TestNamespaceCannotExhaustAnother: namespace a goes beyond the series
// limit of the extension counter and of a stream counter; namespace b's
// new series are still exported with their labels and values, and every
// overflow series is a's.
func TestNamespaceCannotExhaustAnother(t *testing.T) {
	const limit = 50
	m, collect := testMetricsLimit(t, limit)
	e := newTestEnv(t, nil, withMetrics(m), func(c *Config) {
		c.Auth = nsAuth{}
		c.Topology = manyNodes{count: limit + 10}
	})
	var names64 []wire.ExtMetric
	for i := range names.MaxExtMetricNames {
		names64 = append(names64, counter(fmt.Sprintf("x%d", i), 1))
	}
	for i := range limit + 10 {
		c := dial(t, e.addr)
		c.hello(fmt.Sprintf("a:n%d#1", i), false)
		c.sendData(out, 0, payload(10, 1))
		c.waitAck(out, 10)
		if i == 0 {
			c.send(&wire.Stats{Metrics: names64})
		}
		c.ping()
	}

	b := dial(t, e.addr)
	b.hello("b:src#1", false)
	b.sendData(out, 0, payload(20, 2))
	b.waitAck(out, 20)
	b.send(&wire.Stats{Metrics: []wire.ExtMetric{counter("rows", 3), gauge("depth", 4)}})
	b.ping()

	rm := collect()
	bNode := []string{attrNamespace, "b", attrNode, "src"}
	v, ok := fvalue(rm, names.ExtCounterMetric, append(bNode, names.LabelExtName, "rows")...)
	require.True(t, ok, "b's extension counter")
	require.Equal(t, float64(3), v)
	v, ok = fvalue(rm, names.ExtGaugeMetric, append(bNode, names.LabelExtName, "depth")...)
	require.True(t, ok, "b's extension gauge")
	require.Equal(t, float64(4), v)
	n, ok := value(rm, metricStreamReceived, append(bNode, attrPort, "output")...)
	require.True(t, ok, "b's stream")
	require.Equal(t, int64(20), n)

	over := overflowScopes(rm)
	require.NotEmpty(t, over[names.ExtCounterMetric], "a went beyond the limit")
	require.NotEmpty(t, over[metricStreamReceived], "a went beyond the limit")
	for metric, scopes := range over {
		for _, s := range scopes {
			require.Equal(t, names.MeterScopeNamespacePrefix+"a", s, metric)
		}
	}
}
