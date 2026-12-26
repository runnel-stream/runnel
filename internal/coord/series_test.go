package coord

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"runnel.stream/runnel/internal/stream"
)

// allSeries is the number of series of every metric of every scope.
func allSeries(rm metricdata.ResourceMetrics) int {
	seen := map[string]bool{}
	n := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if !seen[m.Name] {
				seen[m.Name] = true
				n += len(pointSets(rm, m.Name)) // every scope's
			}
		}
	}
	return n
}

// TestSeriesForRuns measures the series of one pipeline after 1, 50 and
// 500 runs, each held, finished and evicted in turn, with the run label off
// and on (docs/measurements/2026-plan-5.md). Off, the number does not grow
// with the runs; on, every run leaves the series of its counters behind.
func TestSeriesForRuns(t *testing.T) {
	if testing.Short() {
		t.Skip("500 runs")
	}
	checkpoints := []int{1, 50, 500}
	for _, label := range []bool{false, true} {
		t.Run(fmt.Sprintf("run label %v", label), func(t *testing.T) {
			m, collect := testMetricsWith(t, label)
			e := newTestEnv(t, nil, withMetrics(m), pipeRuns(pipeline(stream.ModeReplay)))
			var runSeries, total []int
			done := 0
			for _, upTo := range checkpoints {
				for ; done < upTo; done++ {
					runOnce(t, e, fmt.Sprintf("run-%d", done), nil)
				}
				rm := collect()
				runSeries = append(runSeries, seriesCount(rm))
				total = append(total, allSeries(rm))
				t.Logf("run label %v: after %d runs: %d series of streams, nodes and batches; %d series in all",
					label, upTo, runSeries[len(runSeries)-1], total[len(total)-1])
			}
			if !label {
				require.Equal(t, runSeries[0], runSeries[1])
				require.Equal(t, runSeries[0], runSeries[2])
				return
			}
			require.Greater(t, runSeries[1], runSeries[0])
			require.Greater(t, runSeries[2], runSeries[1])
		})
	}
}
