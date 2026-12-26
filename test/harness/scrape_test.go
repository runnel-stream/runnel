package harness

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// sampleScrape is what a coordinator's metrics endpoint serves, cut down:
// the store request histogram with its scope labels, and a counter whose
// label value holds an escaped quote, a comma and a brace.
const sampleScrape = `# HELP runnel_store_request_duration_seconds Duration of object store requests.
# TYPE runnel_store_request_duration_seconds histogram
runnel_store_request_duration_seconds_bucket{op="get",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="ok",le="0.005"} 3
runnel_store_request_duration_seconds_sum{op="get",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="ok"} 0.25
runnel_store_request_duration_seconds_count{op="get",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="ok"} 40
runnel_store_request_duration_seconds_count{op="get",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="not_found"} 2
runnel_store_request_duration_seconds_count{op="head",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="ok"} 7
runnel_store_request_duration_seconds_count{op="put",otel_scope_name="runnel.stream/runnel/internal/coord",otel_scope_schema_url="",otel_scope_version="",outcome="ok"} 1.5e+03
runnel_stream_delivered_bytes_total{consumer="sink",namespace="runnel-e2e",node="gen",otel_scope_name="runnel.stream/runnel/internal/coord",pipeline="",port="output"} 1048576
runnel_stream_delivered_bytes_total{consumer="odd \"x\", {y}",namespace="runnel-e2e",node="gen",port="output"} 5 1700000000000
runnel_stream_delivered_bytes_total_extra{consumer="sink"} 99
`

func TestScrapeSum(t *testing.T) {
	sum := func(metric string, match map[string]string) float64 {
		t.Helper()
		v, err := ScrapeSum(sampleScrape, metric, match)
		require.NoError(t, err)
		return v
	}
	const delivered = "runnel_stream_delivered_bytes_total"
	require.Equal(t, 1048576.0, sum(delivered, map[string]string{"consumer": "sink"}), "a name that only starts with metric is another metric")
	require.Equal(t, 5.0, sum(delivered, map[string]string{"consumer": `odd "x", {y}`}), "escaped label value; the timestamp is not the value")
	require.Equal(t, 1048581.0, sum(delivered, nil), "no labels to match: every sample")
	require.Equal(t, 0.0, sum(delivered, map[string]string{"consumer": "nobody"}), "no sample matches")
	const count = "runnel_store_request_duration_seconds_count"
	require.Equal(t, 42.0, sum(count, map[string]string{"op": "get"}), "summed over outcomes; scope labels ignored")
	require.Equal(t, 0.0, sum("runnel_absent", nil))

	_, err := ScrapeSum(`m{a="b} 1`, "m", nil)
	require.Error(t, err, "unterminated label value")
	_, err = ScrapeSum(`m{a="b"} x`, "m", nil)
	require.Error(t, err, "value is not a number")
}

func TestStoreRequestsOf(t *testing.T) {
	got, err := StoreRequestsOf(sampleScrape)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"get": 42, "head": 7, "put": 1500}, got)
}
