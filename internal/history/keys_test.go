package history

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunKeyLayout(t *testing.T) {
	at := time.Date(2026, 12, 10, 23, 59, 59, 123456789, time.FixedZone("x", -3*3600)) // 2026-12-11 UTC
	r := Record{UID: "u-1", RecordedAt: at}
	require.Equal(t, "p/history/runs/day=2026-12-11/u-1/01796957999123456789.json", RunKey("p", r))

	at = time.Date(2026, 12, 10, 8, 0, 0, 5, time.UTC)
	r.RecordedAt = at
	require.Equal(t, "p/history/runs/day=2026-12-10/u-1/01796889600000000005.json", RunKey("p", r))
	require.Len(t, "01796889600000000005", 20)
	require.Equal(t, "p/history/runs/day=2026-12-10/", RunDayPrefix("p", at))
	require.Equal(t, "p/history/runs/day=2026-12-10/", RunDayPrefix("p", at.In(time.FixedZone("y", 3600))))

	require.Equal(t, "p/history/runs/compact/day=2026-12-10/hour=07-part-3.parquet", CompactKey("p", at, 7, 3))
	require.Equal(t, "p/history/mints/compact/day=2026-12-10/hour=07-part-3.parquet", MintCompactKey("p", at, 7, 3))
	require.Equal(t, "p/history/mints/day=2026-12-10/runnel-coordinator-0-42.ndjson", MintKey("p", at, "runnel-coordinator-0", 42))
}

// TestCostKeyLayout: cost chunks and their compacted parts sit beside the
// mints, by the UTC day of t.
func TestCostKeyLayout(t *testing.T) {
	at := time.Date(2026, 12, 10, 23, 30, 0, 0, time.FixedZone("x", 3*3600)) // 2026-12-10 20:30 UTC
	require.Equal(t, "p/history/cost/day=2026-12-10/runnel-coordinator-0-42.ndjson", CostKey("p", at, "runnel-coordinator-0", 42))
	require.Equal(t, "p/history/cost/compact/day=2026-12-10/hour=07-part-3.parquet", CostCompactKey("p", at, 7, 3))
}

func TestLogKeys(t *testing.T) {
	require.Equal(t, "p/history/logs/ns/u-1/fetch/000002/0/000000000017.ndjson",
		LogChunkKey("p", "ns", "u-1", "fetch", 2, "0", 17))
	require.Equal(t, "p/history/logs/ns/u-1/fetch/000002/0/merged-000000000001-000000000900.ndjson.zst",
		LogMergedKey("p", "ns", "u-1", "fetch", 2, "0", 1, 900))
	require.Equal(t, "p/history/samples/ns/u-1/fetch/000002/3/000000000017.ndjson",
		SampleKey("p", "ns", "u-1", "fetch", 2, "3", 17))
}

func TestSpanKey(t *testing.T) {
	require.Equal(t, "p/history/spans/ns/u/c-0-000000000042.ndjson", SpanKey("p", "ns", "u", "c-0", 42))
	require.Equal(t, "p/history/spans/ns/u/", SpanRunDir("p", "ns", "u"))
}
