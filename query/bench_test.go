package query

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// BenchmarkRunsViewMillion: 1,000,000 compacted runs (two records each,
// a full and a newer slim, in 24 hourly parts of a day), the runs view
// read whole. The target is under 1 s; it is not a gate.
func BenchmarkRunsViewMillion(b *testing.B) {
	dir := b.TempDir()
	keys := writeMillion(b, dir, 1_000_000)
	db := openTestDB(b, dir, keys)
	ctx := context.Background()
	for _, q := range []string{
		"SELECT count(*) FROM runs",
		"SELECT uid, phase, recordedAt FROM runs ORDER BY recordedAt DESC LIMIT 50",
		"SELECT phase, count(*) FROM runs GROUP BY phase",
	} {
		b.Run(q, func(b *testing.B) {
			for b.Loop() {
				start := time.Now()
				if _, err := db.Query(ctx, q); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(time.Since(start).Milliseconds()), "ms/query")
			}
		})
	}
}

// writeMillion writes n runs as 24 Parquet parts, with the columns,
// types and JSON strings of the compactor's, and returns their keys.
func writeMillion(b *testing.B, dir string, n int) []string {
	b.Helper()
	gen, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatal(err)
	}
	defer gen.Close()
	var keys []string
	per := n / 24
	for h := 0; h < 24; h++ {
		key := fmt.Sprintf("history/runs/compact/day=2026-12-09/hour=%02d-part-0.parquet", h)
		p := filepath.Join(dir, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			b.Fatal(err)
		}
		q := fmt.Sprintf(`COPY (
			SELECT 1::BIGINT AS v, 'uid-' || (i + %[1]d) AS uid, 'run-' || i AS name, 'ns' AS namespace,
				'proj' AS project, 'dev' AS environment, 'p' AS pipeline,
				CASE WHEN f THEN 3 END::BIGINT AS pipelineGeneration,
				CASE WHEN f THEN 'pending' ELSE (['running','succeeded','failed'])[1 + i %% 3] END AS phase,
				NULL::VARCHAR AS message, NULL::VARCHAR AS summary, NULL::VARCHAR AS failureClass,
				NULL::VARCHAR AS failedNode, NULL::VARCHAR AS rerunOf, NULL::VARCHAR AS startNode,
				NOT f AS final, f AS "full",
				make_timestamp_ns(%[3]d + i * 1000) AS createdAt, make_timestamp_ns(%[3]d + i * 1000) AS startedAt,
				NULL::TIMESTAMP_NS AS endedAt,
				make_timestamp_ns(%[3]d + i * 1000 + CASE WHEN f THEN 1 ELSE 2 END) AS recordedAt,
				CASE WHEN f THEN '{"n":1}' END AS params, '{"team":"x"}' AS labels,
				CASE WHEN f THEN '{"nodes":[{"id":"a","rill":"router"}]}' END AS pipelineSpec,
				CASE WHEN f THEN '[{"id":"a","image":"x"}]' END AS resolved,
				'[{"id":"a","phase":"Running","attempt":1,"restarts":0}]' AS nodes,
				'{"via":"console"}' AS startedBy
			FROM range(%[2]d) t(i), (VALUES (true), (false)) s(f)
			ORDER BY uid, recordedAt
		) TO '%[4]s' (FORMAT parquet, COMPRESSION zstd)`, h*per, per, time.Date(2026, 12, 9, h, 0, 0, 0, time.UTC).UnixNano(), p)
		if _, err := gen.Exec(q); err != nil {
			b.Fatal(err)
		}
		keys = append(keys, key)
	}
	return keys
}

// BenchmarkCostViewMillion: 1,000,000 compacted cost points of a day (24
// hourly parts, 100 machines, 694 points a minute; the last hour written
// twice, as a retried write leaves it, in a second part of other chunk
// names), the cost view aggregated as the console's cost API does. Not a
// gate.
func BenchmarkCostViewMillion(b *testing.B) {
	dir := b.TempDir()
	keys := writeCostMillion(b, dir, 1_000_000)
	db := openTestDB(b, dir, keys)
	ctx := context.Background()
	// The second part of the last hour is counted once.
	if got := rows(b, db, "SELECT count(*) FROM cost"); got[0] != fmt.Sprint(1_000_000/24*24) {
		b.Fatalf("cost rows: %v", got)
	}
	for _, q := range []string{
		"SELECT count(*), sum(amountMicros) FROM cost",
		"SELECT project, sum(amountMicros), sum(machineSeconds) FROM cost GROUP BY project",
		"SELECT time_bucket(INTERVAL 1 HOUR, ts) AS t, sum(amountMicros) FROM cost WHERE project = 'p3' GROUP BY t",
		"SELECT sum(amountMicros) FROM cost WHERE ts >= TIMESTAMP_NS '2026-12-09 23:45:00'",
	} {
		b.Run(q, func(b *testing.B) {
			for b.Loop() {
				start := time.Now()
				if _, err := db.Query(ctx, q); err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(time.Since(start).Milliseconds()), "ms/query")
			}
		})
	}
}

// writeCostMillion writes n cost points as 24 Parquet parts, with the
// columns and types of the compactor's, and the last hour again as a
// second part, and returns their keys.
func writeCostMillion(b *testing.B, dir string, n int) []string {
	b.Helper()
	gen, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatal(err)
	}
	defer gen.Close()
	var keys []string
	per := n / 24
	day := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	write := func(h, part int) {
		key := fmt.Sprintf("history/cost/compact/day=2026-12-09/hour=%02d-part-%d.parquet", h, part)
		p := filepath.Join(dir, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			b.Fatal(err)
		}
		q := fmt.Sprintf(`COPY (
			SELECT 1::BIGINT AS v, make_timestamp_ns(%[3]d + (i * 60 // %[2]d) * 60000000000) AS ts, 'project' AS line,
				'p' || (i %% 10) AS project, 'dev' AS environment, 'pl' AS pipeline, 'q' AS queue,
				'r' || (i %% 700) AS run, 'm' || (i %% 100) AS machine, 'g' AS machineGroup,
				'n2-standard-4' AS instanceType, i %% 2 = 0 AS spot, NULL::VARCHAR AS spotLabel, 'z' AS zone,
				8.5::DOUBLE AS machineSeconds, 1234::BIGINT AS amountMicros, 'USD' AS currency,
				'c-' || %[4]d || '-' || (i // 10000) || '.ndjson' AS chunk
			FROM range(%[2]d) t(i)
		) TO '%[5]s' (FORMAT parquet, COMPRESSION zstd)`, h*per, per, day.Add(time.Duration(h)*time.Hour).UnixNano(), part, p)
		if _, err := gen.Exec(q); err != nil {
			b.Fatal(err)
		}
		keys = append(keys, key)
	}
	for h := 0; h < 24; h++ {
		write(h, 0)
	}
	write(23, 1)
	return keys
}
