package query

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testdata holds objects written by internal/history itself (Writer.PutRun,
// Writer.PutMints and Compact, into a memory store), keys relative to the
// store prefix:
//
//	json/     the run records of 2026-12-09 hour 07 (u1: full at 07:10,
//	          slim at 07:20; u2: full at 07:15) and a mint chunk of two
//	          mints, as written, before compaction;
//	compact/  the Parquet parts Compact made of them (runs and mints);
//	later/    a slim record of u1 at 08:05, not compacted.
//
// and cost points (Writer.PutCost and Compact), chunks c-<seq>:
//
//	cost-json/     c-1 (hour 07: nine points of 07:00 and 07:01, among
//	               them an unpriced one and two ticks), c-2 (a retried
//	               write: two points of c-1 again), c-3 (hour 08: two
//	               points) and c-4 (a retry of c-3), as written;
//	cost-compact/  hour 07 compacted: part-0 holds c-1, part-1 c-2
//	               (written after part-0, as a late chunk is).

// cacheFrom copies the trees testdata/<set>/ of sets into a new cache
// directory and returns it with the keys copied.
func cacheFrom(t testing.TB, sets ...string) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	var keys []string
	for _, set := range sets {
		root := filepath.Join("testdata", set)
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			dst := filepath.Join(dir, rel)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			keys = append(keys, filepath.ToSlash(rel))
			return os.WriteFile(dst, data, 0o644)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return dir, keys
}

func openTestDB(t testing.TB, dir string, keys []string) *DB {
	t.Helper()
	db, err := OpenDB(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Apply(keys, nil); err != nil {
		t.Fatal(err)
	}
	return db
}

// rows runs q and returns each row as its values joined by " | ".
func rows(t testing.TB, db *DB, q string) []string {
	t.Helper()
	res, err := db.Query(context.Background(), q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	var out []string
	for _, r := range res.Rows {
		parts := make([]string, len(r))
		for i, v := range r {
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, " | "))
	}
	return out
}

func TestRunsViewNewestWins(t *testing.T) {
	dir, keys := cacheFrom(t, "compact")
	db := openTestDB(t, dir, keys)
	const q = `SELECT uid, phase, message, params, pipelineSpec, resolved, recordedAt::VARCHAR FROM runs ORDER BY uid`
	got := rows(t, db, q)
	want := []string{
		// u1: slim (07:20, running) is newer than full (07:10): phase from
		// the slim, spec and params from the full.
		`u1 | running | m-running | {"n":1,"s":"x"} | {"nodes":null} | [{"id":"a","image":""}] | 2026-12-09 07:20:00.987654321`,
		`u2 | succeeded | <nil> | {"n":1,"s":"x"} | {"nodes":null} | [{"id":"a","image":""}] | 2026-12-09 07:15:00.000000001`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// A newer slim record in JSON, not compacted yet, wins over Parquet.
	later, laterKeys := cacheFrom(t, "later")
	for _, k := range laterKeys {
		data, err := os.ReadFile(filepath.Join(later, k))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, k)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, k), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Apply(laterKeys, nil); err != nil {
		t.Fatal(err)
	}
	got = rows(t, db, q)
	if got[0] != `u1 | succeeded | m-succeeded | {"n":1,"s":"x"} | {"nodes":null} | [{"id":"a","image":""}] | 2026-12-09 08:05:00.000000042` {
		t.Fatalf("u1 after the later record: %s", got[0])
	}
	if n := rows(t, db, `SELECT count(*) FROM run_records`); n[0] != "4" {
		t.Fatalf("run_records: %v", n)
	}
	// Removed (compacted elsewhere): back to the Parquet's newest.
	if err := db.Apply(nil, laterKeys); err != nil {
		t.Fatal(err)
	}
	if got := rows(t, db, q); !strings.HasPrefix(got[0], "u1 | running |") {
		t.Fatalf("u1 after removal: %s", got[0])
	}
}

func TestRunsViewDedup(t *testing.T) {
	const q = `SELECT * FROM run_records ORDER BY uid, recordedAt`
	pdir, pkeys := cacheFrom(t, "compact")
	jdir, jkeys := cacheFrom(t, "json")
	bdir, bkeys := cacheFrom(t, "compact", "json")
	parquet := rows(t, openTestDB(t, pdir, pkeys), q)
	json := rows(t, openTestDB(t, jdir, jkeys), q)
	both := openTestDB(t, bdir, bkeys)
	if len(parquet) != 3 {
		t.Fatalf("parquet rows: %v", parquet)
	}
	// The same records read from JSON and from Parquet are the same rows,
	// every column alike.
	if strings.Join(parquet, "\n") != strings.Join(json, "\n") {
		t.Fatalf("parquet\n%s\njson\n%s", strings.Join(parquet, "\n"), strings.Join(json, "\n"))
	}
	// In both: one row each.
	if got := rows(t, both, q); strings.Join(got, "\n") != strings.Join(parquet, "\n") {
		t.Fatalf("both\n%s", strings.Join(got, "\n"))
	}
	if got := rows(t, both, `SELECT count(*) FROM runs`); got[0] != "2" {
		t.Fatalf("runs: %v", got)
	}
	// Types as the Parquet has them; nanoseconds kept.
	res, err := both.Query(context.Background(), `SELECT recordedAt, createdAt, params, "full", pipelineGeneration FROM run_records LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, c := range res.Columns {
		types = append(types, c.Type)
	}
	if strings.Join(types, ",") != "TIMESTAMP_NS,TIMESTAMP_NS,VARCHAR,BOOLEAN,BIGINT" {
		t.Fatalf("types %v", types)
	}
	if got := rows(t, both, `SELECT epoch_ns(recordedAt) FROM run_records WHERE uid = 'u1' ORDER BY 1`); strings.Join(got, ",") != "1796800200123456789,1796800800987654321" {
		t.Fatalf("recordedAt nanos %v", got)
	}
}

func TestMintsView(t *testing.T) {
	const q = `SELECT * FROM mints ORDER BY ts`
	pdir, pkeys := cacheFrom(t, "compact")
	jdir, jkeys := cacheFrom(t, "json")
	bdir, bkeys := cacheFrom(t, "compact", "json")
	parquet := rows(t, openTestDB(t, pdir, pkeys), q)
	json := rows(t, openTestDB(t, jdir, jkeys), q)
	both := rows(t, openTestDB(t, bdir, bkeys), q)
	if len(parquet) != 2 {
		t.Fatalf("parquet mints: %v", parquet)
	}
	if strings.Join(parquet, "\n") != strings.Join(json, "\n") || strings.Join(both, "\n") != strings.Join(parquet, "\n") {
		t.Fatalf("parquet\n%s\njson\n%s\nboth\n%s", strings.Join(parquet, "\n"), strings.Join(json, "\n"), strings.Join(both, "\n"))
	}
	if got := rows(t, openTestDB(t, jdir, jkeys), `SELECT epoch_ns(ts) FROM mints ORDER BY 1 LIMIT 1`); got[0] != fmt.Sprint(time.Date(2026, 12, 9, 7, 11, 0, 5, time.UTC).UnixNano()) {
		t.Fatalf("mint ts %v", got)
	}
}

// Empty cache: the views exist and are empty.
func TestViewsEmpty(t *testing.T) {
	db := openTestDB(t, t.TempDir(), nil)
	for _, v := range []string{"runs", "run_records", "mints", "cost"} {
		if got := rows(t, db, "SELECT count(*) FROM "+v); got[0] != "0" {
			t.Fatalf("%s: %v", v, got)
		}
	}
}

// TestJSONUnderDeployedMemoryLimit: the JSON records and mints are
// inserted under the memory limit the console's Deployment gives
// (--memory-limit=512MB, deploy/base/console.yaml): read_json's buffer
// (twice its maximum object size) fits in it.
func TestJSONUnderDeployedMemoryLimit(t *testing.T) {
	dir, keys := cacheFrom(t, "json")
	db, err := OpenDB(dir, "512MB")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Apply(keys, nil); err != nil {
		t.Fatal(err)
	}
	if n := rows(t, db, `SELECT count(*) FROM run_records`); n[0] == "0" {
		t.Fatalf("run_records: %v", n)
	}
}

// TestCostView: compacted and JSON cost points read as one table, a chunk
// in both counted once (its Parquet row kept), and the points of a
// retried write (the same points in two chunks) counted once, in JSON, in
// Parquet and across both.
func TestCostView(t *testing.T) {
	const q = `SELECT * FROM cost ORDER BY ts, line, machine NULLS FIRST, run NULLS FIRST, project`
	const sumP = `SELECT sum(amountMicros) FROM cost WHERE project = 'p'`
	jdir, jkeys := cacheFrom(t, "cost-json")
	pdir, pkeys := cacheFrom(t, "cost-compact")
	bdir, bkeys := cacheFrom(t, "cost-compact", "cost-json")
	jdb := openTestDB(t, jdir, jkeys)
	pdb := openTestDB(t, pdir, pkeys)
	bdb := openTestDB(t, bdir, bkeys)
	// Across both: c-1 compacted (part-0), its retry c-2 in JSON only.
	var across []string
	for _, k := range bkeys {
		if strings.HasSuffix(k, "hour=07-part-0.parquet") || strings.HasSuffix(k, "/c-2.ndjson") {
			across = append(across, k)
		}
	}
	if len(across) != 2 {
		t.Fatalf("across keys %v", across)
	}
	adb := openTestDB(t, bdir, across)

	json, parquet, both, acrossRows := rows(t, jdb, q), rows(t, pdb, q), rows(t, bdb, q), rows(t, adb, q)
	// c-1's nine points of hour 07, and the two of hour 08.
	if len(json) != 11 {
		t.Fatalf("json cost\n%s", strings.Join(json, "\n"))
	}
	// Hour 07 from Parquet: the same rows as from JSON, every column alike.
	if strings.Join(parquet, "\n") != strings.Join(json[:9], "\n") {
		t.Fatalf("parquet\n%s\njson\n%s", strings.Join(parquet, "\n"), strings.Join(json, "\n"))
	}
	// Both: hour 07 from Parquet and hour 08 from JSON.
	if strings.Join(both, "\n") != strings.Join(json, "\n") {
		t.Fatalf("both\n%s", strings.Join(both, "\n"))
	}
	if strings.Join(acrossRows, "\n") != strings.Join(parquet, "\n") {
		t.Fatalf("across\n%s", strings.Join(acrossRows, "\n"))
	}
	// Project p: 1000 + 700 (07:00, m2 unpriced) + 1000 (07:01) + 1000 (08:00).
	for name, db := range map[string]*DB{"json": jdb, "both": bdb} {
		if got := rows(t, db, sumP); got[0] != "3700" {
			t.Fatalf("%s: sum of p %v", name, got)
		}
	}
	for name, db := range map[string]*DB{"parquet": pdb, "across": adb} {
		if got := rows(t, db, sumP); got[0] != "2700" {
			t.Fatalf("%s: sum of p %v", name, got)
		}
	}

	// A tick: no machine, no amount; spot false and machineSeconds 0, not
	// NULL; absent strings NULL, from JSON and from Parquet alike.
	const tickQ = `SELECT epoch_ns(ts), line, project, run, machine, machineGroup, spot, machineSeconds, amountMicros, currency FROM cost WHERE line = 'tick' ORDER BY ts`
	wantTicks := []string{
		fmt.Sprint(time.Date(2026, 12, 9, 7, 0, 0, 0, time.UTC).UnixNano()) + " | tick | <nil> | <nil> | <nil> | <nil> | false | 0 | <nil> | <nil>",
		fmt.Sprint(time.Date(2026, 12, 9, 7, 1, 0, 0, time.UTC).UnixNano()) + " | tick | <nil> | <nil> | <nil> | <nil> | false | 0 | <nil> | <nil>",
	}
	for name, db := range map[string]*DB{"json": jdb, "parquet": pdb} {
		got := rows(t, db, tickQ)
		if strings.Join(got[:2], "\n") != strings.Join(wantTicks, "\n") {
			t.Fatalf("%s ticks\n%s", name, strings.Join(got, "\n"))
		}
	}
	// Unpriced is NULL, not 0.
	if got := rows(t, pdb, `SELECT machineGroup, amountMicros, machineSeconds, spot FROM cost WHERE machine = 'm2'`); strings.Join(got, ",") != "<nil> | <nil> | 60 | false" {
		t.Fatalf("unpriced %v", got)
	}

	// Columns and types, in order.
	res, err := bdb.Query(context.Background(), `SELECT * FROM cost LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	var cols []string
	for _, c := range res.Columns {
		cols = append(cols, c.Name+" "+c.Type)
	}
	want := "ts TIMESTAMP_NS,line VARCHAR,project VARCHAR,environment VARCHAR,pipeline VARCHAR,queue VARCHAR,run VARCHAR," +
		"machine VARCHAR,machineGroup VARCHAR,instanceType VARCHAR,spot BOOLEAN,spotLabel VARCHAR,zone VARCHAR," +
		"machineSeconds DOUBLE,amountMicros BIGINT,currency VARCHAR"
	if strings.Join(cols, ",") != want {
		t.Fatalf("columns\n%s\nwant\n%s", strings.Join(cols, ","), want)
	}

	// Removed (compacted elsewhere): hour 08 gone from both.
	var hour08 []string
	for _, k := range bkeys {
		if strings.HasSuffix(k, "/c-3.ndjson") || strings.HasSuffix(k, "/c-4.ndjson") {
			hour08 = append(hour08, k)
		}
	}
	if err := bdb.Apply(nil, hour08); err != nil {
		t.Fatal(err)
	}
	if got := rows(t, bdb, sumP); got[0] != "2700" {
		t.Fatalf("after removing hour 08: %v", got)
	}
}

// TestCostViewPlan: the de-duplication of cost is a hash aggregate, and a
// query of a ts range needs no sort or window over the whole table (the
// range is filtered below it).
func TestCostViewPlan(t *testing.T) {
	dir, keys := cacheFrom(t, "cost-compact", "cost-json")
	db := openTestDB(t, dir, keys)
	var plan strings.Builder
	const where = ` FROM cost WHERE ts >= TIMESTAMP_NS '2026-12-09 07:01:00' AND ts < TIMESTAMP_NS '2026-12-09 07:02:00'`
	// 07:01: r1 on m1 (in c-1 and c-2), the tick (likewise), r9.
	if got := rows(t, db, `SELECT count(*), sum(amountMicros)`+where); got[0] != "3 | 6000" {
		t.Fatalf("07:01: %v", got)
	}
	r, err := db.db.Query(`EXPLAIN SELECT sum(amountMicros)` + where)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for r.Next() {
		var k, v string
		if err := r.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(v)
	}
	p := plan.String()
	for _, bad := range []string{"WINDOW", "ORDER_BY", "TOP_N"} {
		if strings.Contains(p, bad) {
			t.Fatalf("plan has %s:\n%s", bad, p)
		}
	}
	if !strings.Contains(p, "HASH_GROUP_BY") && !strings.Contains(p, "Hash Group By") {
		t.Fatalf("plan has no hash aggregate:\n%s", p)
	}
	t.Logf("plan:\n%s", p)
}
