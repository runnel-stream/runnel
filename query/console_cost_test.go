package query

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// consoleCostGolden is the cost SQL of the console (internal/console/api,
// cost_golden_test.go renders it with fixed arguments).
const consoleCostGolden = "../internal/console/api/testdata/cost-sql.golden.json"

// costT is the first minute of the fixture, as the golden's arguments
// expect.
var costT = time.Date(2026, 12, 9, 7, 0, 0, 0, time.UTC)

// fixPoint is a cost point of the fixture; "" leaves a field out, and
// micros < 0 leaves amountMicros out (unpriced).
type fixPoint struct {
	min                                                             int
	line, project, env, pipeline, queue, run, machine, group, itype string
	spot                                                            bool
	label, zone                                                     string
	secs                                                            float64
	micros                                                          int64
	currency                                                        string
}

func (p fixPoint) json() map[string]any {
	m := map[string]any{"v": 1, "ts": costT.Add(time.Duration(p.min) * time.Minute).Format(time.RFC3339), "line": p.line}
	for k, v := range map[string]string{"project": p.project, "environment": p.env, "pipeline": p.pipeline, "queue": p.queue,
		"run": p.run, "machine": p.machine, "machineGroup": p.group, "instanceType": p.itype, "spotLabel": p.label,
		"zone": p.zone, "currency": p.currency} {
		if v != "" {
			m[k] = v
		}
	}
	if p.spot {
		m["spot"] = true
	}
	if p.secs != 0 {
		m["machineSeconds"] = p.secs
	}
	if p.micros >= 0 && p.line != "tick" {
		m["amountMicros"] = p.micros
	}
	return m
}

// costMinutes are the minutes the meter ran: 0-9 and 15-19 (a hole of
// five).
func costMinutes() []int {
	var out []int
	for m := range 20 {
		if m < 10 || m >= 15 {
			out = append(out, m)
		}
	}
	return out
}

const spotLabel = "cloud.google.com/gke-spot=true"

// costFixture is, for each metered minute m: a tick; project p (dev, pl,
// queue q1) on m1 for 30 s at 500 micros, its run r<m%5+1>; project p2
// (prod, etl, no queue, run x1) on m2, unpriced, 30 s; system on m1 20 s
// at 300; idle on m3 60 s at 1000 and on m1 10 s at 200; in minutes 0-4,
// idle on m4 (m1's kind) 60 s at 600. Minute 1 adds run r6 of q1 on m1,
// 5 s at 100. Priced points of minute 19 are in EUR, the others USD.
// m1 and m4: n2-standard-4, spot, z1, group g1; m3: n2-standard-4, z2,
// g1; m2: e2-small, z1, unpriced.
func costFixture() []fixPoint {
	var out []fixPoint
	for _, m := range costMinutes() {
		cur := "USD"
		if m == 19 {
			cur = "EUR"
		}
		m1 := fixPoint{min: m, machine: "m1", group: "g1", itype: "n2-standard-4", spot: true, label: spotLabel, zone: "z1", currency: cur}
		p := m1
		p.line, p.project, p.env, p.pipeline, p.queue, p.run, p.secs, p.micros = "project", "p", "dev", "pl", "q1", fmt.Sprintf("r%d", m%5+1), 30, 500
		sys := m1
		sys.line, sys.secs, sys.micros = "system", 20, 300
		idle1 := m1
		idle1.line, idle1.secs, idle1.micros = "idle", 10, 200
		out = append(out, fixPoint{min: m, line: "tick"}, p, sys, idle1,
			fixPoint{min: m, line: "project", project: "p2", env: "prod", pipeline: "etl", run: "x1", machine: "m2",
				itype: "e2-small", zone: "z1", secs: 30, micros: -1},
			fixPoint{min: m, line: "idle", machine: "m3", group: "g1", itype: "n2-standard-4", zone: "z2", secs: 60,
				micros: 1000, currency: cur})
		if m < 5 {
			m4 := m1
			m4.machine, m4.line, m4.secs, m4.micros = "m4", "idle", 60, 600
			out = append(out, m4)
		}
		if m == 1 {
			r6 := p
			r6.run, r6.secs, r6.micros = "r6", 5, 100
			out = append(out, r6)
		}
	}
	return out
}

// writeCostFixture writes the fixture into a cache directory: the points
// of minutes 0-4 in chunk c-1 and again in c-2 (a retried write), the
// rest in c-3; and the run records of r1-r6 (r1-r5 ended at 07:30, r6 two
// days before).
func writeCostFixture(t *testing.T) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	var keys []string
	put := func(key string, data []byte) {
		p := filepath.Join(dir, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	var early, late bytes.Buffer
	for _, p := range costFixture() {
		b, err := json.Marshal(p.json())
		if err != nil {
			t.Fatal(err)
		}
		if p.min < 5 {
			early.Write(append(b, '\n'))
		} else {
			late.Write(append(b, '\n'))
		}
	}
	put("history/cost/day=2026-12-09/c-1.ndjson", early.Bytes())
	put("history/cost/day=2026-12-09/c-2.ndjson", early.Bytes())
	put("history/cost/day=2026-12-09/c-3.ndjson", late.Bytes())
	for i := 1; i <= 6; i++ {
		ended := costT.Add(30 * time.Minute)
		if i == 6 {
			ended = costT.Add(-48 * time.Hour)
		}
		uid := fmt.Sprintf("r%d", i)
		rec := map[string]any{"v": 1, "uid": uid, "name": uid, "namespace": "p-dev", "project": "p", "environment": "dev",
			"pipeline": "pl", "phase": "Succeeded", "startedBy": map[string]string{"via": "queue"},
			"createdAt": ended.Add(-time.Hour).Format(time.RFC3339), "endedAt": ended.Format(time.RFC3339),
			"recordedAt": ended.Format(time.RFC3339), "final": true, "full": true}
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		put(fmt.Sprintf("history/runs/day=%s/%s/%020d.json", ended.Format(time.DateOnly), uid, ended.UnixNano()), b)
	}
	return dir, keys
}

// sumWhere is the sums of the fixture's points that keep says, by Go.
type fixSums struct {
	micros   int64
	secs     float64
	unpriced float64
	n        int
}

func sumWhere(keep func(fixPoint) bool) fixSums {
	var s fixSums
	for _, p := range costFixture() {
		if p.line == "tick" || !keep(p) {
			continue
		}
		s.n++
		s.secs += p.secs
		if p.micros < 0 {
			s.unpriced += p.secs
		} else {
			s.micros += p.micros
		}
	}
	return s
}

type goldenStmt struct {
	Name string `json:"name"`
	SQL  string `json:"sql"`
	Args []any  `json:"args"`
}

// costAnswer is a /query answer with its numbers as json.Number.
type costAnswer struct {
	Columns []Column `json:"columns"`
	Rows    [][]any  `json:"rows"`
	Error   string   `json:"error"`
}

func postCost(t *testing.T, srv *httptest.Server, sql string, args []any) costAnswer {
	t.Helper()
	if args == nil {
		args = []any{}
	}
	body, _ := json.Marshal(map[string]any{"sql": sql, "args": args})
	resp, err := http.Post(srv.URL+"/query", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var a costAnswer
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	if err := dec.Decode(&a); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || a.Error != "" {
		t.Fatalf("%d %s\n%s %v", resp.StatusCode, a.Error, sql, args)
	}
	return a
}

func costNum(t *testing.T, v any) json.Number {
	t.Helper()
	n, ok := v.(json.Number)
	if !ok {
		t.Fatalf("%v (%T) is not a number", v, v)
	}
	return n
}

func costInt(t *testing.T, v any) int64 {
	t.Helper()
	n, err := costNum(t, v).Int64()
	if err != nil {
		t.Fatalf("%v is not a whole number: %v", v, err)
	}
	return n
}

func costFloat(t *testing.T, v any) float64 {
	t.Helper()
	f, err := costNum(t, v).Float64()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// TestConsoleCostSQL runs every statement of the console's cost golden on
// DuckDB, through the sidecar's /query (its statement check and argument
// binding), over a fixture of two projects, a priced and an unpriced
// machine, system and idle points, ticks with a hole, a retried chunk and
// runs of one queue; and checks the money of each answer against the Go
// sums of the fixture and a raw sum(amountMicros) of the same WHERE.
func TestConsoleCostSQL(t *testing.T) {
	b, err := os.ReadFile(consoleCostGolden)
	if err != nil {
		t.Fatal(err)
	}
	var stmts []goldenStmt
	if err := json.Unmarshal(b, &stmts); err != nil {
		t.Fatal(err)
	}
	dir, keys := writeCostFixture(t)
	db := openTestDB(t, dir, keys)
	s := &Server{DB: db, Ready: func() bool { return true }}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)

	end := costT.Add(20 * time.Minute)
	inRange := func(p fixPoint) bool { return true } // every point is within [costT, end)
	all := sumWhere(inRange)
	// Raw: the same WHERE of a statement, summed plainly.
	raw := func(where string, args []any) (int64, float64) {
		a := postCost(t, srv, "SELECT CAST(coalesce(sum(amountMicros), 0) AS BIGINT), "+
			"coalesce(sum(CASE WHEN amountMicros IS NULL THEN machineSeconds END), 0) FROM cost"+where, args)
		return costInt(t, a.Rows[0][0]), costFloat(t, a.Rows[0][1])
	}
	whereOf := func(sql string) string {
		i := strings.Index(sql, " WHERE ")
		j := strings.LastIndex(sql, " GROUP BY ALL")
		if i < 0 || j < i {
			t.Fatalf("no WHERE in %s", sql)
		}
		return sql[i:j]
	}
	stepNanos := map[string]int64{"1m": int64(time.Minute), "5m": int64(5 * time.Minute), "1h": int64(time.Hour), "1d": int64(24 * time.Hour)}

	checked := map[string]bool{}
	rowsOf := map[string][][]any{}
	for _, st := range stmts {
		a := postCost(t, srv, st.SQL, st.Args)
		rowsOf[st.Name] = a.Rows
		parts := strings.Split(st.Name, "/")
		switch parts[0] {
		case "series":
			// Buckets aligned to the step from the epoch; the rows' money
			// that of a raw sum of the same WHERE and of the fixture.
			nanos := stepNanos[parts[1]]
			var micros int64
			var unpriced float64
			buckets := map[time.Time]bool{}
			keysSeen := map[string]bool{}
			for _, r := range a.Rows {
				ts := time.Unix(0, costInt(t, r[0])*nanos).UTC()
				if !ts.Equal(ts.Truncate(time.Duration(nanos))) || ts.After(end) || ts.Before(costT.Truncate(24*time.Hour)) {
					t.Fatalf("%s: bucket %v", st.Name, ts)
				}
				buckets[ts] = true
				keysSeen[r[1].(string)] = true
				micros += costInt(t, r[2])
				unpriced += costFloat(t, r[4])
			}
			args := st.Args
			if len(parts) > 3 && parts[3] == "top-p" {
				args = args[1:]
			}
			rm, ru := raw(whereOf(st.SQL), args)
			if micros != rm || unpriced != ru {
				t.Fatalf("%s: %d micros, %v unpriced; raw %d, %v", st.Name, micros, unpriced, rm, ru)
			}
			want := all
			switch {
			case len(parts) > 3 && parts[3] == "project-p":
				want = sumWhere(func(p fixPoint) bool { return p.project == "p" })
			case len(parts) > 3 && parts[3] == "line-idle":
				want = sumWhere(func(p fixPoint) bool { return p.line == "idle" })
			}
			if micros != want.micros || unpriced != want.unpriced {
				t.Fatalf("%s: %d micros, %v unpriced; fixture %d, %v", st.Name, micros, unpriced, want.micros, want.unpriced)
			}
			var bs []string
			for b := range buckets {
				bs = append(bs, b.Format("15:04"))
			}
			slices.Sort(bs)
			wantBuckets := map[string]string{"1m": "07:00 07:01 07:02 07:03 07:04 07:05 07:06 07:07 07:08 07:09 07:15 07:16 07:17 07:18 07:19",
				"5m": "07:00 07:05 07:15", "1h": "07:00", "1d": "00:00"}[parts[1]]
			if strings.Join(bs, " ") != wantBuckets {
				t.Fatalf("%s: buckets %v", st.Name, bs)
			}
			var ks []string
			for k := range keysSeen {
				ks = append(ks, k)
			}
			slices.Sort(ks)
			wantKeys := map[string]string{
				"line": "idle project system", "project": "overhead: idle,overhead: system,p,p2",
				"environment": "dev,overhead: idle,overhead: system,prod", "pipeline": "etl,overhead: idle,overhead: system,pl",
				"queue": "(none),overhead: idle,overhead: system,q1", "machine": "m1 m2 m3 m4",
				"machineGroup": "(none) g1", "instanceType": "e2-small n2-standard-4"}[parts[2]]
			switch {
			case len(parts) > 3 && parts[3] == "top-p":
				wantKeys = "other p"
			case len(parts) > 3 && parts[3] == "project-p":
				wantKeys = "pl"
			case len(parts) > 3 && parts[3] == "line-idle":
				wantKeys = "idle"
			}
			if strings.Join(ks, ",") != wantKeys && strings.Join(ks, " ") != wantKeys {
				t.Fatalf("%s: keys %v, want %s", st.Name, ks, wantKeys)
			}
			if parts[1] == "5m" && parts[2] == "project" && len(parts) == 3 {
				// Unpriced time is a number, 0 when none: NULL-safe.
				for _, r := range a.Rows {
					u := costFloat(t, r[4])
					switch r[1] {
					case "p2":
						if u == 0 {
							t.Fatalf("p2 unpriced %v", r)
						}
					default:
						if u != 0 {
							t.Fatalf("%v unpriced %v", r[1], u)
						}
					}
				}
			}
			checked[st.Name] = true
		case "keys":
			var micros int64
			var prev int64 = 1 << 62
			for _, r := range a.Rows {
				m := costInt(t, r[1])
				if m > prev {
					t.Fatalf("%s: not largest first %v", st.Name, a.Rows)
				}
				prev = m
				micros += m
			}
			if micros != all.micros {
				t.Fatalf("%s: %d micros, fixture %d", st.Name, micros, all.micros)
			}
			checked[st.Name] = true
		}
	}

	one := func(name string) []any {
		rows := rowsOf[name]
		if len(rows) != 1 {
			t.Fatalf("%s: %d rows", name, len(rows))
		}
		checked[name] = true
		return rows[0]
	}
	totals := func(name string, want fixSums, currency string) {
		r := one(name)
		if costInt(t, r[0]) != int64(want.n) || costInt(t, r[1]) != want.micros || costFloat(t, r[2]) != want.secs ||
			costFloat(t, r[3]) != want.unpriced || r[4] != any(currency) {
			t.Fatalf("%s: %v, want %+v %s", name, r, want, currency)
		}
	}
	// The retried chunk counts once; the newest priced point is EUR.
	totals("totals/range", all, "EUR")
	totals("totals/today", all, "EUR")
	totals("totals/machines", all, "EUR")
	totals("totals/range/project-p", sumWhere(func(p fixPoint) bool { return p.project == "p" }), "EUR")
	totals("totals/project-p-dev", sumWhere(func(p fixPoint) bool { return p.project == "p" && p.env == "dev" }), "EUR")
	totals("totals/burn", sumWhere(func(p fixPoint) bool { return p.min >= 5 }), "EUR")
	totals("totals/run-r1", sumWhere(func(p fixPoint) bool { return p.run == "r1" }), "USD")
	// Today of p2 alone: all unpriced (the summary's todayAtLeast), no
	// amount and no currency.
	if r, want := one("totals/today/project-p2"), sumWhere(func(p fixPoint) bool { return p.project == "p2" }); costInt(t, r[0]) != int64(want.n) ||
		costInt(t, r[1]) != 0 || costFloat(t, r[2]) != want.secs || costFloat(t, r[3]) != 450 || r[4] != nil {
		t.Fatalf("totals/today/project-p2: %v, want %+v", r, want)
	}
	if all.micros != 7600+15*(300+200+1000)+5*600 || all.unpriced != 450 {
		t.Fatalf("fixture sums %+v", all)
	}
	if rm, _ := raw(" WHERE line <> 'tick'", nil); rm != all.micros {
		t.Fatalf("raw sum %d", rm)
	}

	for _, name := range []string{"groups/5m/line", "groups/1m/project/top-p"} {
		series := strings.Replace(name, "groups/", "series/", 1)
		if n := costInt(t, one(name)[0]); n != int64(len(rowsOf[series])) {
			t.Fatalf("%s: %d, series has %d rows", name, n, len(rowsOf[series]))
		}
	}

	if r := one("firstTick"); r[0] != "2026-12-09T07:00:00Z" {
		t.Fatalf("first tick %v", r)
	}
	checked["tickRuns"] = true
	if got := fmt.Sprint(rowsOf["tickRuns"]); got != "[[2026-12-09T07:00:00Z <nil>] [2026-12-09T07:15:00Z 2026-12-09T07:09:00Z] [2026-12-09T07:19:00Z 2026-12-09T07:18:00Z]]" {
		t.Fatalf("tick runs %s", got)
	}
	checked["burnTicks"] = true
	if bt := rowsOf["burnTicks"]; len(bt) != 15 || bt[0][0] != "2026-12-09T07:19:00Z" || bt[14][0] != "2026-12-09T07:00:00Z" {
		t.Fatalf("burn ticks %v", bt)
	}

	checked["machines"] = true
	if got := fmt.Sprint(rowsOf["machines"]); got != "["+
		"[n2-standard-4 true "+spotLabel+" z1 g1 2 18100 1205 0] "+
		"[n2-standard-4 false <nil> z2 g1 1 15000 900 0] "+
		"[e2-small false <nil> z1 <nil> 1 0 450 450]]" {
		t.Fatalf("machines %s", got)
	}

	// With a project (and environment): its share of its machines only.
	for _, name := range []string{"machines/project-p", "machines/project-p-dev"} {
		checked[name] = true
		if got := fmt.Sprint(rowsOf[name]); got != "[[n2-standard-4 true "+spotLabel+" z1 g1 1 7600 455 0]]" {
			t.Fatalf("%s %s", name, got)
		}
	}

	// Since minute 3: m1 and m2 ran a project until the last minute, m4 was
	// only idle, and a machine without points has no row.
	checked["uses"] = true
	uses := make([]string, 0, len(rowsOf["uses"]))
	for _, r := range rowsOf["uses"] {
		uses = append(uses, fmt.Sprint(r))
	}
	slices.Sort(uses)
	if got := fmt.Sprint(uses); got != "[[m1 2026-12-09T07:19:00Z 2026-12-09T07:03:00Z] "+
		"[m2 2026-12-09T07:19:00Z 2026-12-09T07:03:00Z] [m4 <nil> 2026-12-09T07:03:00Z]]" {
		t.Fatalf("uses %s", got)
	}

	checked["queues/spent"] = true
	if got := fmt.Sprint(rowsOf["queues/spent"]); got != "[[dev q1 7600 455 0]]" {
		t.Fatalf("queues spent %s", got)
	}
	// r1-r5 ended within the day (r6 two days before): 5 runs of 1500.
	checked["queues/ended"] = true
	if got := fmt.Sprint(rowsOf["queues/ended"]); got != "[[dev q1 5 7500 0]]" {
		t.Fatalf("queues ended %s", got)
	}

	for _, st := range stmts {
		if !checked[st.Name] {
			t.Errorf("no check of %s", st.Name)
		}
	}
}
