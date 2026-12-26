package api

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
)

// costPoint is a row of the view cost; "" is NULL, and AmountMicros nil
// unpriced.
type costPoint struct {
	TS                                                   time.Time
	Line, Project, Environment, Pipeline, Queue, Run     string
	Machine, MachineGroup, InstanceType, SpotLabel, Zone string
	Currency                                             string
	Spot                                                 bool
	MachineSeconds                                       float64
	AmountMicros                                         *int64
}

func micros(n int64) *int64 { return &n }

func (f *fakeSidecar) addCost(ps ...costPoint) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cost = append(f.cost, ps...)
}

func (f *fakeSidecar) setMaxRows(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.maxRows = n
}

// tick is the meter's point of minute ts.
func tick(ts time.Time) costPoint { return costPoint{TS: ts, Line: "tick"} }

type costPred func(costPoint) bool

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// costWhere reads the conditions of a cost query (the constants of
// cost_sql.go) joined by AND, consuming args.
func (f *fakeSidecar) costWhere(s string, args *[]any) ([]costPred, error) {
	s = strings.TrimPrefix(s, " WHERE ")
	next := func() any {
		a := (*args)[0]
		*args = (*args)[1:]
		return a
	}
	str := func(get func(costPoint) string) costPred {
		v := next()
		return func(p costPoint) bool { return get(p) != "" && get(p) == v }
	}
	var out []costPred
	for s != "" {
		var p costPred
		found := ""
		for _, c := range []string{costCondFrom, costCondTo, costCondUpTo, costCondMetered, costCondTick, costCondLine,
			costCondProject, costCondEnv, costCondPipeline, costCondQueue, costCondInQueue, costCondRun, costCondMachines} {
			if strings.HasPrefix(s, c) {
				found = c
				break
			}
		}
		switch found {
		case "":
			return nil, fmt.Errorf("unknown cost condition at %q", s)
		case costCondFrom:
			ts := parseTS(f.t, next())
			p = func(c costPoint) bool { return !c.TS.Before(ts) }
		case costCondTo:
			ts := parseTS(f.t, next())
			p = func(c costPoint) bool { return c.TS.Before(ts) }
		case costCondUpTo:
			ts := parseTS(f.t, next())
			p = func(c costPoint) bool { return !c.TS.After(ts) }
		case costCondMetered:
			p = func(c costPoint) bool { return c.Line != "tick" }
		case costCondTick:
			p = func(c costPoint) bool { return c.Line == "tick" }
		case costCondLine:
			p = str(func(c costPoint) string { return c.Line })
		case costCondProject:
			p = str(func(c costPoint) string { return c.Project })
		case costCondEnv:
			p = str(func(c costPoint) string { return c.Environment })
		case costCondPipeline:
			p = str(func(c costPoint) string { return c.Pipeline })
		case costCondQueue:
			p = str(func(c costPoint) string { return c.Queue })
		case costCondInQueue:
			p = func(c costPoint) bool { return c.Queue != "" }
		case costCondRun:
			p = str(func(c costPoint) string { return c.Run })
		case costCondMachines:
			list, _, ok := strings.Cut(s[len(found):], ")")
			if !ok {
				return nil, fmt.Errorf("an open list at %q", s)
			}
			in := map[any]bool{}
			for range strings.Count(list, "?") {
				in[next()] = true
			}
			found += list + ")"
			p = func(c costPoint) bool { return in[c.Machine] }
		}
		out = append(out, p)
		s = s[len(found):]
		if s == "" {
			break
		}
		if !strings.HasPrefix(s, " AND ") {
			return nil, fmt.Errorf("no AND at %q", s)
		}
		s = s[len(" AND "):]
	}
	return out, nil
}

func (f *fakeSidecar) costFilter(preds []costPred) []costPoint {
	var out []costPoint
	for _, c := range f.cost {
		ok := true
		for _, p := range preds {
			ok = ok && p(c)
		}
		if ok {
			out = append(out, c)
		}
	}
	return out
}

// fakeSums are the sums of costSums.
type fakeSums struct {
	n             int64
	micros        int64
	ms, unpriced  float64
	currency      string
	currencyTS    time.Time
	runsOf        map[string]bool
	machines      map[string]bool
	hasCurrencyTS bool
}

func (s *fakeSums) add(c costPoint) {
	s.n++
	s.ms += c.MachineSeconds
	if c.AmountMicros == nil {
		s.unpriced += c.MachineSeconds
	} else {
		s.micros += *c.AmountMicros
		if !s.hasCurrencyTS || c.TS.After(s.currencyTS) {
			s.currency, s.currencyTS, s.hasCurrencyTS = c.Currency, c.TS, true
		}
	}
	if s.machines == nil {
		s.machines = map[string]bool{}
	}
	if c.Machine != "" {
		s.machines[c.Machine] = true
	}
}

// groupKey computes the key of SQL expression expr (a value of costGroups)
// for c.
func groupKey(expr string, c costPoint) (string, bool) {
	var group string
	for g, e := range costGroups {
		if e == expr {
			group = g
		}
	}
	or := func(s string) string {
		if s == "" {
			return costNone
		}
		return s
	}
	over := func(s string) string {
		if c.Line != "project" {
			return costOverhead + c.Line
		}
		return or(s)
	}
	switch group {
	case "line":
		return c.Line, true
	case "project":
		return over(c.Project), true
	case "environment":
		return over(c.Environment), true
	case "pipeline":
		return over(c.Pipeline), true
	case "queue":
		return over(c.Queue), true
	case "machine":
		return or(c.Machine), true
	case "machineGroup":
		return or(c.MachineGroup), true
	case "instanceType":
		return or(c.InstanceType), true
	}
	return "", false
}

func costColumns(names ...string) []map[string]string {
	out := make([]map[string]string, len(names))
	for i, n := range names {
		out[i] = map[string]string{"name": n, "type": "ANY"}
	}
	return out
}

func tsText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// distinctTicks are the minutes of the ticks among ps, oldest first.
func distinctTicks(ps []costPoint) []time.Time {
	var out []time.Time
	for _, c := range ps {
		if c.Line == "tick" && !slices.ContainsFunc(out, c.TS.Equal) {
			out = append(out, c.TS)
		}
	}
	slices.SortFunc(out, func(a, b time.Time) int { return a.Compare(b) })
	return out
}

// costAnswer answers the cost queries of cost_sql.go, each read by its
// head and tail.
func (f *fakeSidecar) costAnswer(sql string, args []any) (map[string]any, error) {
	answer := func(cols []map[string]string, rows [][]any) (map[string]any, error) {
		if rows == nil {
			rows = [][]any{}
		}
		truncated := false
		if f.maxRows > 0 && len(rows) > f.maxRows {
			rows, truncated = rows[:f.maxRows], true
		}
		return map[string]any{"columns": cols, "rows": rows, "truncated": truncated}, nil
	}
	where := func(s string) ([]costPoint, error) {
		preds, err := f.costWhere(s, &args)
		if err != nil {
			return nil, err
		}
		if len(args) != 0 {
			return nil, fmt.Errorf("%d args left", len(args))
		}
		return f.costFilter(preds), nil
	}
	sumsRow := func(s *fakeSums) []any { return []any{s.micros, s.ms, s.unpriced} }
	if inner, ok := strings.CutPrefix(sql, costGroupsHead); ok && strings.HasSuffix(inner, costGroupsTail) {
		// The rows of the series inside, counted whole.
		limit := f.maxRows
		f.maxRows = 0
		res, err := f.costAnswer(strings.TrimSuffix(inner, costGroupsTail), args)
		f.maxRows = limit
		if err != nil {
			return nil, err
		}
		return answer(costColumns("groups"), [][]any{{int64(len(res["rows"].([][]any)))}})
	}
	switch {
	case strings.HasPrefix(sql, costTotalsHead):
		ps, err := where(strings.TrimPrefix(sql, costTotalsHead))
		if err != nil {
			return nil, err
		}
		var s fakeSums
		for _, c := range ps {
			s.add(c)
		}
		return answer(costColumns("points", "amount", "machineSeconds", "unpricedSeconds", "currency"),
			[][]any{append(append([]any{s.n}, sumsRow(&s)...), nullable(s.currency))})

	case strings.HasPrefix(sql, costSeriesHead):
		rest := strings.TrimPrefix(sql, costSeriesHead)
		nanosText, rest, ok := strings.Cut(rest, costSeriesKey)
		if !ok {
			return nil, fmt.Errorf("no bucket")
		}
		nanos, err := strconv.ParseInt(nanosText, 10, 64)
		if err != nil {
			return nil, err
		}
		expr, rest, ok := strings.Cut(rest, costSeriesSums)
		if !ok || !strings.HasSuffix(rest, costGroupTail) {
			return nil, fmt.Errorf("not a series")
		}
		var top []any
		if strings.HasPrefix(expr, "CASE WHEN (") {
			inner, list, ok := strings.Cut(strings.TrimPrefix(expr, "CASE WHEN ("), ") IN (")
			if !ok {
				return nil, fmt.Errorf("a CASE without IN")
			}
			for range strings.Count(strings.SplitN(list, ")", 2)[0], "?") {
				top, args = append(top, args[0]), args[1:]
			}
			if expr != "CASE WHEN ("+inner+") IN ("+strings.TrimSuffix(strings.Repeat("?, ", len(top)), ", ")+") THEN "+inner+" ELSE '"+costOther+"' END" {
				return nil, fmt.Errorf("an unexpected CASE %q", expr)
			}
			expr = inner
		}
		ps, err := where(strings.TrimSuffix(rest, costGroupTail))
		if err != nil {
			return nil, err
		}
		type bk struct {
			b int64
			k string
		}
		acc := map[bk]*fakeSums{}
		var order []bk
		for _, c := range ps {
			k, ok := groupKey(expr, c)
			if !ok {
				return nil, fmt.Errorf("unknown key %q", expr)
			}
			if top != nil && !slices.Contains(top, any(k)) {
				k = costOther
			}
			key := bk{c.TS.UnixNano() / nanos, k}
			if acc[key] == nil {
				acc[key] = &fakeSums{}
				order = append(order, key)
			}
			acc[key].add(c)
		}
		var rows [][]any
		for _, k := range order {
			rows = append(rows, append([]any{k.b, k.k}, sumsRow(acc[k])...))
		}
		return answer(costColumns("bucket", "key", "amount", "machineSeconds", "unpricedSeconds"), rows)

	case sql == costFirstTickSQL:
		ticks := distinctTicks(f.cost)
		var first any
		if len(ticks) > 0 {
			first = tsText(ticks[0])
		}
		return answer(costColumns("first"), [][]any{{first}})

	case strings.HasPrefix(sql, costTickRunsHead):
		body, limitText, ok := strings.Cut(strings.TrimPrefix(sql, costTickRunsHead), costTickRunsTail)
		if !ok {
			return nil, fmt.Errorf("not tick runs")
		}
		limit, err := strconv.Atoi(limitText)
		if err != nil {
			return nil, err
		}
		ps, err := where(body)
		if err != nil {
			return nil, err
		}
		ticks := distinctTicks(ps)
		var rows [][]any
		for i, ts := range ticks {
			switch {
			case i == 0:
				rows = append(rows, []any{tsText(ts), nil})
			case i == len(ticks)-1 || ts.After(ticks[i-1].Add(time.Minute)):
				rows = append(rows, []any{tsText(ts), tsText(ticks[i-1])})
			}
		}
		if len(rows) > limit {
			rows = rows[:limit]
		}
		return answer(costColumns("ts", "prev"), rows)

	case strings.HasPrefix(sql, costBurnTicksHead) && strings.HasSuffix(sql, costBurnTicksTail):
		ps, err := where(strings.TrimSuffix(strings.TrimPrefix(sql, costBurnTicksHead), costBurnTicksTail))
		if err != nil {
			return nil, err
		}
		ticks := distinctTicks(ps)
		slices.Reverse(ticks)
		var rows [][]any
		for _, ts := range ticks[:min(len(ticks), 15)] {
			rows = append(rows, []any{tsText(ts)})
		}
		return answer(costColumns("ts"), rows)

	case strings.HasPrefix(sql, costMachinesHead) && strings.HasSuffix(sql, costMachinesTail):
		ps, err := where(strings.TrimSuffix(strings.TrimPrefix(sql, costMachinesHead), costMachinesTail))
		if err != nil {
			return nil, err
		}
		type gk struct {
			it        string
			spot      bool
			sl, z, mg string
		}
		acc := map[gk]*fakeSums{}
		var order []gk
		for _, c := range ps {
			k := gk{c.InstanceType, c.Spot, c.SpotLabel, c.Zone, c.MachineGroup}
			if acc[k] == nil {
				acc[k] = &fakeSums{}
				order = append(order, k)
			}
			acc[k].add(c)
		}
		slices.SortStableFunc(order, func(a, b gk) int {
			switch {
			case acc[a].ms > acc[b].ms:
				return -1
			case acc[a].ms < acc[b].ms:
				return 1
			}
			return 0
		})
		var rows [][]any
		for _, k := range order[:min(len(order), 200)] {
			s := acc[k]
			rows = append(rows, append([]any{nullable(k.it), k.spot, nullable(k.sl), nullable(k.z), nullable(k.mg),
				int64(len(s.machines))}, sumsRow(s)...))
		}
		return answer(costColumns("instanceType", "spot", "spotLabel", "zone", "machineGroup", "machines",
			"amount", "machineSeconds", "unpricedSeconds"), rows)

	case strings.HasPrefix(sql, costUsesHead) && strings.HasSuffix(sql, costGroupTail):
		ps, err := where(strings.TrimSuffix(strings.TrimPrefix(sql, costUsesHead), costGroupTail))
		if err != nil {
			return nil, err
		}
		used, first := map[string]time.Time{}, map[string]time.Time{}
		for _, c := range ps {
			if f, ok := first[c.Machine]; !ok || c.TS.Before(f) {
				first[c.Machine] = c.TS
			}
			if c.Line == "project" && c.TS.After(used[c.Machine]) {
				used[c.Machine] = c.TS
			}
		}
		var rows [][]any
		for m, f := range first {
			var u any
			if t, ok := used[m]; ok {
				u = tsText(t)
			}
			rows = append(rows, []any{m, u, tsText(f)})
		}
		return answer(costColumns("machine", "used", "first"), rows)

	case strings.HasPrefix(sql, costEndedHead) && strings.HasSuffix(sql, costEndedTail):
		since := parseTS(f.t, args[len(args)-1])
		args = args[:len(args)-1]
		ps, err := where(strings.TrimSuffix(strings.TrimPrefix(sql, costEndedHead), costEndedTail))
		if err != nil {
			return nil, err
		}
		ended := map[string]bool{}
		for _, r := range f.recs {
			if r.EndedAt != nil && !r.EndedAt.Before(since) {
				ended[r.UID] = true
			}
		}
		type qk struct{ env, queue string }
		acc := map[qk]*fakeSums{}
		runs := map[qk]map[string]bool{}
		var order []qk
		for _, c := range ps {
			if !ended[c.Run] {
				continue
			}
			k := qk{c.Environment, c.Queue}
			if acc[k] == nil {
				acc[k], runs[k] = &fakeSums{}, map[string]bool{}
				order = append(order, k)
			}
			acc[k].add(c)
			runs[k][c.Run] = true
		}
		var rows [][]any
		for _, k := range order {
			rows = append(rows, []any{k.env, k.queue, int64(len(runs[k])), acc[k].micros, acc[k].unpriced})
		}
		return answer(costColumns("environment", "queue", "runs", "amount", "unpricedSeconds"), rows)

	case strings.HasPrefix(sql, costQueuesHead) && strings.HasSuffix(sql, costGroupTail):
		ps, err := where(strings.TrimSuffix(strings.TrimPrefix(sql, costQueuesHead), costGroupTail))
		if err != nil {
			return nil, err
		}
		type qk struct{ env, queue string }
		acc := map[qk]*fakeSums{}
		var order []qk
		for _, c := range ps {
			k := qk{c.Environment, c.Queue}
			if acc[k] == nil {
				acc[k] = &fakeSums{}
				order = append(order, k)
			}
			acc[k].add(c)
		}
		var rows [][]any
		for _, k := range order {
			rows = append(rows, append([]any{k.env, k.queue}, sumsRow(acc[k])...))
		}
		return answer(costColumns("environment", "queue", "amount", "machineSeconds", "unpricedSeconds"), rows)

	case strings.HasPrefix(sql, "SELECT ") && strings.HasSuffix(sql, costKeysTail):
		expr, rest, ok := strings.Cut(strings.TrimPrefix(sql, "SELECT "), costSeriesSums)
		if !ok {
			return nil, fmt.Errorf("not keys")
		}
		ps, err := where(strings.TrimSuffix(rest, costKeysTail))
		if err != nil {
			return nil, err
		}
		acc := map[string]*fakeSums{}
		var keys []string
		for _, c := range ps {
			k, ok := groupKey(expr, c)
			if !ok {
				return nil, fmt.Errorf("unknown key %q", expr)
			}
			if acc[k] == nil {
				acc[k] = &fakeSums{}
				keys = append(keys, k)
			}
			acc[k].add(c)
		}
		slices.SortFunc(keys, func(a, b string) int {
			switch {
			case acc[a].micros != acc[b].micros:
				return int(acc[b].micros - acc[a].micros)
			case acc[a].ms > acc[b].ms:
				return -1
			case acc[a].ms < acc[b].ms:
				return 1
			}
			return strings.Compare(a, b)
		})
		var rows [][]any
		for _, k := range keys[:min(len(keys), 51)] {
			rows = append(rows, append([]any{k}, sumsRow(acc[k])...))
		}
		return answer(costColumns("key", "amount", "machineSeconds", "unpricedSeconds"), rows)
	}
	return nil, fmt.Errorf("an unknown cost query")
}

// --- the answers as a client reads them ---

type costBucketJSON struct {
	TS              time.Time `json:"ts"`
	Amount          float64   `json:"amount"`
	MachineSeconds  float64   `json:"machineSeconds"`
	UnpricedSeconds float64   `json:"unpricedSeconds"`
}

type costJSON struct {
	Currency string    `json:"currency"`
	From     time.Time `json:"from"`
	To       time.Time `json:"to"`
	Step     string    `json:"step"`
	GroupBy  string    `json:"groupBy"`
	Series   []struct {
		Key     string           `json:"key"`
		Buckets []costBucketJSON `json:"buckets"`
	} `json:"series"`
	Gaps          []costGap `json:"gaps"`
	GapsTruncated bool      `json:"gapsTruncated"`
	Summary       struct {
		Amount          float64    `json:"amount"`
		MachineSeconds  float64    `json:"machineSeconds"`
		UnpricedSeconds float64    `json:"unpricedSeconds"`
		AtLeast         bool       `json:"atLeast"`
		Today           float64    `json:"today"`
		TodayAtLeast    bool       `json:"todayAtLeast"`
		BurnPerHour     *float64   `json:"burnPerHour"`
		BurnFrom        *time.Time `json:"burnFrom"`
		BurnTo          *time.Time `json:"burnTo"`
	} `json:"summary"`
}

func (c costJSON) keys() []string {
	var out []string
	for _, s := range c.Series {
		out = append(out, s.Key)
	}
	return out
}

func (c costJSON) series(key string) []costBucketJSON {
	for _, s := range c.Series {
		if s.Key == key {
			return s.Buckets
		}
	}
	return nil
}

// costT0 is the start of the minutes the cost tests write: 12:00 UTC.
var costT0 = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func minute(n int) time.Time { return costT0.Add(time.Duration(n) * time.Minute) }

// costQuery is a query string of from and to (as minutes after costT0)
// and the pairs of kv.
func costQuery(from, to int, kv ...string) string {
	q := url.Values{"from": {minute(from).Format(time.RFC3339)}, "to": {minute(to).Format(time.RFC3339)}}
	for i := 0; i+1 < len(kv); i += 2 {
		q.Set(kv[i], kv[i+1])
	}
	return q.Encode()
}

func (e *histEnv) cost(query string) costJSON {
	e.t.Helper()
	w := e.do("GET", "/api/cost?"+query, "")
	require.Equal(e.t, http.StatusOK, w.Code, w.Body.String())
	return decodeBody[costJSON](e.t, w)
}

// startCost is startHist with its clock at minute now.
func startCost(t *testing.T, now int) *histEnv {
	e := startHist(t)
	e.clock = minute(now)
	return e
}

// meteredMinutes writes, for each minute of [from, to): a tick; project
// p1 (environment dev, pipeline etl, queue q1, run u1) on machine m1 for
// 30 s at 500 micros; system on m1 for 20 s at 300 micros; and m2 idle
// and unpriced for 60 s.
func meteredMinutes(e *histEnv, from, to int) {
	for m := from; m < to; m++ {
		ts := minute(m)
		e.side.addCost(tick(ts),
			costPoint{TS: ts, Line: "project", Project: "p1", Environment: "dev", Pipeline: "etl", Queue: "q1", Run: "u1",
				Machine: "m1", MachineGroup: "spot-cpu", InstanceType: "e2-standard-4", Spot: true,
				SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b", MachineSeconds: 30, AmountMicros: micros(500), Currency: "USD"},
			costPoint{TS: ts, Line: "system", Machine: "m1", MachineGroup: "spot-cpu", InstanceType: "e2-standard-4", Spot: true,
				SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b", MachineSeconds: 20, AmountMicros: micros(300), Currency: "USD"},
			costPoint{TS: ts, Line: "idle", Machine: "m2", InstanceType: "n2-standard-8", Zone: "europe-west1-c", MachineSeconds: 60})
	}
}

func TestCostSeriesAndSummary(t *testing.T) {
	e := startCost(t, 30)
	meteredMinutes(e, 0, 10)
	c := e.cost(costQuery(0, 10, "step", "5m"))
	require.Equal(t, "USD", c.Currency)
	require.Equal(t, "5m", c.Step)
	require.Equal(t, "line", c.GroupBy)
	require.Equal(t, []string{"project", "system", "idle"}, c.keys())
	require.Equal(t, []costBucketJSON{
		{TS: minute(0), Amount: 0.0025, MachineSeconds: 150},
		{TS: minute(5), Amount: 0.0025, MachineSeconds: 150},
	}, c.series("project"))
	require.Equal(t, []costBucketJSON{
		{TS: minute(0), MachineSeconds: 300, UnpricedSeconds: 300},
		{TS: minute(5), MachineSeconds: 300, UnpricedSeconds: 300},
	}, c.series("idle"))
	s := c.Summary
	require.InDelta(t, 0.008, s.Amount, 1e-12)
	require.InDelta(t, 1100, s.MachineSeconds, 1e-9)
	require.InDelta(t, 600, s.UnpricedSeconds, 1e-9)
	require.True(t, s.AtLeast)
	require.InDelta(t, 0.008, s.Today, 1e-12)
	require.NotNil(t, s.BurnPerHour)
	require.InDelta(t, 0.048, *s.BurnPerHour, 1e-12) // 8000 micros over 10 minutes
	require.Equal(t, minute(0), *s.BurnFrom)
	require.Equal(t, minute(10), *s.BurnTo)
	require.Empty(t, c.Gaps)

	// Filters apply to the series and the summary alike; a step of 1m
	// gives a bucket per minute with data, the bucket's start, UTC.
	c = e.cost(costQuery(0, 10, "step", "1m", "project", "p1", "groupBy", "pipeline"))
	require.Equal(t, []string{"etl"}, c.keys())
	require.Len(t, c.series("etl"), 10)
	require.Equal(t, minute(3), c.series("etl")[3].TS)
	require.InDelta(t, 0.005, c.Summary.Amount, 1e-12)
	require.False(t, c.Summary.AtLeast)
	require.InDelta(t, 0.03, *c.Summary.BurnPerHour, 1e-12)

	// No buckets for steps without rows: the client aligns series.
	c = e.cost(costQuery(-60, 60, "step", "5m", "line", "system"))
	require.Len(t, c.series("system"), 2)

	// Defaults: the last day before now, step 5m, by line.
	c = e.cost("")
	require.Equal(t, minute(30), c.To)
	require.Equal(t, minute(30).Add(-24*time.Hour), c.From)
	require.Equal(t, "5m", c.Step)
	require.InDelta(t, 0.008, c.Summary.Amount, 1e-12)
}

func TestCostGaps(t *testing.T) {
	e := startCost(t, 60)
	meteredMinutes(e, 0, 10)
	meteredMinutes(e, 20, 30)
	gap := []costGap{{From: minute(10), To: minute(20)}}
	require.Equal(t, gap, e.cost(costQuery(0, 30)).Gaps)
	// Nothing before the first tick ever is a gap; after the last tick up
	// to the end of the range is.
	require.Equal(t, append(gap, costGap{From: minute(30), To: minute(40)}), e.cost(costQuery(-60, 40)).Gaps)
	// Filters do not apply: the meter is the cluster's.
	require.Equal(t, gap, e.cost(costQuery(0, 30, "project", "nobody")).Gaps)
	// The last minute that may not be written yet is no gap: with now at
	// minute 35, the range ends at minute 34.
	e.clock = minute(35).Add(20 * time.Second)
	require.Equal(t, append(gap, costGap{From: minute(30), To: minute(34)}), e.cost(costQuery(0, 40)).Gaps)
}

func TestCostGapsTruncated(t *testing.T) {
	e := startCost(t, 2000)
	for m := 0; m < 1100; m += 2 {
		e.side.addCost(tick(minute(m)))
	}
	c := e.cost(costQuery(0, 1100, "step", "1h"))
	require.Len(t, c.Gaps, maxGaps)
	require.True(t, c.GapsTruncated)
	require.Equal(t, costGap{From: minute(1), To: minute(2)}, c.Gaps[0])
	c = e.cost(costQuery(0, 200, "step", "1h"))
	require.Len(t, c.Gaps, 100)
	require.False(t, c.GapsTruncated)
}

func TestCostBurnRate(t *testing.T) {
	e := startCost(t, 120)
	for m := 0; m < 20; m++ {
		e.side.addCost(tick(minute(m)), costPoint{TS: minute(m), Line: "project", Project: "p1", Machine: "m1",
			MachineSeconds: 60, AmountMicros: micros(100), Currency: "USD"})
	}
	// The newest 15 minutes with a tick: 5 to 19.
	s := e.cost(costQuery(0, 20)).Summary
	require.InDelta(t, 0.006, *s.BurnPerHour, 1e-12)
	require.Equal(t, minute(5), *s.BurnFrom)
	require.Equal(t, minute(20), *s.BurnTo)
	// Fewer than 5 minutes: none.
	s = e.cost(costQuery(-10, 3)).Summary
	require.Nil(t, s.BurnPerHour)
	require.Nil(t, s.BurnFrom)
	// Minutes older than 30 before to do not count.
	s = e.cost(costQuery(0, 60)).Summary
	require.Nil(t, s.BurnPerHour)
	s = e.cost(costQuery(0, 45)).Summary // minutes 15 to 19
	require.InDelta(t, 0.006, *s.BurnPerHour, 1e-12)
	require.Equal(t, minute(15), *s.BurnFrom)
}

func TestCostTodayIgnoresFrom(t *testing.T) {
	e := startCost(t, 120)
	// Points at 11:00 and 12:00 of the day, and one the day before.
	for _, ts := range []time.Time{minute(-60), minute(0), minute(-24 * 60)} {
		e.side.addCost(tick(ts), costPoint{TS: ts, Line: "project", Project: "p1", Machine: "m1", MachineSeconds: 60,
			AmountMicros: micros(1000), Currency: "USD"})
	}
	c := e.cost(costQuery(-30, 30))
	require.InDelta(t, 0.001, c.Summary.Amount, 1e-12)
	require.InDelta(t, 0.002, c.Summary.Today, 1e-12)
}

// TestCostTodayAtLeast: Today says "at least" from today's own points,
// not the range's: unpriced time earlier today, outside a one-hour
// range, still marks Today, and the filters apply to it.
func TestCostTodayAtLeast(t *testing.T) {
	e := startCost(t, 120)
	// Priced p1 in the last hour; unpriced p1 at 10:00 and unpriced p2 at
	// 11:30, both today.
	e.side.addCost(tick(minute(100)), costPoint{TS: minute(100), Line: "project", Project: "p1", Machine: "m1",
		MachineSeconds: 60, AmountMicros: micros(1000), Currency: "USD"},
		costPoint{TS: minute(-120), Line: "project", Project: "p1", Machine: "m9", MachineSeconds: 60},
		costPoint{TS: minute(-30), Line: "project", Project: "p2", Machine: "m9", MachineSeconds: 60})
	c := e.cost(costQuery(60, 120))
	require.False(t, c.Summary.AtLeast)
	require.True(t, c.Summary.TodayAtLeast)
	require.InDelta(t, 0.001, c.Summary.Today, 1e-12)
	c = e.cost(costQuery(60, 120, "project", "p2"))
	require.True(t, c.Summary.TodayAtLeast)
}

// TestCostTodayPlain: unpriced time only before today marks the range,
// not Today.
func TestCostTodayPlain(t *testing.T) {
	e := startCost(t, 120)
	e.side.addCost(tick(minute(100)), costPoint{TS: minute(100), Line: "project", Project: "p1", Machine: "m1",
		MachineSeconds: 60, AmountMicros: micros(1000), Currency: "USD"},
		costPoint{TS: minute(-24 * 60), Line: "project", Project: "p1", Machine: "m9", MachineSeconds: 60})
	c := e.cost(costQuery(-25*60, 120, "step", "1h"))
	require.True(t, c.Summary.AtLeast)
	require.False(t, c.Summary.TodayAtLeast)
}

func TestCostUnpricedIsAtLeast(t *testing.T) {
	e := startCost(t, 30)
	e.side.addCost(tick(minute(0)),
		costPoint{TS: minute(0), Line: "project", Project: "p1", Machine: "m1", MachineGroup: "spot-cpu", MachineSeconds: 40,
			AmountMicros: micros(700), Currency: "USD"},
		costPoint{TS: minute(0), Line: "project", Project: "p1", Machine: "m9", MachineSeconds: 20})
	c := e.cost(costQuery(0, 5, "groupBy", "machineGroup"))
	require.True(t, c.Summary.AtLeast)
	require.InDelta(t, 20, c.Summary.UnpricedSeconds, 1e-9)
	require.InDelta(t, 0.0007, c.Summary.Amount, 1e-12)
	require.Equal(t, []string{"spot-cpu", costNone}, c.keys())
	require.Equal(t, []costBucketJSON{{TS: minute(0), MachineSeconds: 20, UnpricedSeconds: 20}}, c.series(costNone))
}

func TestCostStepLimits(t *testing.T) {
	e := startCost(t, 30)
	day := 24 * 60
	for _, c := range []struct {
		query, want string
	}{
		{costQuery(-32*day, 0, "step", "1m"), "31 days"},
		{costQuery(-32*day, 0, "step", "5m"), "31 days"},
		{costQuery(-367*day, 0, "step", "1h"), "366 days"},
		{costQuery(-367*day, 0, "step", "1d"), "366 days"},
		{costQuery(0, 10, "step", "10m"), "step"},
		{costQuery(10, 10), "after"},
		{costQuery(10, 0), "after"},
		{costQuery(0, 10, "line", "tick"), "line"},
		{costQuery(0, 10, "project", "Not_A_Name"), "project"},
		{"from=yesterday", "RFC 3339"},
	} {
		w := e.do("GET", "/api/cost?"+c.query, "")
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", c.query, w.Body.String())
		require.Contains(t, errorOf(t, w), c.want, c.query)
	}
	for _, q := range []string{costQuery(-31*day, 0, "step", "1m"), costQuery(-366*day, 0, "step", "1d")} {
		w := e.do("GET", "/api/cost?"+q, "")
		require.Equal(t, http.StatusOK, w.Code, "%s: %s", q, w.Body.String())
	}
}

func TestCostGroupByRefusesUnknown(t *testing.T) {
	e := startCost(t, 30)
	for _, g := range []string{"nodeClass", "run", "line; DROP TABLE runs"} {
		w := e.do("GET", "/api/cost?"+costQuery(0, 10, "groupBy", g), "")
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		require.Contains(t, errorOf(t, w), "groupBy")
	}
	for g := range costGroups {
		e.cost(costQuery(0, 10, "groupBy", g))
	}
}

func TestCostOverheadKeys(t *testing.T) {
	e := startCost(t, 30)
	meteredMinutes(e, 0, 5)
	for _, g := range []string{"project", "environment", "pipeline", "queue"} {
		c := e.cost(costQuery(0, 5, "groupBy", g))
		want := map[string]string{"project": "p1", "environment": "dev", "pipeline": "etl", "queue": "q1"}[g]
		require.Equal(t, []string{want, costOverhead + "system", costOverhead + "idle"}, c.keys(), g)
		// A filter keeps line project only.
		require.Equal(t, []string{want}, e.cost(costQuery(0, 5, "groupBy", g, "project", "p1")).keys(), g)
		require.Equal(t, []string{costOverhead + "idle"}, e.cost(costQuery(0, 5, "groupBy", g, "line", "idle")).keys(), g)
	}
	// Other groupings name no overhead.
	require.Equal(t, []string{"m1", "m2"}, e.cost(costQuery(0, 5, "groupBy", "machine")).keys())
}

func TestCostOtherBeyondFifty(t *testing.T) {
	e := startCost(t, 30)
	// 53 pipelines: pipeline pN spends N+1 micros a minute in minutes 0
	// and 1 (in a 1m bucket each).
	for n := range 53 {
		for m := range 2 {
			e.side.addCost(costPoint{TS: minute(m), Line: "project", Project: "p1", Pipeline: fmt.Sprintf("p%02d", n),
				Machine: "m1", MachineSeconds: 1, AmountMicros: micros(int64(n + 1)), Currency: "USD"})
		}
	}
	c := e.cost(costQuery(0, 5, "step", "1m", "groupBy", "pipeline"))
	keys := c.keys()
	require.Len(t, keys, maxCostSeries+1)
	require.Equal(t, "p52", keys[0])
	require.Equal(t, "p03", keys[maxCostSeries-1])
	require.Equal(t, costOther, keys[maxCostSeries])
	// p00, p01 and p02 summed bucket-wise: 1+2+3 micros a minute.
	require.Equal(t, []costBucketJSON{
		{TS: minute(0), Amount: 0.000006, MachineSeconds: 3},
		{TS: minute(1), Amount: 0.000006, MachineSeconds: 3},
	}, c.series(costOther))
	total := int64(0)
	for n := range 53 {
		total += 2 * int64(n+1)
	}
	require.InDelta(t, money(total), c.Summary.Amount, 1e-12)
}

// TestCostSeriesReadInParts: an answer the sidecar cuts short is counted,
// then read again in halves, and the same series results; a bucket split
// between two halves is summed whole.
func TestCostSeriesReadInParts(t *testing.T) {
	e := startCost(t, 60)
	meteredMinutes(e, 0, 42)
	q := costQuery(0, 42, "step", "5m")
	want := e.cost(q)
	// 9 buckets of 3 lines: 27 rows. Halves at minute 21 (15 rows each)
	// both hold rows of the bucket of minute 20.
	e.side.setMaxRows(20)
	before := len(e.side.seen())
	got := e.cost(q)
	require.Equal(t, want.Series, got.Series)
	require.Equal(t, costBucketJSON{TS: minute(20), Amount: 0.0025, MachineSeconds: 150}, got.series("project")[4])
	var series, groups int
	var spans [][]any
	for _, sq := range e.side.seen()[before:] {
		switch {
		case strings.HasPrefix(sq.SQL, costSeriesHead):
			series++
			spans = append(spans, sq.Args)
		case strings.HasPrefix(sq.SQL, costGroupsHead):
			groups++
		}
	}
	require.Equal(t, 1, groups)
	require.Equal(t, 3, series, "the whole, then its two halves")
	require.Equal(t, []any{sqlTime(minute(0)), sqlTime(minute(21))}, spans[1][:2])
	require.Equal(t, []any{sqlTime(minute(21)), sqlTime(minute(42))}, spans[2][:2])
}

// TestCostSeriesTooDense: a series of more rows than the limit is refused
// after one cut-short answer and its count, without reading the parts;
// and one the sidecar answered whole is refused past it too.
func TestCostSeriesTooDense(t *testing.T) {
	e := startHist(t, func(c *Config) { c.costRows = 10 })
	e.clock = minute(60)
	meteredMinutes(e, 0, 40) // 40 minutes of 3 lines at 1m: 120 rows
	q := costQuery(0, 40, "step", "1m")
	e.side.setMaxRows(20)
	w := e.do("GET", "/api/cost?"+q, "")
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "larger step")
	var series, groups int
	for _, sq := range e.side.seen() {
		switch {
		case strings.HasPrefix(sq.SQL, costSeriesHead):
			series++
		case strings.HasPrefix(sq.SQL, costGroupsHead):
			groups++
		}
	}
	require.Equal(t, 1, series)
	require.Equal(t, 1, groups)

	e.side.setMaxRows(0)
	w = e.do("GET", "/api/cost?"+q, "")
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	// At 1h the 3 rows fit.
	e.cost(costQuery(0, 40, "step", "1h"))
}

func TestCostCurrencyFallback(t *testing.T) {
	e := startCost(t, 30)
	e.side.addCost(tick(minute(0)), costPoint{TS: minute(0), Line: "idle", Machine: "m2", MachineSeconds: 60})
	// No priced point, no PriceList: "".
	require.Equal(t, "", e.cost(costQuery(0, 5)).Currency)
	// No priced point: the PriceList's.
	require.NoError(t, e.c.Create(t.Context(), &v1alpha1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: "default"},
		Spec: v1alpha1.PriceListSpec{Currency: "EUR"}}))
	require.Equal(t, "EUR", e.cost(costQuery(0, 5)).Currency)
	// A priced point: the newest one's, whatever the PriceList says now.
	e.side.addCost(costPoint{TS: minute(1), Line: "idle", Machine: "m1", MachineSeconds: 60, AmountMicros: micros(1), Currency: "GBP"},
		costPoint{TS: minute(2), Line: "idle", Machine: "m1", MachineSeconds: 60, AmountMicros: micros(1), Currency: "USD"})
	require.Equal(t, "USD", e.cost(costQuery(0, 5)).Currency)
	require.Equal(t, "GBP", e.cost(costQuery(0, 2)).Currency)
}

// TestCostSQLArguments: no value of a request enters SQL text; each is
// an argument.
func TestCostSQLArguments(t *testing.T) {
	e := startCost(t, 30)
	meteredMinutes(e, 0, 5)
	e.readyEnv("zzproject", "zzenv", "zzproject-zzenv")
	e.cost(costQuery(0, 5, "project", "zzproject", "environment", "zzenv", "pipeline", "zzpipeline", "queue", "zzqueue",
		"groupBy", "queue"))
	e.cost(costQuery(0, 5, "line", "system"))
	w := e.do("GET", "/api/cost/queues?project=zzproject&environment=zzenv", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	w = e.do("GET", "/api/cost/machines?"+costQuery(0, 5), "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	seen := e.side.seen()
	require.NotEmpty(t, seen)
	var args []string
	for _, q := range seen {
		require.True(t, q.HasArgs, q.SQL)
		for _, v := range []string{"zz", "system", "12:0", "2026-12"} {
			if v == "system" {
				require.NotContains(t, q.SQL, "'system'", q.SQL)
				continue
			}
			require.NotContains(t, q.SQL, v, q.SQL)
		}
		for _, a := range q.Args {
			args = append(args, fmt.Sprint(a))
		}
	}
	for _, v := range []string{"zzproject", "zzenv", "zzpipeline", "zzqueue", "system"} {
		require.Contains(t, args, v)
	}
}

type queueCostJSON struct {
	Environment     string   `json:"environment"`
	Queue           string   `json:"queue"`
	Spent           float64  `json:"spent"`
	MachineSeconds  float64  `json:"machineSeconds"`
	UnpricedSeconds float64  `json:"unpricedSeconds"`
	AtLeast         bool     `json:"atLeast"`
	EndedRuns       int64    `json:"endedRuns"`
	MeanPerRun      *float64 `json:"meanPerRun"`
	Waiting         *int64   `json:"waiting"`
	Projected       *float64 `json:"projected"`
}

func TestCostQueuesProjection(t *testing.T) {
	e := startCost(t, 0)
	e.clock = costT0
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	ctx := t.Context()
	for name, st := range map[string][2]int64{"q1": {3, 1}, "q3": {2, 0}} {
		q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
			Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "etl"}}}
		require.NoError(t, e.c.Create(ctx, q))
		q.Status.Waiting, q.Status.Retrying = st[0], st[1]
		require.NoError(t, e.c.Status().Update(ctx, q))
	}
	// q1: five runs that ended in the last day at 1000 micros each, and
	// one two days ago at 5000. q2 (its Queue gone): four recent runs.
	run := func(uid, queue string, ended time.Time, amount int64) {
		r := record(uid, uid, "cinelabs", "dev", "etl", history.PhaseSucceeded, ended.Add(-time.Hour))
		r.EndedAt = &ended
		e.side.add(r)
		e.side.addCost(costPoint{TS: ended.Add(-time.Minute).Truncate(time.Minute), Line: "project", Project: "cinelabs",
			Environment: "dev", Pipeline: "etl", Queue: queue, Run: uid, Machine: "m1", MachineSeconds: 60,
			AmountMicros: micros(amount), Currency: "USD"})
	}
	for i := range 5 {
		run(fmt.Sprintf("a%d", i), "q1", costT0.Add(-time.Duration(i+1)*time.Hour), 1000)
	}
	run("old", "q1", costT0.Add(-48*time.Hour), 5000)
	for i := range 4 {
		run(fmt.Sprintf("b%d", i), "q2", costT0.Add(-time.Duration(i+1)*time.Hour), 2000)
	}
	// Another project's queue is not listed.
	e.side.addCost(costPoint{TS: minute(-5), Line: "project", Project: "other", Environment: "dev", Queue: "q1", Run: "x",
		Machine: "m1", MachineSeconds: 60, AmountMicros: micros(99), Currency: "USD"})

	w := e.do("GET", "/api/cost/queues?project=cinelabs", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	body := decodeBody[struct {
		Currency string          `json:"currency"`
		Queues   []queueCostJSON `json:"queues"`
	}](t, w)
	require.Equal(t, "USD", body.Currency)
	f := func(v float64) *float64 { return &v }
	n := func(v int64) *int64 { return &v }
	require.Equal(t, []queueCostJSON{
		// 10000 spent + 4 waiting and retrying × 1000.
		{Environment: "dev", Queue: "q1", Spent: 0.01, MachineSeconds: 360, EndedRuns: 5, MeanPerRun: f(0.001), Waiting: n(4), Projected: f(0.014)},
		{Environment: "dev", Queue: "q2", Spent: 0.008, MachineSeconds: 240, EndedRuns: 4},
		{Environment: "dev", Queue: "q3", Waiting: n(2)},
	}, body.Queues)

	w = e.do("GET", "/api/cost/queues?project=cinelabs&environment=prod", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"queues":[]`)
	for _, q := range []string{"", "?environment=dev", "?project=Bad_Name", "?project=cinelabs&environment=Bad_Env"} {
		w = e.do("GET", "/api/cost/queues"+q, "")
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	}
}

func TestCostMachines(t *testing.T) {
	e := startCost(t, 30)
	meteredMinutes(e, 0, 10)
	// A second spot machine of the same group, five minutes.
	for m := range 5 {
		e.side.addCost(costPoint{TS: minute(m), Line: "idle", Machine: "m3", MachineGroup: "spot-cpu", InstanceType: "e2-standard-4",
			Spot: true, SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b", MachineSeconds: 60,
			AmountMicros: micros(600), Currency: "USD"})
	}
	// A point before the range is not counted.
	e.side.addCost(costPoint{TS: minute(-24*60 - 30), Line: "idle", Machine: "m4", InstanceType: "old", MachineSeconds: 60})
	w := e.do("GET", "/api/cost/machines", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	body := decodeBody[struct {
		Currency string         `json:"currency"`
		From     time.Time      `json:"from"`
		To       time.Time      `json:"to"`
		Groups   []machineGroup `json:"groups"`
	}](t, w)
	require.Equal(t, "USD", body.Currency)
	require.Equal(t, minute(30), body.To)
	require.Equal(t, []machineGroup{
		{InstanceType: "e2-standard-4", Spot: true, SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b",
			MachineGroup: "spot-cpu", Machines: 2, MachineSeconds: 800, Amount: 0.011},
		{InstanceType: "n2-standard-8", Zone: "europe-west1-c", Machines: 1, MachineSeconds: 600, UnpricedSeconds: 600},
	}, body.Groups)
	w = e.do("GET", "/api/cost/machines?"+costQuery(0, 400*24*60), "")
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
}

// TestCostMachinesByProject: with project (and environment) the groups
// are the machines that project's pods ran on, with its share of their
// time and money only; bad names are refused.
func TestCostMachinesByProject(t *testing.T) {
	e := startCost(t, 30)
	meteredMinutes(e, 0, 10)
	e.side.addCost(costPoint{TS: minute(1), Line: "project", Project: "p1", Environment: "prod", Machine: "m5",
		InstanceType: "c2-standard-8", Zone: "europe-west1-d", MachineSeconds: 60})
	type body struct {
		Groups []machineGroup `json:"groups"`
	}
	w := e.do("GET", "/api/cost/machines?project=p1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, []machineGroup{
		{InstanceType: "e2-standard-4", Spot: true, SpotLabel: "cloud.google.com/gke-spot=true", Zone: "europe-west1-b",
			MachineGroup: "spot-cpu", Machines: 1, MachineSeconds: 300, Amount: 0.005},
		{InstanceType: "c2-standard-8", Zone: "europe-west1-d", Machines: 1, MachineSeconds: 60, UnpricedSeconds: 60},
	}, decodeBody[body](t, w).Groups)
	w = e.do("GET", "/api/cost/machines?project=p1&environment=prod", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, []machineGroup{
		{InstanceType: "c2-standard-8", Zone: "europe-west1-d", Machines: 1, MachineSeconds: 60, UnpricedSeconds: 60},
	}, decodeBody[body](t, w).Groups)
	for _, q := range []string{"?project=Bad_Name", "?project=p1&environment=Bad_Env"} {
		w = e.do("GET", "/api/cost/machines"+q, "")
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	}
}

func TestCostHistoryUnavailable(t *testing.T) {
	e := startCost(t, 30)
	e.side.setDown(true)
	for _, p := range []string{"/api/cost", "/api/cost/queues?project=p1", "/api/cost/machines"} {
		w := e.do("GET", p, "")
		require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		require.Equal(t, "5", w.Header().Get("Retry-After"))
	}
}

func TestCostNoHistory(t *testing.T) {
	n := start(t)
	for _, p := range []string{"/api/cost", "/api/cost/queues?project=p1", "/api/cost/machines"} {
		w := n.do("GET", p, "")
		require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
		require.Contains(t, errorOf(t, w), "no run history")
	}
}

func TestRunCarriesCost(t *testing.T) {
	e := startCost(t, 30)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.side.add(record("u1", "etl-1", "cinelabs", "dev", "etl", history.PhaseSucceeded, minute(-60)),
		record("u2", "etl-2", "cinelabs", "dev", "etl", history.PhaseSucceeded, minute(-30)))
	for m := range 3 {
		e.side.addCost(costPoint{TS: minute(m), Line: "project", Project: "cinelabs", Environment: "dev", Run: "u1",
			Machine: "m1", MachineSeconds: 30, AmountMicros: micros(250), Currency: "USD"})
	}
	e.side.addCost(costPoint{TS: minute(3), Line: "project", Project: "cinelabs", Environment: "dev", Run: "u1",
		Machine: "m9", MachineSeconds: 10})
	type withCost struct {
		Name string `json:"name"`
		Cost *struct {
			Amount          float64 `json:"amount"`
			MachineSeconds  float64 `json:"machineSeconds"`
			UnpricedSeconds float64 `json:"unpricedSeconds"`
			AtLeast         bool    `json:"atLeast"`
			Currency        string  `json:"currency"`
		} `json:"cost"`
	}
	get := func(path string) (withCost, string) {
		w := e.do("GET", path, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return decodeBody[withCost](t, w), w.Body.String()
	}
	d, _ := get("/api/envs/cinelabs/dev/runs/etl-1")
	require.NotNil(t, d.Cost)
	require.InDelta(t, 0.00075, d.Cost.Amount, 1e-12)
	require.InDelta(t, 100, d.Cost.MachineSeconds, 1e-9)
	require.InDelta(t, 10, d.Cost.UnpricedSeconds, 1e-9)
	require.True(t, d.Cost.AtLeast)
	require.Equal(t, "USD", d.Cost.Currency)
	// A run without points has no cost.
	_, raw := get("/api/envs/cinelabs/dev/runs/etl-2")
	require.NotContains(t, raw, `"cost"`)
	// A live run while the history is down: no cost either.
	e.makeRun(ns, "etl-3", v1alpha1.RunRunning)
	e.side.setDown(true)
	_, raw = get("/api/envs/cinelabs/dev/runs/etl-3")
	require.NotContains(t, raw, `"cost"`)
}
