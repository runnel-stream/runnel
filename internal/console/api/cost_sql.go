package api

// The SQL of the cost routes (cost.go) over the view cost of the run
// history, and the reading of its answers. As in history.go, request input
// never enters SQL text: every value is bound to a positional parameter,
// and what a request chooses that cannot be one (the grouping and the
// step) is taken from the fixed tables costGroups and costSteps.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// costNone is the key of the points a grouping column is empty for (a run
// started by no queue, an unpriced machine's group). No name of a project,
// pipeline, queue or machine holds a parenthesis.
const costNone = "(none)"

// costOther is the key the series past maxCostSeries are summed under.
const costOther = "other"

// costOverhead prefixes the line of an overhead point (system, idle) in a
// grouping by project, environment, pipeline or queue.
const costOverhead = "overhead: "

// costStep is a step of GET /api/cost: its length, the length in
// nanoseconds as SQL text, and the longest range it may cover.
type costStep struct {
	d     time.Duration
	nanos string
	limit time.Duration
	// limitText names the limit in a refusal.
	limitText string
}

var costSteps = map[string]costStep{
	"1m": {time.Minute, "60000000000", 31 * 24 * time.Hour, "31 days"},
	"5m": {5 * time.Minute, "300000000000", 31 * 24 * time.Hour, "31 days"},
	"1h": {time.Hour, "3600000000000", 366 * 24 * time.Hour, "366 days"},
	"1d": {24 * time.Hour, "86400000000000", 366 * 24 * time.Hour, "366 days"},
}

// overheadKey groups the points of line project by col, and those of
// another line under costOverhead and the line.
func overheadKey(col string) string {
	return "CASE WHEN line = 'project' THEN coalesce(" + col + ", '" + costNone + "') ELSE '" + costOverhead + "' || line END"
}

// costGroups maps a groupBy of GET /api/cost to the SQL of its key.
var costGroups = map[string]string{
	"line":         "line",
	"project":      overheadKey("project"),
	"environment":  overheadKey("environment"),
	"pipeline":     overheadKey("pipeline"),
	"queue":        overheadKey("queue"),
	"machine":      "coalesce(machine, '" + costNone + "')",
	"machineGroup": "coalesce(machineGroup, '" + costNone + "')",
	"instanceType": "coalesce(instanceType, '" + costNone + "')",
}

// The conditions of the cost queries, joined by AND.
const (
	costCondFrom     = "ts >= CAST(? AS TIMESTAMP_NS)"
	costCondTo       = "ts < CAST(? AS TIMESTAMP_NS)"
	costCondUpTo     = "ts <= CAST(? AS TIMESTAMP_NS)"
	costCondMetered  = "line <> 'tick'"
	costCondTick     = "line = 'tick'"
	costCondLine     = "line = ?"
	costCondProject  = "project = ?"
	costCondEnv      = "environment = ?"
	costCondPipeline = "pipeline = ?"
	costCondQueue    = "queue = ?"
	costCondInQueue  = "queue IS NOT NULL"
	costCondRun      = "run = ?"
	// costCondMachines is followed by a ? per machine and a parenthesis.
	costCondMachines = "machine IN ("
)

// costSums are the sums every aggregate of cost answers, in this order:
// the amount in micros as a BIGINT (DuckDB's sum of a BIGINT is a HUGEINT,
// which the sidecar answers as text), the machine-seconds, and the
// machine-seconds of unpriced points.
const costSums = "CAST(coalesce(sum(amountMicros), 0) AS BIGINT) AS amount, " +
	"coalesce(sum(machineSeconds), 0) AS machineSeconds, " +
	"coalesce(sum(machineSeconds) FILTER (WHERE amountMicros IS NULL), 0) AS unpricedSeconds"

// The cost queries: each a head, then the WHERE of a costWhere, then its
// tail.
const (
	// costTotalsHead: how many points, their sums, and the currency of
	// the newest priced one.
	costTotalsHead = "SELECT count(*) AS points, " + costSums +
		", arg_max(currency, ts) FILTER (WHERE amountMicros IS NOT NULL) AS currency FROM cost"
	// costKeysTail follows "SELECT <key> AS key, <sums> FROM cost WHERE …":
	// the keys of the largest amounts, one more than maxCostSeries.
	costKeysTail = " GROUP BY ALL ORDER BY amount DESC, machineSeconds DESC, key LIMIT 51"
	// costSeriesHead is followed by a step's nanoseconds, then
	// costSeriesKey, the key, and costSeriesSums: the sums per bucket
	// (its number since the epoch) and key.
	costSeriesHead = "SELECT epoch_ns(ts) // "
	costSeriesKey  = " AS bucket, "
	costSeriesSums = " AS key, " + costSums + " FROM cost"
	costGroupTail  = " GROUP BY ALL"
	// costGroupsHead … costGroupsTail wrap a series query: how many rows
	// it answers.
	costGroupsHead = "SELECT count(*) AS groups FROM ("
	costGroupsTail = ")"
	// costFirstTickSQL: the first minute the meter ever ran.
	costFirstTickSQL = "SELECT min(ts) AS first FROM cost WHERE " + costCondTick
	// costTickRunsHead: of the minutes with a tick (DISTINCT: a retried
	// write keeps a tick twice only before the view drops it), the first,
	// the last, and each that follows a minute without one, with the
	// tick before it.
	costTickRunsHead = "SELECT ts, prev FROM (SELECT ts, lag(ts) OVER (ORDER BY ts) AS prev, " +
		"lead(ts) OVER (ORDER BY ts) AS next FROM (SELECT DISTINCT ts FROM cost"
	costTickRunsTail = ")) WHERE prev IS NULL OR next IS NULL OR ts > prev + INTERVAL 1 MINUTE ORDER BY ts LIMIT "
	// costBurnTicksHead: the newest minutes with a tick.
	costBurnTicksHead = "SELECT DISTINCT ts FROM cost"
	costBurnTicksTail = " ORDER BY ts DESC LIMIT 15"
	// costMachinesHead: the machine groups seen, largest first.
	costMachinesHead = "SELECT instanceType, spot, spotLabel, zone, machineGroup, count(DISTINCT machine) AS machines, " +
		costSums + " FROM cost"
	costMachinesTail = " GROUP BY ALL ORDER BY machineSeconds DESC, instanceType, zone, machineGroup LIMIT 200"
	// costUsesHead: per machine, the last minute a Run's pod was on it, and
	// the first it was seen in.
	costUsesHead = "SELECT machine, max(ts) FILTER (WHERE line = 'project') AS used, min(ts) AS first FROM cost"
	// costQueuesHead: what each queue spent.
	costQueuesHead = "SELECT environment, queue, " + costSums + " FROM cost"
	// costEndedHead … costEndedTail: per queue, its runs that ended since
	// the bound argument, and what they spent.
	costEndedHead = "SELECT environment, queue, count(*) AS runs, CAST(sum(amount) AS BIGINT) AS amount, " +
		"sum(unpricedSeconds) AS unpricedSeconds FROM (SELECT environment, queue, run, " + costSums + " FROM cost"
	costEndedTail = " GROUP BY ALL) WHERE run IN (SELECT uid FROM runs WHERE endedAt >= CAST(? AS TIMESTAMP_NS)) GROUP BY ALL"
)

// maxCostSeries is how many series GET /api/cost answers besides
// costOther; maxGaps how many gaps.
const (
	maxCostSeries = 50
	maxGaps       = 500
	// maxCostRows bounds the (bucket, key) rows one answer of GET
	// /api/cost is made of: past it, the request is refused for a larger
	// step or a shorter range.
	maxCostRows = 200_000
	// maxSeriesDepth bounds the halvings of a series the sidecar cuts
	// short: 2^16 parts of a range of at most 366 days are under ten
	// minutes each.
	maxSeriesDepth = 16
	// tickRunsLimit is the most rows of tickRunsStmt: enough for maxGaps
	// gaps and the first and last tick, and one to tell there are more.
	tickRunsLimit = maxGaps + 3
	// burnMinutes are the minutes the burn rate is taken over, at most;
	// minBurnMinutes at least, within burnWindow before to.
	burnMinutes    = 15
	minBurnMinutes = 5
	burnWindow     = 30 * time.Minute
)

// errCostTooDense is a series of more than maxCostRows rows.
var errCostTooDense = errors.New("the range holds too many points at this step: choose a larger step or a shorter range")

// costWhere is a WHERE of a cost query: its conditions and their args.
type costWhere struct {
	conds []string
	args  []any
}

func (w *costWhere) add(cond string, args ...any) {
	w.conds = append(w.conds, cond)
	w.args = append(w.args, args...)
}

// span adds [from, to).
func (w *costWhere) span(from, to time.Time) {
	w.add(costCondFrom, sqlTime(from))
	w.add(costCondTo, sqlTime(to))
}

func (w *costWhere) sql() string {
	if len(w.conds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(w.conds, " AND ")
}

// costFilters are the filters of a request. A project, environment,
// pipeline or queue keeps line project only (no other line has one).
type costFilters struct {
	line, project, environment, pipeline, queue string
}

func (f costFilters) apply(w *costWhere) {
	if f.line != "" {
		w.add(costCondLine, f.line)
	} else {
		w.add(costCondMetered)
	}
	for _, c := range []struct{ cond, v string }{{costCondProject, f.project}, {costCondEnv, f.environment},
		{costCondPipeline, f.pipeline}, {costCondQueue, f.queue}} {
		if c.v != "" {
			w.add(c.cond, c.v)
		}
	}
}

// --- reading answers ---

// scanRow reads row's leading values into dst: *int64 (a number, or a
// number as text, as the sidecar answers a HUGEINT), *float64, *string and
// *bool (null as the zero value), and **time.Time (RFC 3339; null as nil).
func scanRow(row []json.RawMessage, dst ...any) error {
	if len(row) < len(dst) {
		return fmt.Errorf("%d columns, not %d", len(row), len(dst))
	}
	for i, d := range dst {
		v := row[i]
		null := len(v) == 0 || string(v) == "null"
		var err error
		switch p := d.(type) {
		case *int64:
			*p = 0
			if !null {
				var s string
				if json.Unmarshal(v, &s) == nil {
					*p, err = strconv.ParseInt(s, 10, 64)
				} else {
					err = json.Unmarshal(v, p)
				}
			}
		case *float64:
			*p = 0
			if !null {
				err = json.Unmarshal(v, p)
			}
		case *string:
			*p = ""
			if !null {
				err = json.Unmarshal(v, p)
			}
		case *bool:
			*p = false
			if !null {
				err = json.Unmarshal(v, p)
			}
		case **time.Time:
			*p = nil
			if !null {
				var s string
				if err = json.Unmarshal(v, &s); err == nil {
					var t time.Time
					if t, err = time.Parse(time.RFC3339Nano, s); err == nil {
						t = t.UTC()
						*p = &t
					}
				}
			}
		default:
			return fmt.Errorf("cannot read into %T", d)
		}
		if err != nil {
			return fmt.Errorf("column %d: %v", i, err)
		}
	}
	return nil
}

// costAnswerError is an answer of the sidecar to a cost query that is not
// as asked.
func costAnswerError(err error) error {
	return fmt.Errorf("the run history's cost answer is not as asked: %v", err)
}

// sums are the sums of a set of cost points.
type sums struct {
	micros          int64
	machineSeconds  float64
	unpricedSeconds float64
}

func (s *sums) add(o sums) {
	s.micros += o.micros
	s.machineSeconds += o.machineSeconds
	s.unpricedSeconds += o.unpricedSeconds
}

// money is micros in the currency.
func money(micros int64) float64 { return float64(micros) / 1e6 }

// --- statements ---

// costStmt is one cost query: its SQL and the args bound to it. The
// builders below are all the SQL the cost routes send (a golden test
// renders each, and the query module runs them on DuckDB).
type costStmt struct {
	SQL  string `json:"sql"`
	Args []any  `json:"args"`
}

func stmt(sql string, args []any) costStmt {
	if args == nil {
		args = []any{}
	}
	return costStmt{SQL: sql, Args: args}
}

// totalsStmt sums the points of w.
func totalsStmt(w costWhere) costStmt { return stmt(costTotalsHead+w.sql(), w.args) }

// keysStmt lists the keys (SQL key) of the points of w, the largest
// amount first, at most maxCostSeries+1.
func keysStmt(key string, w costWhere) costStmt {
	return stmt("SELECT "+key+costSeriesSums+w.sql()+costKeysTail, w.args)
}

// seriesStmt sums the points in [from, to) that f keeps per bucket of
// step and key; with top set, a key not among it as costOther.
func seriesStmt(step costStep, key string, top []string, f costFilters, from, to time.Time) costStmt {
	expr, args := key, []any{}
	if len(top) > 0 {
		expr = "CASE WHEN (" + key + ") IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(top)), ", ") + ") THEN " +
			key + " ELSE '" + costOther + "' END"
		for _, k := range top {
			args = append(args, k)
		}
	}
	var w costWhere
	w.span(from, to)
	f.apply(&w)
	return stmt(costSeriesHead+step.nanos+costSeriesKey+expr+costSeriesSums+w.sql()+costGroupTail, append(args, w.args...))
}

// groupsStmt counts the rows seriesStmt would answer.
func groupsStmt(series costStmt) costStmt {
	return stmt(costGroupsHead+series.SQL+costGroupsTail, series.Args)
}

func firstTickStmt() costStmt { return stmt(costFirstTickSQL, nil) }

// tickRunsStmt lists the ticks of [from, to) that start or end a run of
// minutes with one, at most maxGaps+3.
func tickRunsStmt(from, to time.Time) costStmt {
	var w costWhere
	w.add(costCondTick)
	w.span(from, to)
	return stmt(costTickRunsHead+w.sql()+costTickRunsTail+strconv.Itoa(tickRunsLimit), w.args)
}

// burnTicksStmt lists the newest minutes with a tick at or before to,
// within burnWindow of it, at most burnMinutes.
func burnTicksStmt(to time.Time) costStmt {
	var w costWhere
	w.add(costCondTick)
	w.add(costCondFrom, sqlTime(to.Add(-burnWindow)))
	w.add(costCondUpTo, sqlTime(to))
	return stmt(costBurnTicksHead+w.sql()+costBurnTicksTail, w.args)
}

// machinesStmt lists the machine groups of the points in [from, to) that
// f keeps.
func machinesStmt(from, to time.Time, f costFilters) costStmt {
	var w costWhere
	w.span(from, to)
	f.apply(&w)
	return stmt(costMachinesHead+w.sql()+costMachinesTail, w.args)
}

// usesStmt says of each of machines, from from on, the last minute a Run's
// pod was on it and the first it was seen in.
func usesStmt(from time.Time, machines []string) costStmt {
	var w costWhere
	w.add(costCondFrom, sqlTime(from))
	args := make([]any, len(machines))
	for i, m := range machines {
		args[i] = m
	}
	w.add(costCondMachines+strings.TrimSuffix(strings.Repeat("?, ", len(machines)), ", ")+")", args...)
	return stmt(costUsesHead+w.sql()+costGroupTail, w.args)
}

// queuesStmt sums the points of project's queues (of env, when set) by
// queue: all of them, or with since set, those of the runs that ended
// since it, with how many runs.
func queuesStmt(project, env string, since *time.Time) costStmt {
	var w costWhere
	w.add(costCondProject, project)
	if env != "" {
		w.add(costCondEnv, env)
	}
	w.add(costCondInQueue)
	if since != nil {
		return stmt(costEndedHead+w.sql()+costEndedTail, append(slices.Clone(w.args), sqlTime(*since)))
	}
	return stmt(costQueuesHead+w.sql()+costGroupTail, w.args)
}

// --- queries ---

func (h *History) run(ctx context.Context, s costStmt) (*histResult, error) {
	return h.query(ctx, s.SQL, s.Args)
}

// costTotals sums the points of w: how many, their sums, and the currency
// of the newest priced one ("" when none is).
func (h *History) costTotals(ctx context.Context, w costWhere) (n int64, s sums, currency string, err error) {
	res, err := h.run(ctx, totalsStmt(w))
	if err != nil {
		return 0, sums{}, "", err
	}
	if len(res.Rows) != 1 {
		return 0, sums{}, "", costAnswerError(fmt.Errorf("%d rows of totals", len(res.Rows)))
	}
	if err := scanRow(res.Rows[0], &n, &s.micros, &s.machineSeconds, &s.unpricedSeconds, &currency); err != nil {
		return 0, sums{}, "", costAnswerError(err)
	}
	return n, s, currency, nil
}

// machineUse is what the points of a machine say: the last minute a Run's
// pod was on it (nil: none), and the first it was seen in.
type machineUse struct{ used, first *time.Time }

// machineUses are the uses of machines from from on; one without a point
// is left out.
func (h *History) machineUses(ctx context.Context, from time.Time, machines []string) (map[string]machineUse, error) {
	res, err := h.run(ctx, usesStmt(from, machines))
	if err != nil {
		return nil, err
	}
	out := make(map[string]machineUse, len(res.Rows))
	for _, row := range res.Rows {
		var m string
		var u machineUse
		if err := scanRow(row, &m, &u.used, &u.first); err != nil {
			return nil, costAnswerError(err)
		}
		out[m] = u
	}
	return out, nil
}

// costKeys are the keys (SQL key) of the points of w, the largest amount
// first, at most maxCostSeries+1.
func (h *History) costKeys(ctx context.Context, key string, w costWhere) ([]string, error) {
	res, err := h.run(ctx, keysStmt(key, w))
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		var k string
		if err := scanRow(row, &k); err != nil {
			return nil, costAnswerError(err)
		}
		out = append(out, k)
	}
	return out, nil
}

// seriesRow is the sums of one key in one bucket.
type seriesRow struct {
	bucket int64
	key    string
	sums
}

// costSeries reads the sums per bucket of step and key of the points in
// [from, to) that f keeps, at most limit rows (errCostTooDense past it).
// With top set, a key not among it is summed as costOther. An answer the
// sidecar cut short is first measured: past limit it is refused without
// reading more; else it is read again in halves (costSeriesParts).
func (h *History) costSeries(ctx context.Context, step costStep, key string, top []string, f costFilters, from, to time.Time, limit int) ([]seriesRow, error) {
	s := seriesStmt(step, key, top, f, from, to)
	res, err := h.run(ctx, s)
	if err != nil {
		return nil, err
	}
	if !res.Truncated {
		if len(res.Rows) > limit {
			return nil, errCostTooDense
		}
		return seriesRows(res)
	}
	res, err = h.run(ctx, groupsStmt(s))
	if err != nil {
		return nil, err
	}
	var n int64
	if len(res.Rows) != 1 || scanRow(res.Rows[0], &n) != nil {
		return nil, costAnswerError(errors.New("no count of its rows"))
	}
	if n > int64(limit) {
		return nil, errCostTooDense
	}
	return h.costSeriesHalves(ctx, step, key, top, f, from, to, 0)
}

// costSeriesParts reads [from, to), in halves while the sidecar cuts an
// answer short.
func (h *History) costSeriesParts(ctx context.Context, step costStep, key string, top []string, f costFilters, from, to time.Time, depth int) ([]seriesRow, error) {
	res, err := h.run(ctx, seriesStmt(step, key, top, f, from, to))
	if err != nil {
		return nil, err
	}
	if !res.Truncated {
		return seriesRows(res)
	}
	return h.costSeriesHalves(ctx, step, key, top, f, from, to, depth)
}

// costSeriesHalves reads the two halves of [from, to) (costSeriesParts),
// at most maxSeriesDepth halvings deep. The halves split at a minute,
// which may be within a bucket: buildSeries sums a bucket's rows.
func (h *History) costSeriesHalves(ctx context.Context, step costStep, key string, top []string, f costFilters, from, to time.Time, depth int) ([]seriesRow, error) {
	mid := from.Add(to.Sub(from) / 2).Truncate(time.Minute)
	if depth >= maxSeriesDepth || !mid.After(from) || !mid.Before(to) {
		return nil, costAnswerError(errors.New("its series stays cut short however small the part"))
	}
	a, err := h.costSeriesParts(ctx, step, key, top, f, from, mid, depth+1)
	if err != nil {
		return nil, err
	}
	b, err := h.costSeriesParts(ctx, step, key, top, f, mid, to, depth+1)
	if err != nil {
		return nil, err
	}
	return append(a, b...), nil
}

func seriesRows(res *histResult) ([]seriesRow, error) {
	out := make([]seriesRow, 0, len(res.Rows))
	for _, row := range res.Rows {
		var r seriesRow
		if err := scanRow(row, &r.bucket, &r.key, &r.micros, &r.machineSeconds, &r.unpricedSeconds); err != nil {
			return nil, costAnswerError(err)
		}
		out = append(out, r)
	}
	return out, nil
}

// costGap is a run of minutes without a tick: the meter did not run.
type costGap struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// costGaps are the gaps of the minutes in [from, to) after the first tick
// ever, at most maxGaps; truncated when there are more.
func (h *History) costGaps(ctx context.Context, from, to time.Time) (gaps []costGap, truncated bool, err error) {
	gaps = []costGap{}
	res, err := h.run(ctx, firstTickStmt())
	if err != nil {
		return nil, false, err
	}
	var first *time.Time
	if len(res.Rows) > 0 {
		if err := scanRow(res.Rows[0], &first); err != nil {
			return nil, false, costAnswerError(err)
		}
	}
	if first == nil {
		return gaps, false, nil
	}
	lo := from.Add(time.Minute - 1).Truncate(time.Minute) // the first whole minute
	if first.After(lo) {
		lo = *first
	}
	if !lo.Before(to) {
		return gaps, false, nil
	}
	res, err = h.run(ctx, tickRunsStmt(lo, to))
	if err != nil {
		return nil, false, err
	}
	add := func(a, b time.Time) {
		if b.After(to) {
			b = to
		}
		if a.Before(b) {
			gaps = append(gaps, costGap{From: a, To: b})
		}
	}
	if len(res.Rows) == 0 {
		add(lo, to)
		return gaps, false, nil
	}
	var last time.Time
	for i, row := range res.Rows {
		var ts, prev *time.Time
		if err := scanRow(row, &ts, &prev); err != nil || ts == nil {
			return nil, false, costAnswerError(fmt.Errorf("a tick: %v", err))
		}
		switch {
		case i == 0:
			add(lo, *ts)
		case prev != nil && ts.After(prev.Add(time.Minute)):
			add(prev.Add(time.Minute), *ts)
		}
		last = *ts
	}
	truncated = len(res.Rows) >= tickRunsLimit
	if !truncated {
		add(last.Add(time.Minute), to)
	}
	if len(gaps) > maxGaps {
		gaps, truncated = gaps[:maxGaps], true
	}
	return gaps, truncated, nil
}

// costBurnTicks are the newest minutes with a tick at or before to, within
// burnWindow of it, at most burnMinutes, newest first.
func (h *History) costBurnTicks(ctx context.Context, to time.Time) ([]time.Time, error) {
	res, err := h.run(ctx, burnTicksStmt(to))
	if err != nil {
		return nil, err
	}
	out := make([]time.Time, 0, len(res.Rows))
	for _, row := range res.Rows {
		var ts *time.Time
		if err := scanRow(row, &ts); err != nil || ts == nil {
			return nil, costAnswerError(fmt.Errorf("a tick: %v", err))
		}
		out = append(out, *ts)
	}
	return out, nil
}

// machineGroup is the machines of one kind seen in a range.
type machineGroup struct {
	InstanceType    string  `json:"instanceType"`
	Spot            bool    `json:"spot"`
	SpotLabel       string  `json:"spotLabel"`
	Zone            string  `json:"zone"`
	MachineGroup    string  `json:"machineGroup"`
	Machines        int64   `json:"machines"`
	MachineSeconds  float64 `json:"machineSeconds"`
	UnpricedSeconds float64 `json:"unpricedSeconds"`
	Amount          float64 `json:"amount"`
}

// costMachines are the machine groups of the points in [from, to) that f
// keeps, largest first, at most 200.
func (h *History) costMachines(ctx context.Context, from, to time.Time, f costFilters) ([]machineGroup, error) {
	res, err := h.run(ctx, machinesStmt(from, to, f))
	if err != nil {
		return nil, err
	}
	out := make([]machineGroup, 0, len(res.Rows))
	for _, row := range res.Rows {
		var g machineGroup
		var micros int64
		if err := scanRow(row, &g.InstanceType, &g.Spot, &g.SpotLabel, &g.Zone, &g.MachineGroup, &g.Machines,
			&micros, &g.MachineSeconds, &g.UnpricedSeconds); err != nil {
			return nil, costAnswerError(err)
		}
		g.Amount = money(micros)
		out = append(out, g)
	}
	return out, nil
}

// queueKey is a queue of an environment.
type queueKey struct{ env, queue string }

// queueSpend is what a queue's points add up to, and with runs, how many
// runs they were.
type queueSpend struct {
	sums
	runs int64
}

// costQueues sums the points of project's queues (of env, when set), by
// queue: all of them, or with since set, those of the runs that ended
// since it.
func (h *History) costQueues(ctx context.Context, project, env string, since *time.Time) (map[queueKey]queueSpend, error) {
	res, err := h.run(ctx, queuesStmt(project, env, since))
	if err != nil {
		return nil, err
	}
	out := map[queueKey]queueSpend{}
	for _, row := range res.Rows {
		var k queueKey
		var s queueSpend
		if since != nil {
			err = scanRow(row, &k.env, &k.queue, &s.runs, &s.micros, &s.unpricedSeconds)
		} else {
			err = scanRow(row, &k.env, &k.queue, &s.micros, &s.machineSeconds, &s.unpricedSeconds)
		}
		if err != nil {
			return nil, costAnswerError(err)
		}
		out[k] = s
	}
	return out, nil
}

// burnRate is the amount per hour of micros spent over minutes.
func burnRate(micros int64, minutes int) float64 { return money(micros * 60 / int64(minutes)) }
