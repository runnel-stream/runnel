package api

// The cost routes: what the cluster's machines cost over time, read from
// the cost points the operator's meter writes into the run history (the
// view cost of the sidecar runnel-query; cost_sql.go has the SQL), the
// projection of a project's queues, and the machine groups seen:
//
//	GET /api/cost?from&to&step&project&environment&pipeline&queue&line&groupBy
//	GET /api/cost/queues?project&environment
//	GET /api/cost/machines?from&to&project&environment
//
// Every amount is summed as integer micros and divided once, here. The
// price list is pricelist.go; a run's cost is in GET .../runs/{run}
// (runs.go).

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
)

// costDefaultRange is the range of a request that names neither from nor
// to: the last day.
const costDefaultRange = 24 * time.Hour

// costLines are the lines a request may filter by (tick is no cost).
var costLines = []string{"project", "system", "idle"}

// queueMeanRuns is how many runs of a queue that ended in the last
// queueMeanWindow its mean cost per run needs.
const (
	queueMeanRuns   = 5
	queueMeanWindow = 24 * time.Hour
)

type costBucket struct {
	TS              time.Time `json:"ts"`
	Amount          float64   `json:"amount"`
	MachineSeconds  float64   `json:"machineSeconds"`
	UnpricedSeconds float64   `json:"unpricedSeconds"`
}

type costSeriesView struct {
	Key     string       `json:"key"`
	Buckets []costBucket `json:"buckets"`
}

// costSummary sums the range. AtLeast says part of the time had no price,
// so that every amount is at least what it says; TodayAtLeast says the
// same of Today, from today's own points (a short range may leave out
// unpriced time earlier today). BurnPerHour is null
// with fewer than minBurnMinutes metered minutes before to; BurnFrom and
// BurnTo bound the minutes it was taken over.
type costSummary struct {
	Amount          float64    `json:"amount"`
	MachineSeconds  float64    `json:"machineSeconds"`
	UnpricedSeconds float64    `json:"unpricedSeconds"`
	AtLeast         bool       `json:"atLeast"`
	Today           float64    `json:"today"`
	TodayAtLeast    bool       `json:"todayAtLeast"`
	BurnPerHour     *float64   `json:"burnPerHour"`
	BurnFrom        *time.Time `json:"burnFrom"`
	BurnTo          *time.Time `json:"burnTo"`
}

// costView is the body of GET /api/cost. From, To, Step and GroupBy are
// those the answer was made with (the defaults filled in).
type costView struct {
	Currency      string           `json:"currency"`
	From          time.Time        `json:"from"`
	To            time.Time        `json:"to"`
	Step          string           `json:"step"`
	GroupBy       string           `json:"groupBy"`
	Series        []costSeriesView `json:"series"`
	Gaps          []costGap        `json:"gaps"`
	GapsTruncated bool             `json:"gapsTruncated,omitempty"`
	Summary       costSummary      `json:"summary"`
}

// costRange reads from and to of q: the last costDefaultRange before now
// when neither is given, a day before to or up to now when one is. It
// answers 400 itself.
func (a *api) costRange(w http.ResponseWriter, q url.Values) (from, to time.Time, ok bool) {
	f, ok := timeParam(w, q, "from")
	if !ok {
		return from, to, false
	}
	t, ok := timeParam(w, q, "to")
	if !ok {
		return from, to, false
	}
	to = a.Now().UTC()
	if t != nil {
		to = *t
	}
	from = to.Add(-costDefaultRange)
	if f != nil {
		from = *f
	}
	if !to.After(from) {
		writeError(w, http.StatusBadRequest, "to must be after from")
		return from, to, false
	}
	return from, to, true
}

// costFilterParams reads the filters of q. It answers 400 itself.
func costFilterParams(w http.ResponseWriter, q url.Values) (costFilters, bool) {
	f := costFilters{line: q.Get("line"), project: q.Get("project"), environment: q.Get("environment"),
		pipeline: q.Get("pipeline"), queue: q.Get("queue")}
	switch {
	case f.line != "" && !slices.Contains(costLines, f.line):
		writeError(w, http.StatusBadRequest, "line %q is not one of %s", f.line, strings.Join(costLines, ", "))
	case f.project != "" && !isLabel(f.project):
		writeError(w, http.StatusBadRequest, "project %q is not a project name", f.project)
	case f.environment != "" && !isLabel(f.environment):
		writeError(w, http.StatusBadRequest, "environment %q is not an environment name", f.environment)
	case f.pipeline != "" && !isSubdomain(f.pipeline):
		writeError(w, http.StatusBadRequest, "pipeline %q is not a pipeline name", f.pipeline)
	case f.queue != "" && !isLabel(f.queue):
		writeError(w, http.StatusBadRequest, "queue %q is not a queue name", f.queue)
	default:
		return f, true
	}
	return f, false
}

// currencyOr is c, else the PriceList's currency, else "".
func (a *api) currencyOr(ctx context.Context, c string) string {
	if c != "" {
		return c
	}
	var pl v1alpha1.PriceList
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: priceListName}, &pl); err != nil {
		return ""
	}
	return pl.Spec.Currency
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// buildSeries makes the series of rows (of buckets of step), the largest
// amount first and costOther last; a key's rows of one bucket (read in two
// halves) are summed.
func buildSeries(rows []seriesRow, step costStep) []costSeriesView {
	type acc struct {
		total   sums
		buckets map[int64]*sums
	}
	byKey := map[string]*acc{}
	for _, r := range rows {
		k := byKey[r.key]
		if k == nil {
			k = &acc{buckets: map[int64]*sums{}}
			byKey[r.key] = k
		}
		b := k.buckets[r.bucket]
		if b == nil {
			b = &sums{}
			k.buckets[r.bucket] = b
		}
		b.add(r.sums)
		k.total.add(r.sums)
	}
	keys := sortedKeys(byKey)
	slices.SortStableFunc(keys, func(x, y string) int {
		a, b := byKey[x].total, byKey[y].total
		switch {
		case (x == costOther) != (y == costOther):
			if x == costOther {
				return 1
			}
			return -1
		case a.micros != b.micros:
			if a.micros > b.micros {
				return -1
			}
			return 1
		case a.machineSeconds != b.machineSeconds:
			if a.machineSeconds > b.machineSeconds {
				return -1
			}
			return 1
		}
		return 0
	})
	out := make([]costSeriesView, 0, len(keys))
	for _, k := range keys {
		acc := byKey[k]
		bs := make([]int64, 0, len(acc.buckets))
		for b := range acc.buckets {
			bs = append(bs, b)
		}
		slices.Sort(bs)
		s := costSeriesView{Key: k, Buckets: make([]costBucket, 0, len(bs))}
		for _, b := range bs {
			v := acc.buckets[b]
			s.Buckets = append(s.Buckets, costBucket{TS: time.Unix(0, b*int64(step.d)).UTC(), Amount: money(v.micros),
				MachineSeconds: v.machineSeconds, UnpricedSeconds: v.unpricedSeconds})
		}
		out = append(out, s)
	}
	return out
}

// costRoute answers GET /api/cost.
func (a *api) costRoute(w http.ResponseWriter, r *http.Request) {
	if a.noHistory(w) {
		return
	}
	q := r.URL.Query()
	stepName := q.Get("step")
	if stepName == "" {
		stepName = "5m"
	}
	step, ok := costSteps[stepName]
	if !ok {
		writeError(w, http.StatusBadRequest, "step %q is not one of 1m, 5m, 1h, 1d", stepName)
		return
	}
	group := q.Get("groupBy")
	if group == "" {
		group = "line"
	}
	key, ok := costGroups[group]
	if !ok {
		writeError(w, http.StatusBadRequest, "groupBy %q is not one of %s", group, strings.Join(sortedKeys(costGroups), ", "))
		return
	}
	f, ok := costFilterParams(w, q)
	if !ok {
		return
	}
	from, to, ok := a.costRange(w, q)
	if !ok {
		return
	}
	if to.Sub(from) > step.limit {
		writeError(w, http.StatusBadRequest, "a range at step %s may be at most %s; choose a larger step or a shorter range", stepName, step.limitText)
		return
	}
	ctx := r.Context()
	v := costView{From: from, To: to, Step: stepName, GroupBy: group}
	if err := a.costBody(ctx, &v, step, key, f); err != nil {
		if errors.Is(err, errCostTooDense) {
			writeError(w, http.StatusBadRequest, "%v", err)
			return
		}
		writeHistoryError(w, err)
		return
	}
	v.Currency = a.currencyOr(ctx, v.Currency)
	writeJSON(w, http.StatusOK, v)
}

// costBody fills v's series, gaps, summary and currency (from the
// points), for step, key and f.
func (a *api) costBody(ctx context.Context, v *costView, step costStep, key string, f costFilters) error {
	h := a.History
	var span costWhere
	span.span(v.From, v.To)
	f.apply(&span)
	keys, err := h.costKeys(ctx, key, span)
	if err != nil {
		return err
	}
	var top []string
	if len(keys) > maxCostSeries {
		top = keys[:maxCostSeries]
	}
	rows, err := h.costSeries(ctx, step, key, top, f, v.From, v.To, a.costRows)
	if err != nil {
		return err
	}
	v.Series = buildSeries(rows, step)

	_, total, currency, err := h.costTotals(ctx, span)
	if err != nil {
		return err
	}
	v.Currency = currency
	v.Summary.Amount, v.Summary.MachineSeconds, v.Summary.UnpricedSeconds = money(total.micros), total.machineSeconds, total.unpricedSeconds
	v.Summary.AtLeast = total.unpricedSeconds > 0

	// Today: the UTC day of to, up to to, whatever from.
	var today costWhere
	today.span(v.To.Truncate(24*time.Hour), v.To)
	f.apply(&today)
	_, todays, _, err := h.costTotals(ctx, today)
	if err != nil {
		return err
	}
	v.Summary.Today = money(todays.micros)
	v.Summary.TodayAtLeast = todays.unpricedSeconds > 0

	// The burn rate: the newest minutes the meter ran, at or before to.
	ticks, err := h.costBurnTicks(ctx, v.To)
	if err != nil {
		return err
	}
	if len(ticks) >= minBurnMinutes {
		bFrom, bTo := ticks[len(ticks)-1], ticks[0].Add(time.Minute)
		var burn costWhere
		burn.span(bFrom, bTo)
		f.apply(&burn)
		_, s, _, err := h.costTotals(ctx, burn)
		if err != nil {
			return err
		}
		rate := burnRate(s.micros, len(ticks))
		v.Summary.BurnPerHour, v.Summary.BurnFrom, v.Summary.BurnTo = &rate, &bFrom, &bTo
	}

	// Gaps: up to the last minute surely closed (the meter writes a
	// minute after it ends), whatever the filters.
	end := a.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	if v.To.Before(end) {
		end = v.To
	}
	v.Gaps, v.GapsTruncated, err = h.costGaps(ctx, v.From, end)
	return err
}

// queueCost is a queue's line of GET /api/cost/queues. MachineSeconds and
// UnpricedSeconds are those of Spent (a console shows "no price" when all
// of them are unpriced). MeanPerRun is null
// with fewer than queueMeanRuns runs that ended in the last
// queueMeanWindow; Waiting null when the Queue is gone; Projected null
// with either.
type queueCost struct {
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

// costQueuesRoute answers GET /api/cost/queues?project&environment: per
// queue of the project (of the environment), its Queue's or its points',
// what it spent (all the history kept), the mean of its recent runs, and
// what it will have spent once its waiting and retrying items have run.
func (a *api) costQueuesRoute(w http.ResponseWriter, r *http.Request) {
	if a.noHistory(w) {
		return
	}
	q := r.URL.Query()
	project, env := q.Get("project"), q.Get("environment")
	switch {
	case project == "":
		writeError(w, http.StatusBadRequest, "project is required")
		return
	case !isLabel(project):
		writeError(w, http.StatusBadRequest, "project %q is not a project name", project)
		return
	case env != "" && !isLabel(env):
		writeError(w, http.StatusBadRequest, "environment %q is not an environment name", env)
		return
	}
	ctx := r.Context()
	// The Queues of the project's environments, as they are now.
	waiting := map[queueKey]int64{}
	var p v1alpha1.Project
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: project}, &p); client.IgnoreNotFound(err) != nil {
		writeAPIError(w, err)
		return
	}
	for _, s := range p.Status.Environments {
		if s.Namespace == "" || (env != "" && s.Name != env) {
			continue
		}
		var list v1alpha1.QueueList
		if err := a.Reader.List(ctx, &list, client.InNamespace(s.Namespace)); err != nil {
			writeAPIError(w, err)
			return
		}
		for _, qu := range list.Items {
			waiting[queueKey{s.Name, qu.Name}] = qu.Status.Waiting + qu.Status.Retrying
		}
	}
	spent, err := a.History.costQueues(ctx, project, env, nil)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	since := a.Now().UTC().Add(-queueMeanWindow)
	ended, err := a.History.costQueues(ctx, project, env, &since)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	var cw costWhere
	cw.add(costCondProject, project)
	if env != "" {
		cw.add(costCondEnv, env)
	}
	_, _, currency, err := a.History.costTotals(ctx, cw)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	all := map[queueKey]bool{}
	for k := range waiting {
		all[k] = true
	}
	for k := range spent {
		all[k] = true
	}
	keys := make([]queueKey, 0, len(all))
	for k := range all {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y queueKey) int {
		if c := strings.Compare(x.env, y.env); c != 0 {
			return c
		}
		return strings.Compare(x.queue, y.queue)
	})
	out := make([]queueCost, 0, len(keys))
	for _, k := range keys {
		s, e := spent[k], ended[k]
		c := queueCost{Environment: k.env, Queue: k.queue, Spent: money(s.micros), MachineSeconds: s.machineSeconds, UnpricedSeconds: s.unpricedSeconds,
			EndedRuns: e.runs}
		c.AtLeast = s.unpricedSeconds > 0 || e.unpricedSeconds > 0
		var mean int64
		if e.runs >= queueMeanRuns {
			mean = e.micros / e.runs
			m := money(mean)
			c.MeanPerRun = &m
		}
		if n, ok := waiting[k]; ok {
			c.Waiting = &n
		}
		if c.MeanPerRun != nil && c.Waiting != nil {
			proj := money(s.micros + *c.Waiting*mean)
			c.Projected = &proj
		}
		out = append(out, c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"currency": a.currencyOr(ctx, currency), "queues": out})
}

// costMachinesRoute answers GET /api/cost/machines?from&to (the last day
// by default): the machine groups seen, by instance type, spot, the label
// that said spot, zone and PriceList entry, the most machine-seconds
// first, at most 200. The Prices tab of the console lists them and makes
// a PriceList entry from one. With project (and environment), as in GET
// /api/cost, only that project's points count: the machines its pods ran
// on, with its share of their time and money.
func (a *api) costMachinesRoute(w http.ResponseWriter, r *http.Request) {
	if a.noHistory(w) {
		return
	}
	q := r.URL.Query()
	f := costFilters{project: q.Get("project"), environment: q.Get("environment")}
	switch {
	case f.project != "" && !isLabel(f.project):
		writeError(w, http.StatusBadRequest, "project %q is not a project name", f.project)
		return
	case f.environment != "" && !isLabel(f.environment):
		writeError(w, http.StatusBadRequest, "environment %q is not an environment name", f.environment)
		return
	}
	from, to, ok := a.costRange(w, q)
	if !ok {
		return
	}
	if lim := costSteps["1d"]; to.Sub(from) > lim.limit {
		writeError(w, http.StatusBadRequest, "the range may be at most %s", lim.limitText)
		return
	}
	ctx := r.Context()
	groups, err := a.History.costMachines(ctx, from, to, f)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	var cw costWhere
	cw.span(from, to)
	f.apply(&cw)
	_, _, currency, err := a.History.costTotals(ctx, cw)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"currency": a.currencyOr(ctx, currency), "from": from, "to": to, "groups": groups})
}

// runCost is a run's cost in GET .../runs/{run}.
type runCost struct {
	Amount          float64 `json:"amount"`
	MachineSeconds  float64 `json:"machineSeconds"`
	UnpricedSeconds float64 `json:"unpricedSeconds"`
	AtLeast         bool    `json:"atLeast"`
	Currency        string  `json:"currency"`
}

// runCostOf is the cost of the run of UID uid: nil when the history has
// no point of it or cannot be read.
func (a *api) runCostOf(ctx context.Context, uid string) *runCost {
	if a.History == nil || uid == "" {
		return nil
	}
	var cw costWhere
	cw.add(costCondRun, uid)
	n, s, currency, err := a.History.costTotals(ctx, cw)
	if err != nil || n == 0 {
		return nil
	}
	return &runCost{Amount: money(s.micros), MachineSeconds: s.machineSeconds, UnpricedSeconds: s.unpricedSeconds,
		AtLeast: s.unpricedSeconds > 0, Currency: a.currencyOr(ctx, currency)}
}
