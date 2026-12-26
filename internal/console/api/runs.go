package api

// Runs, read from the run history (the sidecar's runs view) with the live
// Runs of Kubernetes laid over them:
//
//	GET /api/runs?project&env&pipeline&phase&startedBy&label&q&from&to&cursor&limit
//	                                    → {runs:[runRow], next, degraded?}
//	GET /api/envs/{p}/{e}/runs/{run}    → one run's record, overlaid with its
//	                                      live Run
//	GET /api/envs/{p}/{e}/runs/{run}/logs?node&attempt&slot&after&limit&follow&tail
//
// A Run that exists in Kubernetes is fresher than its history: one that
// has not ended replaces its history row (live: true) and is listed even
// before the history has seen it; one that has ended replaces a history
// row that has not caught up with it (not ended there), and is listed when
// the history does not hold it. A run is named by its UID or its name: a
// name is the newest run of that name in the environment (names are
// reused once Runs are deleted). The environment need not exist any more:
// a run of a removed environment is found in the history by its project
// and environment.
//
// Params of a live Run are masked as its record would be
// (history.FromRun: x-sensitive params of the pipeline's schema read
// ***, every param left out when the schema cannot be read); a record's
// params were masked when it was written and are masked again by its own
// frozen spec (remask).
//
// When the sidecar is down or not synced, the runs list and the
// environment view answer from live Runs only, degraded: true; a run's
// view falls back to its live Run.

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

const (
	// The runs list: the default and largest page.
	defaultRunsPage = 50
	maxRunsPage     = 500
	// maxLogLine is the longest pod log line a follow stream sends whole.
	maxLogLine = 1 << 20
	// maxLabelFilters is the most label filters of a runs list.
	maxLabelFilters = 20
)

// runRow is a row of the runs list. Nodes counts the run's nodes,
// NodesDone those that succeeded. Bytes is the sum of the bytes written to
// every output port of every node, as the record holds them (0 when it
// holds none). Live is set on a row taken from a Run that has not ended.
type runRow struct {
	UID         string            `json:"uid"`
	Name        string            `json:"name"`
	Project     string            `json:"project"`
	Environment string            `json:"environment"`
	Pipeline    string            `json:"pipeline"`
	Phase       string            `json:"phase"`
	Message     string            `json:"message"`
	Summary     string            `json:"summary"`
	StartedBy   history.StartedBy `json:"startedBy"`
	CreatedAt   *time.Time        `json:"createdAt"`
	StartedAt   *time.Time        `json:"startedAt"`
	EndedAt     *time.Time        `json:"endedAt"`
	Nodes       int               `json:"nodes"`
	NodesDone   int               `json:"nodesDone"`
	Bytes       int64             `json:"bytes"`
	Live        bool              `json:"live"`
}

func rowOf(r history.Record, live bool) runRow {
	row := runRow{UID: r.UID, Name: r.Name, Project: r.Project, Environment: r.Environment, Pipeline: r.Pipeline,
		Phase: r.Phase, Message: r.Message, Summary: r.Summary, StartedBy: r.StartedBy, CreatedAt: r.CreatedAt,
		StartedAt: r.StartedAt, EndedAt: r.EndedAt, Nodes: len(r.Nodes), Bytes: recordBytes(r), Live: live}
	for _, n := range r.Nodes {
		if n.Phase == history.PhaseSucceeded {
			row.NodesDone++
		}
	}
	return row
}

// recordBytes is the sum of the bytes of every output port of r's nodes.
func recordBytes(r history.Record) int64 {
	var sum int64
	for _, n := range r.Nodes {
		for _, p := range n.Ports {
			sum += p.Bytes
		}
	}
	return sum
}

// ended reports whether a record's phase is terminal.
func ended(phase string) bool {
	return phase == history.PhaseSucceeded || phase == history.PhaseFailed || phase == history.PhaseCancelled
}

// --- filters, as SQL and in Go ---

// labelSel is a label filter: key=value, or key present (has false).
type labelSel struct {
	key, value string
	has        bool
}

// runFilter is what a list of runs is narrowed to.
type runFilter struct {
	project, env, namespace, pipeline, via, q string
	phases                                    []string
	labels                                    []labelSel
	from, to                                  *time.Time
}

// runCursor is the key of the last row of a page: the next page holds the
// rows after it (createdAt descending, then uid descending).
type runCursor struct {
	T time.Time `json:"t"`
	U string    `json:"u"`
}

func cursorOf(r history.Record) *runCursor {
	c := &runCursor{U: r.UID}
	if r.CreatedAt != nil {
		c.T = r.CreatedAt.UTC()
	}
	return c
}

func (c *runCursor) encode() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(s string) (*runCursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, err
	}
	var c runCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.U == "" {
		return nil, errors.New("no uid")
	}
	return &c, nil
}

// after reports whether r comes after c (nil: the first page).
func (c *runCursor) after(r history.Record) bool {
	if c == nil {
		return true
	}
	k := cursorOf(r)
	if !k.T.Equal(c.T) {
		return k.T.Before(c.T)
	}
	return k.U < c.U
}

// newerFirst orders records as the list does: createdAt descending, then
// uid descending.
func newerFirst(x, y history.Record) int {
	kx, ky := cursorOf(x), cursorOf(y)
	if c := ky.T.Compare(kx.T); c != 0 {
		return c
	}
	return strings.Compare(ky.U, kx.U)
}

// The conditions the console's SQL is made of, every value a ? parameter
// (the fake sidecar of the tests reads these same constants).
const (
	condProject   = "project = ?"
	condEnv       = "environment = ?"
	condNamespace = "namespace = ?"
	condPipeline  = "pipeline = ?"
	condVia       = "json_extract_string(startedBy, '$.via') = ?"
	condLabel     = "json_extract_string(labels, ?) = ?"
	condLabelHas  = "json_extract_string(labels, ?) IS NOT NULL"
	condQ         = `(name ILIKE ? ESCAPE '\' OR pipeline ILIKE ? ESCAPE '\' OR uid = ?)`
	condFrom      = "createdAt >= CAST(? AS TIMESTAMP_NS)"
	condTo        = "createdAt < CAST(? AS TIMESTAMP_NS)"
	condCursor    = "(createdAt < CAST(? AS TIMESTAMP_NS) OR (createdAt = CAST(? AS TIMESTAMP_NS) AND uid < ?))"
	condUID       = "uid = ?"
	condRun       = "(uid = ? OR name = ?)"
	// condEnvScope is the runs of one environment that exists: of its
	// project, environment and namespace all three (a namespace name alone
	// may be another environment's: project a-b env c and project a env
	// b-c share a-b-c, and names are reused), or of its namespace with no
	// project and environment recorded (a record written while the
	// namespace's owner labels could not be read).
	condEnvScope = "((project = ? AND environment = ? AND namespace = ?) OR " +
		"(coalesce(project, '') = '' AND coalesce(environment, '') = '' AND namespace = ?))"
	condPhaseIn = "phase IN ("

	// rowColumns are the columns a runs list reads; runsOrder its order,
	// before its limit.
	rowColumns = `uid, name, namespace, project, environment, pipeline, phase, message, summary, startedBy, ` +
		`createdAt, startedAt, endedAt, nodes, "final"`
	runsOrder = " ORDER BY createdAt DESC, uid DESC LIMIT "
	// runLookup finds a run by UID or name: the UID first, else the
	// newest of the name. Its WHERE comes before, a UID parameter after.
	runLookupOrder = " ORDER BY (uid = ?) DESC, createdAt DESC, uid DESC LIMIT 1"
)

// condPhases is the condition of n phases.
func condPhases(n int) string {
	return condPhaseIn + strings.TrimSuffix(strings.Repeat("?, ", n), ", ") + ")"
}

// labelPath is the JSON path of label key k (a qualified name: no quote).
func labelPath(k string) string { return `$."` + k + `"` }

// likeArg is %s% with LIKE's wildcards in s escaped by \.
func likeArg(s string) string {
	return "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s) + "%"
}

// where is f (and c) as a WHERE clause ("" for none) and its parameters.
func (f runFilter) where(c *runCursor) (string, []any) {
	var conds []string
	var args []any
	add := func(cond string, a ...any) {
		conds = append(conds, cond)
		args = append(args, a...)
	}
	if f.project != "" {
		add(condProject, f.project)
	}
	if f.env != "" {
		add(condEnv, f.env)
	}
	if f.namespace != "" {
		add(condNamespace, f.namespace)
	}
	if f.pipeline != "" {
		add(condPipeline, f.pipeline)
	}
	if len(f.phases) > 0 {
		a := make([]any, len(f.phases))
		for i, p := range f.phases {
			a[i] = p
		}
		add(condPhases(len(f.phases)), a...)
	}
	if f.via != "" {
		add(condVia, f.via)
	}
	for _, l := range f.labels {
		if l.has {
			add(condLabel, labelPath(l.key), l.value)
		} else {
			add(condLabelHas, labelPath(l.key))
		}
	}
	if f.q != "" {
		add(condQ, likeArg(f.q), likeArg(f.q), f.q)
	}
	if f.from != nil {
		add(condFrom, sqlTime(*f.from))
	}
	if f.to != nil {
		add(condTo, sqlTime(*f.to))
	}
	if c != nil {
		add(condCursor, sqlTime(c.T), sqlTime(c.T), c.U)
	}
	if len(conds) == 0 {
		return "", args
	}
	return " WHERE " + strings.Join(conds, " AND "), args
}

// matches is where in Go, for live Runs and the rows they replace.
func (f runFilter) matches(r history.Record) bool {
	switch {
	case f.project != "" && r.Project != f.project,
		f.env != "" && r.Environment != f.env,
		f.namespace != "" && r.Namespace != f.namespace,
		f.pipeline != "" && r.Pipeline != f.pipeline,
		len(f.phases) > 0 && !slices.Contains(f.phases, r.Phase),
		f.via != "" && r.StartedBy.Via != f.via:
		return false
	}
	for _, l := range f.labels {
		v, ok := r.Labels[l.key]
		if !ok || (l.has && v != l.value) {
			return false
		}
	}
	if f.q != "" {
		q := strings.ToLower(f.q)
		if !strings.Contains(strings.ToLower(r.Name), q) && !strings.Contains(strings.ToLower(r.Pipeline), q) && r.UID != f.q {
			return false
		}
	}
	var created time.Time
	if r.CreatedAt != nil {
		created = *r.CreatedAt
	}
	if f.from != nil && created.Before(*f.from) {
		return false
	}
	if f.to != nil && !created.Before(*f.to) {
		return false
	}
	return true
}

// parseRunFilter reads the filter, the cursor and the limit of a runs
// list. It answers 400 itself.
func parseRunFilter(w http.ResponseWriter, q url.Values) (runFilter, *runCursor, int, bool) {
	var f runFilter
	bad := func(format string, a ...any) (runFilter, *runCursor, int, bool) {
		writeError(w, http.StatusBadRequest, format, a...)
		return f, nil, 0, false
	}
	for _, p := range []struct {
		param string
		to    *string
		ok    func(string) bool
	}{
		{"project", &f.project, isLabel}, {"env", &f.env, isLabel}, {"pipeline", &f.pipeline, isSubdomain},
	} {
		if v := q.Get(p.param); v != "" {
			if !p.ok(v) {
				return bad("%s %q is not a valid name", p.param, v)
			}
			*p.to = v
		}
	}
	for _, v := range q["phase"] {
		for _, p := range strings.Split(v, ",") {
			p = strings.ToLower(strings.TrimSpace(p))
			switch p {
			case history.PhasePending, history.PhaseRunning, history.PhaseSucceeded, history.PhaseFailed, history.PhaseCancelled:
				if !slices.Contains(f.phases, p) {
					f.phases = append(f.phases, p)
				}
			default:
				return bad("phase %q is none of pending, running, succeeded, failed, cancelled", p)
			}
		}
	}
	if v := q.Get("startedBy"); v != "" {
		switch v {
		case names.StartedViaConsole, names.StartedViaMCP, names.StartedViaCLI, names.StartedViaQueue,
			names.StartedViaRun, names.StartedViaKubectl, names.StartedViaCron:
			f.via = v
		default:
			return bad("startedBy %q is none of console, mcp, cli, queue, run, kubectl, cron", v)
		}
	}
	if len(q["label"]) > maxLabelFilters {
		return bad("at most %d label filters", maxLabelFilters)
	}
	for _, v := range q["label"] {
		k, val, has := strings.Cut(v, "=")
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return bad("label key %q: %s", k, strings.Join(errs, "; "))
		}
		if has {
			if errs := validation.IsValidLabelValue(val); len(errs) > 0 {
				return bad("label value %q: %s", val, strings.Join(errs, "; "))
			}
		}
		f.labels = append(f.labels, labelSel{key: k, value: val, has: has})
	}
	if v := q.Get("q"); v != "" {
		if len(v) > 256 {
			return bad("q is at most 256 bytes")
		}
		f.q = v
	}
	var ok bool
	if f.from, ok = timeParam(w, q, "from"); !ok {
		return f, nil, 0, false
	}
	if f.to, ok = timeParam(w, q, "to"); !ok {
		return f, nil, 0, false
	}
	var c *runCursor
	if v := q.Get("cursor"); v != "" {
		var err error
		if c, err = decodeCursor(v); err != nil {
			return bad("cursor %q is not one this API gave", v)
		}
	}
	limit := defaultRunsPage
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return bad("limit %q is not a positive number", v)
		}
		limit = min(n, maxRunsPage)
	}
	return f, c, limit, true
}

// --- live Runs ---

// liveReader is where live Runs are listed: the cache when the console
// has one (as the event stream reads them), else the API reader.
func (a *api) liveReader() client.Reader {
	if a.Cache != nil {
		return a.Cache
	}
	return a.Reader
}

// envOwners maps each environment namespace to its project and
// environment, from the Projects' status (as namespace labels would).
func envOwners(ctx context.Context, rd client.Reader) (map[string]map[string]string, error) {
	var list v1alpha1.ProjectList
	if err := rd.List(ctx, &list); err != nil {
		return nil, err
	}
	out := map[string]map[string]string{}
	for _, p := range list.Items {
		for _, e := range p.Status.Environments {
			if e.Namespace != "" {
				out[e.Namespace] = map[string]string{names.LabelOwnerProject: p.Name, names.LabelOwnerEnvironment: e.Name}
			}
		}
	}
	return out, nil
}

// liveRecords are the records of the Runs in Kubernetes that match f and
// come after c, built as the operator builds them (slim, params schema
// unknown: nothing of the params is shown).
func (a *api) liveRecords(ctx context.Context, f runFilter, c *runCursor) ([]history.Record, error) {
	rd := a.liveReader()
	owners, err := envOwners(ctx, rd)
	if err != nil {
		return nil, err
	}
	var runs v1alpha1.RunList
	var opts []client.ListOption
	if f.namespace != "" {
		opts = append(opts, client.InNamespace(f.namespace))
	}
	if err := rd.List(ctx, &runs, opts...); err != nil {
		return nil, err
	}
	now := a.Now()
	var out []history.Record
	for i := range runs.Items {
		r := history.FromRun(&runs.Items[i], owners[runs.Items[i].Namespace], nil, nil, false, now)
		if f.matches(r) && c.after(r) {
			out = append(out, r)
		}
	}
	return out, nil
}

// overlay lays live (the records of Runs in Kubernetes, matching f or
// not: a Run that no longer matches still replaces its stale row) over hist (the history's rows, newest first): a Run that has not ended,
// or that has ended where its history row has not, replaces its row (and
// is dropped when it no longer matches f); a Run the rows do not hold is
// added. The result is in no order; live tells the rows from Runs that
// have not ended.
func overlay(hist, live []history.Record, f runFilter) (recs []history.Record, isLive map[string]bool) {
	byUID := make(map[string]int, len(live))
	for i, l := range live {
		byUID[l.UID] = i
	}
	isLive = map[string]bool{}
	used := map[string]bool{}
	for _, h := range hist {
		if i, ok := byUID[h.UID]; ok {
			used[h.UID] = true
			l := live[i]
			if !l.Final || !ended(h.Phase) {
				if f.matches(l) {
					recs = append(recs, l)
					isLive[l.UID] = !l.Final
				}
				continue
			}
		}
		recs = append(recs, h)
	}
	for _, l := range live {
		if !used[l.UID] && f.matches(l) {
			recs = append(recs, l)
			isLive[l.UID] = !l.Final
		}
	}
	return recs, isLive
}

// listRuns is a page of runs: at most limit rows after c that match f,
// newest first, and the cursor of the next page (nil at the end).
// degraded tells that the history could not be read: the rows are the
// live Runs only.
func (a *api) listRuns(ctx context.Context, f runFilter, c *runCursor, limit int) ([]runRow, *runCursor, bool, error) {
	// Every live Run after c (its namespace's when f names one): one that
	// no longer matches f must still replace its history row.
	live, err := a.liveRecords(ctx, runFilter{namespace: f.namespace}, c)
	if err != nil {
		return nil, nil, false, err
	}
	var hist []history.Record
	degraded, more := a.History == nil, false
	if !degraded {
		where, args := f.where(c)
		res, err := a.History.query(ctx, "SELECT "+rowColumns+" FROM runs"+where+runsOrder+strconv.Itoa(limit+1), args)
		switch {
		case errors.Is(err, errHistoryDown):
			degraded = true
		case err != nil:
			return nil, nil, false, err
		default:
			if hist, err = records(res); err != nil {
				return nil, nil, false, err
			}
			more = len(hist) > limit
		}
	}
	recs, isLive := overlay(hist, live, f)
	slices.SortFunc(recs, newerFirst)
	if more {
		// The history holds rows past the last one read: a row that sorts
		// after it (a live Run added) may sort after those too, so it waits
		// for a later page, where it comes in order.
		last := hist[len(hist)-1]
		recs = slices.DeleteFunc(recs, func(r history.Record) bool { return newerFirst(r, last) > 0 })
	}
	var next *runCursor
	switch {
	case len(recs) > limit:
		recs = recs[:limit]
		next = cursorOf(recs[limit-1])
	case more && len(recs) > 0:
		next = cursorOf(recs[len(recs)-1])
	case more:
		next = cursorOf(hist[len(hist)-1])
	}
	rows := make([]runRow, len(recs))
	for i, r := range recs {
		rows[i] = rowOf(r, isLive[r.UID])
	}
	return rows, next, degraded, nil
}

type runsBody struct {
	Runs     []runRow `json:"runs"`
	Next     string   `json:"next"`
	Degraded bool     `json:"degraded,omitempty"`
}

// runsList answers GET /api/runs.
func (a *api) runsList(w http.ResponseWriter, r *http.Request) {
	f, c, limit, ok := parseRunFilter(w, r.URL.Query())
	if !ok {
		return
	}
	rows, next, degraded, err := a.listRuns(r.Context(), f, c, limit)
	if err != nil {
		var st apierrors.APIStatus
		if errors.As(err, &st) {
			writeAPIError(w, err)
			return
		}
		writeHistoryError(w, err)
		return
	}
	body := runsBody{Runs: rows, Degraded: degraded}
	if next != nil {
		body.Next = next.encode()
	}
	writeJSON(w, http.StatusOK, body)
}

// envRuns are the newest maxRuns runs of environment env of project
// (namespace ns) for the environment view: the history's (condEnvScope),
// with the Runs in Kubernetes (live, of ns) laid
// over them, each Run as it is in Kubernetes. Without a history, or with
// one that cannot be read (degraded), the Runs in Kubernetes only.
func envRuns(ctx context.Context, hist *History, project, env, ns string, live []v1alpha1.Run) ([]runView, bool) {
	k8s := make([]runView, 0, len(live))
	byUID := map[string]bool{}
	for _, run := range live {
		k8s = append(k8s, runViewOfRun(&run))
		byUID[string(run.UID)] = true
	}
	var degraded bool
	var recs []history.Record
	if hist != nil {
		res, err := hist.query(ctx, "SELECT "+rowColumns+" FROM runs WHERE "+condEnvScope+runsOrder+strconv.Itoa(maxRuns),
			[]any{project, env, ns, ns})
		if err == nil {
			recs, err = records(res)
		}
		degraded = err != nil
	}
	out := k8s
	for _, r := range recs {
		if !byUID[r.UID] {
			out = append(out, runViewOfRecord(r))
		}
	}
	slices.SortFunc(out, func(x, y runView) int {
		if c := y.created.Compare(x.created); c != 0 {
			return c
		}
		return strings.Compare(y.Name, x.Name)
	})
	return out[:min(len(out), maxRuns)], degraded
}

// runViewOfRun is run as the environment view shows it, its message and
// failures masked as its record's would be with its params schema
// unknown: every param value it holds (a Run read from the cache holds
// none) is taken for a secret.
func runViewOfRun(run *v1alpha1.Run) runView {
	rec := history.FromRun(run, nil, nil, nil, false, time.Time{})
	rv := runView{UID: string(run.UID), Name: run.Name, Pipeline: run.Spec.PipelineRef.Name, Phase: string(run.Status.Phase),
		Start: timestamp(run.Status.StartTime), Completion: timestamp(run.Status.CompletionTime),
		Message: rec.Message, Nodes: []runNode{}, Live: !run.Status.Phase.Terminal(), created: run.CreationTimestamp.Time}
	for i, n := range run.Status.Nodes {
		rn := runNode{ID: n.ID, Phase: string(n.Phase), Message: rec.Nodes[i].Message, Attempt: n.Attempt}
		if f := rec.Nodes[i].LastFailure; f != nil {
			rn.LastFailure = &nodeFailure{Attempt: f.Attempt, ExitCode: f.ExitCode, Reason: f.Reason, Message: f.Message, Time: timestamp(&f.Time)}
		}
		rv.Nodes = append(rv.Nodes, rn)
	}
	return rv
}

// runViewOfRecord is a run of the history as the environment view shows
// a Run: phases written as Kubernetes writes them (Succeeded).
func runViewOfRecord(r history.Record) runView {
	rv := runView{UID: r.UID, Name: r.Name, Pipeline: r.Pipeline, Phase: kubePhase(r.Phase), Start: timeText(r.StartedAt),
		Completion: timeText(r.EndedAt), Message: r.Message, Nodes: []runNode{}}
	if r.CreatedAt != nil {
		rv.created = *r.CreatedAt
	}
	for _, n := range r.Nodes {
		rn := runNode{ID: n.ID, Phase: kubePhase(n.Phase), Attempt: n.Attempt}
		if f := n.LastFailure; f != nil {
			rn.LastFailure = &nodeFailure{Attempt: f.Attempt, ExitCode: f.ExitCode, Reason: f.Reason, Message: f.Message, Time: timestamp(&f.Time)}
		}
		rv.Nodes = append(rv.Nodes, rn)
	}
	return rv
}

// kubePhase is a record's phase as Kubernetes writes it: succeeded is
// Succeeded.
func kubePhase(p string) string {
	if p == "" {
		return ""
	}
	return strings.ToUpper(p[:1]) + p[1:]
}

func timeText(t *time.Time) string {
	if t == nil || t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// --- one run ---

// runRef is the run a request names: its Run in Kubernetes (live), its
// newest history record (rec), or both.
type runRef struct {
	project, env string
	ns           string // the environment's namespace ("" when it is gone)
	live         *v1alpha1.Run
	rec          *history.Record
	histDown     bool // the history could not be read
}

func (r *runRef) namespace() string {
	switch {
	case r.live != nil:
		return r.live.Namespace
	case r.rec != nil:
		return r.rec.Namespace
	}
	return r.ns
}

func (r *runRef) uid() string {
	if r.live != nil {
		return string(r.live.UID)
	}
	return r.rec.UID
}

func (r *runRef) name() string {
	if r.live != nil {
		return r.live.Name
	}
	return r.rec.Name
}

// attempt is node's latest attempt, from the Run, else the record; 0 when
// neither knows it.
func (r *runRef) attempt(node string) int32 {
	if r.live != nil {
		for _, n := range r.live.Status.Nodes {
			if n.ID == node {
				return n.Attempt
			}
		}
	}
	if r.rec != nil {
		for _, n := range r.rec.Nodes {
			if n.ID == node {
				return n.Attempt
			}
		}
	}
	return 0
}

// defaultAttempt is the attempt of node a read of its logs or samples
// (kind) takes when the request names none: for a parallel node (or any
// read naming a slot) the attempt of that slot, which NodeStatus.Attempt
// (0 for a parallel node) does not tell. From the live Run's slot status
// when it has one; else node's attempt from the Run or record when it is
// known and no slot is named; else the highest attempt folder in the
// history that holds the slot's folder (slot "" is history.PlainSlot),
// listed through the read API; else node's attempt as the Run or record
// says (0: none, and the read finds nothing).
func (a *api) defaultAttempt(ctx context.Context, ref *runRef, kind, node, slot string) (int32, error) {
	if ref.live != nil && slot != "" {
		for _, n := range ref.live.Status.Nodes {
			if n.ID != node {
				continue
			}
			if i, err := strconv.Atoi(slot); err == nil && i >= 0 && i < len(n.Slots) && n.Slots[i].Attempt > 0 {
				return n.Slots[i].Attempt, nil
			}
		}
	}
	known := ref.attempt(node)
	if known > 0 && slot == "" {
		return known, nil
	}
	want := slot
	if want == "" {
		want = history.PlainSlot
	}
	dir := strings.TrimPrefix(history.NodeDir("", kind, ref.namespace(), ref.uid(), node), "/")
	// Every key is dir<attempt>/<slot>/<object>: past a page, the rest of
	// the folder of its last key is skipped ("~" sorts after every name).
	skip := func(last string) string {
		parts := strings.SplitN(strings.TrimPrefix(last, dir), "/", 3)
		if len(parts) < 3 {
			return last
		}
		return dir + parts[0] + "/" + parts[1] + "/~"
	}
	keys, _, err := a.Coordinator.historyList(ctx, dir, maxListPages, skip)
	if err != nil {
		return 0, err
	}
	best := int32(-1)
	for _, k := range keys {
		parts := strings.SplitN(strings.TrimPrefix(k, dir), "/", 3)
		if len(parts) < 3 || parts[1] != want {
			continue
		}
		if at, ok := history.ParseAttemptFolder(parts[0]); ok && at > best {
			best = at
		}
	}
	if best >= 0 {
		return best, nil
	}
	return known, nil
}

// findRun finds the run of the request: by name or UID among the Runs of
// its environment's namespace, and in the history (the UID first, else
// the newest of the name; within the environment's namespace, or its
// project and environment once it is gone). It answers itself when it
// returns false: 404 for no such run, 503 when only the history could
// tell and it cannot be read.
func (a *api) findRun(w http.ResponseWriter, r *http.Request) (*runRef, bool) {
	ref := &runRef{project: r.PathValue("project"), env: r.PathValue("env")}
	runName := r.PathValue("run")
	switch {
	case !isLabel(ref.project):
		writeError(w, http.StatusNotFound, "no project %q", ref.project)
		return nil, false
	case !isLabel(ref.env):
		writeError(w, http.StatusNotFound, "project %s has no environment %q", ref.project, ref.env)
		return nil, false
	case !isSubdomain(runName):
		writeError(w, http.StatusNotFound, "no run %q", runName)
		return nil, false
	}
	ctx := r.Context()
	var p v1alpha1.Project
	switch err := a.Reader.Get(ctx, client.ObjectKey{Name: ref.project}, &p); {
	case err == nil:
		for _, s := range p.Status.Environments {
			if s.Name == ref.env {
				ref.ns = s.Namespace
			}
		}
	case !apierrors.IsNotFound(err):
		writeAPIError(w, err)
		return nil, false
	}
	if ref.ns != "" {
		var run v1alpha1.Run
		switch err := a.Reader.Get(ctx, client.ObjectKey{Namespace: ref.ns, Name: runName}, &run); {
		case err == nil:
			ref.live = &run
		case apierrors.IsNotFound(err):
			// A UID: found among the Runs listed where live Runs are (the
			// cache), then read whole by its name.
			var list v1alpha1.RunList
			if err := a.liveReader().List(ctx, &list, client.InNamespace(ref.ns)); err != nil {
				writeAPIError(w, err)
				return nil, false
			}
			for i := range list.Items {
				if string(list.Items[i].UID) != runName {
					continue
				}
				switch err := a.Reader.Get(ctx, client.ObjectKeyFromObject(&list.Items[i]), &run); {
				case err == nil && string(run.UID) == runName:
					ref.live = &run
				case err != nil && !apierrors.IsNotFound(err):
					writeAPIError(w, err)
					return nil, false
				}
			}
		default:
			writeAPIError(w, err)
			return nil, false
		}
	}
	if a.History != nil {
		var sql string
		var args []any
		switch {
		case ref.live != nil:
			sql, args = "SELECT * FROM runs WHERE "+condUID+runsOrder+"1", []any{string(ref.live.UID)}
		case ref.ns != "":
			sql = "SELECT * FROM runs WHERE " + condEnvScope + " AND " + condRun + runLookupOrder
			args = []any{ref.project, ref.env, ref.ns, ref.ns, runName, runName, runName}
		default:
			sql = "SELECT * FROM runs WHERE " + condProject + " AND " + condEnv + " AND " + condRun + runLookupOrder
			args = []any{ref.project, ref.env, runName, runName, runName}
		}
		res, err := a.History.query(ctx, sql, args)
		var recs []history.Record
		if err == nil {
			recs, err = records(res)
		}
		switch {
		case errors.Is(err, errHistoryDown):
			ref.histDown = true
		case err != nil && ref.live == nil:
			writeHistoryError(w, err)
			return nil, false
		case err != nil:
			ref.histDown = true
		case len(recs) > 0:
			ref.rec = &recs[0]
		}
	}
	if ref.live == nil && ref.rec == nil {
		if ref.histDown {
			w.Header().Set("Retry-After", "5")
			writeError(w, http.StatusServiceUnavailable, "no run %s in environment %s now, and the run history cannot be read to look for it", runName, ref.env)
			return nil, false
		}
		writeError(w, http.StatusNotFound, "no run %s in environment %s", runName, ref.env)
		return nil, false
	}
	return ref, true
}

// paramsSchema is the params schema live's record is masked with (as the
// operator's): its frozen spec's, else its Pipeline's; {} for a pipeline
// without one; nil when the Pipeline cannot be read, and the record then
// leaves the params out.
func (a *api) paramsSchema(ctx context.Context, live *v1alpha1.Run) json.RawMessage {
	of := func(ps *v1alpha1.PipelineSpec) json.RawMessage {
		if ps.Params != nil && len(ps.Params.Raw) > 0 {
			return ps.Params.Raw
		}
		return json.RawMessage(`{}`)
	}
	if ps := live.Status.PipelineSpec; ps != nil {
		return of(ps)
	}
	var p v1alpha1.Pipeline
	if err := a.Reader.Get(ctx, client.ObjectKey{Namespace: live.Namespace, Name: live.Spec.PipelineRef.Name}, &p); err != nil {
		return nil
	}
	return of(&p.Spec)
}

// runDetail is the body of GET .../runs/{run}: the run's record, Bytes
// as in runRow, Live when it is its Run that has not ended, Degraded when
// the history could not be read, and Cost what its points in the history
// add up to (left out without any, or when the history cannot be read).
// Nodes are the record's (whose own nodes it hides in the JSON) with the
// message of each.
type runDetail struct {
	history.Record
	Nodes    []runDetailNode `json:"nodes,omitempty"`
	Bytes    int64           `json:"bytes"`
	Live     bool            `json:"live"`
	Degraded bool            `json:"degraded,omitempty"`
	Cost     *runCost        `json:"cost,omitempty"`
}

// runDetailNode is a node of the record; Message is as in runNode.
type runDetailNode struct {
	history.NodeRecord
	Message string `json:"message,omitempty"`
}

// runGet answers GET /api/envs/{p}/{e}/runs/{run}: the run's newest
// record, or, while its Run exists, the record of that Run (full, params
// masked) with the program metrics of the history's record.
func (a *api) runGet(w http.ResponseWriter, r *http.Request) {
	ref, ok := a.findRun(w, r)
	if !ok {
		return
	}
	d := runDetail{Degraded: ref.histDown}
	if ref.live != nil {
		owners := map[string]string{names.LabelOwnerProject: ref.project, names.LabelOwnerEnvironment: ref.env}
		d.Record = history.FromRun(ref.live, owners, a.paramsSchema(r.Context(), ref.live), nil, true, a.Now())
		d.Live = !d.Record.Final
		if ref.rec != nil {
			for i := range d.Record.Nodes {
				n := &d.Record.Nodes[i]
				for _, h := range ref.rec.Nodes {
					if h.ID == n.ID && len(n.Metrics) == 0 {
						n.Metrics = h.Metrics
					}
				}
			}
		}
	} else {
		d.Record = *ref.rec
		remask(&d.Record)
	}
	d.Bytes = recordBytes(d.Record)
	for _, n := range d.Record.Nodes {
		d.Nodes = append(d.Nodes, runDetailNode{NodeRecord: n, Message: n.Message})
	}
	if !ref.histDown {
		d.Cost = a.runCostOf(r.Context(), ref.uid())
	}
	writeJSON(w, http.StatusOK, d)
}

// --- logs ---

// nodeParam reads the required node of q. It answers 400 itself.
func nodeParam(w http.ResponseWriter, q url.Values) (string, bool) {
	node := q.Get("node")
	if node == "" {
		writeError(w, http.StatusBadRequest, "node is required")
		return "", false
	}
	if errs := validation.IsValidLabelValue(node); len(errs) > 0 {
		writeError(w, http.StatusBadRequest, "node %q: %s", node, strings.Join(errs, "; "))
		return "", false
	}
	return node, true
}

// livePod is the pod of node of run, of attempt (the latest when -1);
// nil for none.
func (a *api) livePod(ctx context.Context, run *v1alpha1.Run, node string, attempt int32) (*corev1.Pod, error) {
	labels := client.MatchingLabels{names.LabelRunUID: string(run.UID), names.LabelNode: node}
	if attempt >= 0 {
		labels[names.LabelAttempt] = strconv.Itoa(int(attempt))
	}
	var pods corev1.PodList
	if err := a.Reader.List(ctx, &pods, client.InNamespace(run.Namespace), labels); err != nil {
		return nil, err
	}
	return newestPod(pods.Items), nil
}

// wantsText reports whether the client asks for text/plain rather than
// JSON (the UI's log pane).
func wantsText(r *http.Request) bool {
	acc := r.Header.Get("Accept")
	return strings.Contains(acc, "text/plain") && !strings.Contains(acc, "application/json")
}

// logs answers GET .../runs/{run}/logs?node&attempt&slot&after&limit&follow&tail.
// A run whose Run exists and whose node's attempt (the latest when none is
// given) has a pod is read from the pod: its last tail lines as text, or
// with follow=1 its lines as they come, over server-sent events (event
// line, then event end). Otherwise, and whenever after or limit is given,
// the log is read from the history, a page at a time:
// {source:"history", node, attempt, slot, lines, next}; next is the after
// of the next page. A client that asks for text/plain and gives neither
// gets the last tail lines of the first pages as text.
func (a *api) logs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	node, ok := nodeParam(w, q)
	if !ok {
		return
	}
	tail := int64(defaultTail)
	if t := q.Get("tail"); t != "" {
		n, err := strconv.ParseInt(t, 10, 64)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "tail must be a positive number")
			return
		}
		tail = min(n, maxTail)
	}
	attempt, slot, after, limit, ok := pageParams(w, q)
	if !ok {
		return
	}
	follow := q.Get("follow") == "1" || q.Get("follow") == "true"
	paging := q.Has("after") || q.Has("limit")
	ref, ok := a.findRun(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	if ref.live != nil && !paging {
		pod, err := a.livePod(ctx, ref.live, node, attempt)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		if pod != nil {
			if follow {
				a.followPod(w, r, pod, tail)
			} else {
				a.podTail(w, r, pod, tail)
			}
			return
		}
		if a.Coordinator == nil {
			writeError(w, http.StatusNotFound, "no pod of node %s of run %s", node, ref.live.Name)
			return
		}
	}
	if a.noCoordinator(w) {
		return
	}
	if attempt < 0 {
		at, err := a.defaultAttempt(ctx, ref, "logs", node, slot)
		if err != nil {
			writeCoordError(w, err)
			return
		}
		attempt = at
	}
	if wantsText(r) && !paging {
		a.historyText(w, r, ref, node, attempt, slot, int(tail))
		return
	}
	p, err := a.Coordinator.historyRead(ctx, "logs", ref.namespace(), ref.uid(), node, attempt, slot, after, limit)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	if p.Lines == nil {
		p.Lines = []history.LogLine{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"source": "history", "node": node, "attempt": attempt, "slot": slot,
		"lines": p.Lines, "next": p.Next})
}

// podTail answers the last tail lines of pod's node container, as text.
func (a *api) podTail(w http.ResponseWriter, r *http.Request, pod *corev1.Pod, tail int64) {
	limit := int64(maxLogBytes)
	stream, err := a.Pods.Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
		Container: names.NodeContainer, TailLines: &tail, LimitBytes: &limit}).Stream(r.Context())
	if err != nil {
		if apierrors.IsBadRequest(err) { // e.g. the container has not started
			writeError(w, http.StatusConflict, "%s", err.Error())
			return
		}
		writeAPIError(w, err)
		return
	}
	defer stream.Close()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.Copy(w, io.LimitReader(stream, limit))
}

// followPod streams pod's node container log, from its last tail lines
// on, as server-sent events: each line an event line (its data the line),
// and event end when the log ends. The stream ends at the stream lifetime
// (the client reconnects) or when the client goes.
func (a *api) followPod(w http.ResponseWriter, r *http.Request, pod *corev1.Pod, tail int64) {
	lifetime := a.StreamLifetime
	if lifetime <= 0 {
		lifetime = defaultLifetime
	}
	ctx, cancel := context.WithTimeout(r.Context(), lifetime)
	defer cancel()
	stream, err := a.Pods.Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
		Container: names.NodeContainer, TailLines: &tail, Follow: true}).Stream(ctx)
	if err != nil {
		if apierrors.IsBadRequest(err) {
			writeError(w, http.StatusConflict, "%s", err.Error())
			return
		}
		writeAPIError(w, err)
		return
	}
	defer stream.Close()
	rc := http.NewResponseController(w)
	hd := w.Header()
	hd.Set("Content-Type", "text/event-stream")
	hd.Set("Cache-Control", "no-cache")
	hd.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	write := func(b []byte) error {
		if err := rc.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
		return rc.Flush()
	}
	sc := bufio.NewScanner(stream)
	sc.Buffer(make([]byte, 64<<10), maxLogLine)
	for sc.Scan() {
		line := strings.ReplaceAll(sc.Text(), "\r", "")
		if write(fmt.Appendf(nil, "event: line\ndata: %s\n\n", line)) != nil {
			return
		}
	}
	switch {
	case errors.Is(sc.Err(), bufio.ErrTooLong):
		_ = write(fmt.Appendf(nil, "event: error\ndata: a log line is longer than %d bytes; the stream stops (read the log without follow)\n\n", maxLogLine))
	case sc.Err() == nil && ctx.Err() == nil:
		_ = write([]byte("event: end\ndata: {}\n\n"))
	}
}

// historyText answers, as text, the last tail lines of node's attempt's
// log in the history. The attempt's folder is listed first (the read
// API's list route): the names of its chunks and merged objects tell
// their first line, and a merged one its last, so top, the highest line
// a name tells, is known, and every line after it is in the newest chunk.
// The read starts tail lines before top and goes to the end; should it
// hold fewer than tail lines (the numbers have gaps), the read steps back
// before what it read. At most maxTextPages pages are read: a log cut
// short shows what was read under a first line saying so.
func (a *api) historyText(w http.ResponseWriter, r *http.Request, ref *runRef, node string, attempt int32, slot string, tail int) {
	ctx := r.Context()
	want := slot
	if want == "" {
		want = history.PlainSlot
	}
	dir := strings.TrimPrefix(history.LogAttemptDir("", ref.namespace(), ref.uid(), node, attempt, want), "/")
	keys, _, err := a.Coordinator.historyList(ctx, dir, maxListPages, nil)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	var top int64
	for _, k := range keys {
		first, last, merged, ok := history.ParseLogObject(strings.TrimPrefix(k, dir))
		switch {
		case !ok:
		case merged:
			top = max(top, last)
		default:
			top = max(top, first)
		}
	}
	var kept []string
	pages, cut := 0, int64(-1)  // cut: the after a read stopped at, at the page bound
	end := int64(math.MaxInt64) // lines at or past end were read already
	from := max(0, top-int64(tail))
	for {
		var win []string
		after := from
	window:
		for {
			if pages == maxTextPages {
				cut = after
				break
			}
			p, err := a.Coordinator.historyRead(ctx, "logs", ref.namespace(), ref.uid(), node, attempt, slot, after, maxHistoryPage)
			pages++
			if err != nil {
				writeCoordError(w, err)
				return
			}
			for _, l := range p.Lines {
				if l.Seq >= end {
					break window
				}
				win = append(win, l.Msg)
			}
			if len(p.Lines) < maxHistoryPage || p.Next <= after {
				break
			}
			after = p.Next
		}
		kept = append(win, kept...)
		if len(kept) > tail {
			kept = kept[len(kept)-tail:]
		}
		if len(kept) >= tail || from == 0 || cut >= 0 {
			break
		}
		end = from + 1
		from = max(0, from-int64(tail-len(kept)))
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if cut >= 0 {
		fmt.Fprintf(w, "[history: only %d pages of the log of attempt %d were read; it goes on past line %d: read it with after=%d]\n",
			maxTextPages, attempt, cut, cut)
	}
	for _, l := range kept {
		_, _ = io.WriteString(w, l+"\n")
	}
}
