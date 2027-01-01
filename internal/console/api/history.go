package api

// The console's reads of the run history: SQL over its sidecar
// runnel-query (History, on the pod's loopback), and a run's log lines and
// resource samples through the coordinator's history routes (package
// readapi, history.go), which let the console's service account read
// every run's, its environment removed or not. Routes (runs.go has the
// runs list, a run and its logs):
//
//	POST /api/history/query                     SQL over the views, as given
//	GET  /api/envs/{p}/{e}/runs/{run}/samples   a node attempt's samples
//	GET  /api/envs/{p}/{e}/runs/{run}/spans     the run's spans
//	GET  /api/run-stats?from&to&project         counts by phase
//
// Request input never enters SQL text: the console's own queries bind
// every value to a positional parameter (the sidecar's args); what cannot
// be one (a limit) comes from a validated integer, and every other piece
// of SQL is a constant of this file or runs.go. POST /api/history/query is
// the exception by design: it passes a console user's SQL to the sidecar
// as it is, without args (everyone with console access may read all
// history; the sidecar runs single SELECTs only, with external access off
// and its configuration locked).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

const (
	// DefaultQueryURL is the sidecar runnel-query's address.
	DefaultQueryURL = "http://127.0.0.1:8091"
	// historyTimeout bounds one call of the sidecar: a query waits at most
	// 5 s for its turn there and then runs at most 10 s (DefaultSlotWait
	// and DefaultTimeout in query/server.go), and its answer is read.
	historyTimeout = 20 * time.Second
	// maxHistoryAnswer bounds the sidecar's answer read: its rows are at
	// most 32 MiB encoded, with their columns and envelope.
	maxHistoryAnswer = 33 << 20
	// A page of log lines or samples: the default and largest count, and
	// the most bytes read (a line is at most 64 KiB and its envelope).
	defaultHistoryPage = 500
	maxHistoryPage     = 1000
	maxHistoryPageSize = maxHistoryPage*(66<<10) + 1<<20
	// Log lines from history answered as text (a client that asks for
	// text/plain, as the UI's log pane): the pages read at most, of
	// maxHistoryPage lines each. The read starts just before the tail,
	// found by listing the attempt's folder, so a few pages are enough.
	maxTextPages = 20
	// maxListPages bounds the pages of the read API's list route one
	// request reads (1000 keys each).
	maxListPages = 20
)

// errHistoryDown is the sidecar unreachable (connection refused, a
// timeout) or not answering yet (503: its first sync is not done, or it
// is busy). Lists then answer from live Runs only, marked degraded.
var errHistoryDown = errors.New("the run history is not available")

// History reaches the console's sidecar runnel-query.
type History struct {
	base string
	hc   *http.Client
}

// NewHistory returns a History at baseURL (http://host:port, the pod's
// loopback).
func NewHistory(baseURL string) (*History, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("query URL %q: %w", baseURL, err)
	}
	if u.Scheme != "http" || u.Host == "" || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" ||
		u.Fragment != "" || u.User != nil {
		return nil, fmt.Errorf("query URL %q is not http://host:port", baseURL)
	}
	return &History{base: "http://" + u.Host, hc: &http.Client{Timeout: historyTimeout}}, nil
}

// histResult is the sidecar's answer, its values left as JSON.
type histResult struct {
	Columns []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"columns"`
	Rows      [][]json.RawMessage `json:"rows"`
	Truncated bool                `json:"truncated"`
}

// post sends body to the sidecar's /query: its status and answer.
func (h *History) post(ctx context.Context, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, historyTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+"/query", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.hc.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %v", errHistoryDown, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxHistoryAnswer+1))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: reading its answer: %v", errHistoryDown, err)
	}
	if len(b) > maxHistoryAnswer {
		return 0, nil, fmt.Errorf("the run history answered more than %d bytes", maxHistoryAnswer)
	}
	return resp.StatusCode, b, nil
}

// query runs sql with args bound to its ? parameters.
func (h *History) query(ctx context.Context, sql string, args []any) (*histResult, error) {
	if args == nil {
		args = []any{}
	}
	body, err := json.Marshal(map[string]any{"sql": sql, "args": args})
	if err != nil {
		return nil, err
	}
	code, b, err := h.post(ctx, body)
	if err != nil {
		return nil, err
	}
	switch code {
	case http.StatusOK:
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		// Not synced, busy, or a query past its timeout: degraded.
		return nil, fmt.Errorf("%w (HTTP %d): %s", errHistoryDown, code, sidecarError(b))
	default:
		return nil, fmt.Errorf("the run history refused the console's query (HTTP %d): %s", code, sidecarError(b))
	}
	var res histResult
	if err := json.Unmarshal(b, &res); err != nil {
		return nil, fmt.Errorf("the run history's answer: %v", err)
	}
	return &res, nil
}

func sidecarError(b []byte) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(b, &e) == nil && e.Error != "" {
		return e.Error
	}
	return strings.TrimSpace(string(b[:min(len(b), maxErrorBytes)]))
}

// jsonColumns are the columns of the views that hold JSON as text.
var jsonColumns = map[string]bool{"params": true, "labels": true, "pipelineSpec": true, "resolved": true,
	"nodes": true, "startedBy": true}

// records are the rows of res as run records: each column by its name, a
// record's JSON name; a JSON column's text taken as the JSON it holds.
func records(res *histResult) ([]history.Record, error) {
	out := make([]history.Record, 0, len(res.Rows))
	for _, row := range res.Rows {
		m := make(map[string]json.RawMessage, len(row))
		for i, v := range row {
			if i >= len(res.Columns) {
				break
			}
			name := res.Columns[i].Name
			if jsonColumns[name] {
				var s *string
				if err := json.Unmarshal(v, &s); err != nil {
					return nil, fmt.Errorf("column %s: %v", name, err)
				}
				if s == nil || *s == "" {
					continue
				}
				v = json.RawMessage(*s)
			}
			m[name] = v
		}
		b, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		var r history.Record
		if err := json.Unmarshal(b, &r); err != nil {
			return nil, fmt.Errorf("a run record of the history: %v", err)
		}
		out = append(out, r)
	}
	return out, nil
}

// remask masks again, by the record's own frozen spec and resolved nodes,
// a record from history (it was masked when it was written: this guards a
// record written by a builder that missed something): each node's config
// at its sensitive locations (resolved[].sensitiveConfig; a value that is
// exactly one placeholder kept, a config that cannot be masked written as
// "***"), and the params at the schema's sensitive locations and the
// params those config values name. Params it cannot mask are left out.
// The record's spec is copied before it is masked.
func remask(r *history.Record) {
	if r.PipelineSpec == nil {
		return
	}
	r.PipelineSpec = r.PipelineSpec.DeepCopy()
	named, ok := history.MaskConfig(r.PipelineSpec, r.Resolved)
	if len(r.Params) == 0 {
		return
	}
	if !ok {
		r.Params = nil
		return
	}
	var schema json.RawMessage
	if ps := r.PipelineSpec.Params; ps != nil {
		schema = ps.Raw
	}
	r.Params = history.MaskParams(r.Params, history.ParamPaths(schema, named))
}

// sqlTime is t as a text DuckDB casts to TIMESTAMP_NS (UTC, every
// nanosecond).
func sqlTime(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05.000000000") }

// --- routes ---

// noHistory answers a history route of a console run without a sidecar.
func (a *api) noHistory(w http.ResponseWriter) bool {
	if a.History == nil {
		writeError(w, http.StatusServiceUnavailable, "this console has no run history configured")
		return true
	}
	return false
}

// writeHistoryError answers a failed query of the console's own.
func writeHistoryError(w http.ResponseWriter, err error) {
	if errors.Is(err, errHistoryDown) {
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "%v", err)
		return
	}
	writeError(w, http.StatusBadGateway, "%v", err)
}

// historyQuery answers POST /api/history/query: {"sql": "..."} passed to
// the sidecar as it is, without args, and its answer (the rows, or its
// 400, 503 or 504) returned as it is.
func (a *api) historyQuery(w http.ResponseWriter, r *http.Request) {
	if a.noHistory(w) {
		return
	}
	var body struct {
		SQL string `json:"sql"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	if strings.TrimSpace(body.SQL) == "" {
		writeError(w, http.StatusBadRequest, "sql is required")
		return
	}
	req, err := json.Marshal(map[string]string{"sql": body.SQL})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode query")
		return
	}
	code, b, err := a.History.post(r.Context(), req)
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(b)
}

// historyPage is the read API's answer to a logs or samples read.
type historyPage struct {
	Lines   []history.LogLine `json:"lines,omitempty"`
	Samples []history.Sample  `json:"samples,omitempty"`
	Next    int64             `json:"next"`
}

// historyRead reads a page of kind (logs or samples) of node's attempt and
// slot of run uid in namespace ns, after sequence after, at most limit.
func (c *Coordinator) historyRead(ctx context.Context, kind, ns, uid, node string, attempt int32, slot string, after int64, limit int) (*historyPage, error) {
	q := url.Values{"attempt": {strconv.Itoa(int(attempt))}, "after": {strconv.FormatInt(after, 10)},
		"limit": {strconv.Itoa(limit)}}
	if slot != "" {
		q.Set("slot", slot)
	}
	path := names.ReadAPIPrefix + "/history/" + kind + "/" + url.PathEscape(ns) + "/" + url.PathEscape(uid) + "/" +
		url.PathEscape(node) + "?" + q.Encode()
	body, _, err := c.get(ctx, path, maxHistoryPageSize)
	if err != nil {
		return nil, historyForbidden(err)
	}
	var p historyPage
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, gateway("the coordinator's history answer: %v", err)
	}
	return &p, nil
}

// maxSpansAnswer bounds the read API's answer to a spans read: it
// follows the read API's own bound of 8 MiB of spans (readapi's
// maxSpansAnswer), with room for the envelope.
const maxSpansAnswer = 9 << 20

// maxSpanReads is how many spans reads run at once (each holds up to
// maxSpansAnswer); more are 429.
const maxSpanReads = 2

// historyForbidden is err with a 403 of the coordinator told as a refusal
// of the run history (not of a run's streams, as readError tells it).
func historyForbidden(err error) error {
	var ce *coordError
	if errors.As(err, &ce) && ce.code == http.StatusForbidden {
		ce.msg = "the coordinator does not let the console read the run history: " + ce.detail
	}
	return err
}

// spansRead reads the spans of run uid in namespace ns, the read API's
// answer as it is: {"spans":[…],"truncated":T}.
func (c *Coordinator) spansRead(ctx context.Context, ns, uid string) ([]byte, error) {
	path := names.ReadAPIPrefix + "/history/spans/" + url.PathEscape(ns) + "/" + url.PathEscape(uid)
	body, _, err := c.get(ctx, path, maxSpansAnswer)
	if err != nil {
		return nil, historyForbidden(err)
	}
	if !json.Valid(body) {
		return nil, gateway("the coordinator's spans answer is not JSON")
	}
	return body, nil
}

// maxListAnswer bounds an answer of the read API's list route: 1000 keys
// of at most a few hundred bytes each.
const maxListAnswer = 1 << 20

// historyList lists, through the read API's list route, the keys under
// prefix p (relative to the store prefix: history/…), in key order, page
// after page while each page is cut. skip, when not nil, gives for the
// last key of a page the after of the next one (to skip the rest of a
// folder); nil goes on from that key. At most pages pages are read: more
// reports that the list goes on.
func (c *Coordinator) historyList(ctx context.Context, p string, pages int, skip func(last string) string) (keys []string, more bool, err error) {
	after := ""
	for range pages {
		q := url.Values{"prefix": {p}}
		if after != "" {
			q.Set("after", after)
		}
		body, _, err := c.get(ctx, names.ReadAPIPrefix+"/history/list?"+q.Encode(), maxListAnswer)
		if err != nil {
			return nil, false, historyForbidden(err)
		}
		var page struct {
			Objects []struct {
				Key string `json:"key"`
			} `json:"objects"`
			Next string `json:"next"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return nil, false, gateway("the coordinator's history list: %v", err)
		}
		for _, o := range page.Objects {
			keys = append(keys, o.Key)
		}
		if page.Next == "" || len(page.Objects) == 0 {
			return keys, false, nil
		}
		next := page.Next
		if skip != nil {
			next = skip(page.Next)
		}
		if next <= after {
			return keys, false, nil
		}
		after = next
	}
	return keys, true, nil
}

// pageParams are the attempt, slot, after and limit of a logs or samples
// request; attempt is -1 when not given. It answers 400 itself.
func pageParams(w http.ResponseWriter, q url.Values) (attempt int32, slot string, after int64, limit int, ok bool) {
	attempt, limit = -1, defaultHistoryPage
	if v := q.Get("attempt"); v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "attempt %q is not a number of one or more", v)
			return 0, "", 0, 0, false
		}
		if n == 0 {
			writeError(w, http.StatusBadRequest, "attempt 0: attempts start at 1")
			return 0, "", 0, 0, false
		}
		attempt = int32(n)
	}
	slot = q.Get("slot")
	if slot != "" && !isLabel(slot) {
		writeError(w, http.StatusBadRequest, "slot %q is not a slot name", slot)
		return 0, "", 0, 0, false
	}
	if v := q.Get("after"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "after %q is not a number of zero or more", v)
			return 0, "", 0, 0, false
		}
		after = n
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "limit %q is not a positive number", v)
			return 0, "", 0, 0, false
		}
		limit = min(n, maxHistoryPage)
	}
	return attempt, slot, after, limit, true
}

// samples answers GET .../runs/{run}/samples?node&attempt&slot&after&limit:
// {node, attempt, slot, samples, next} from the history (the attempt the
// newest when not given).
func (a *api) samples(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	node, ok := nodeParam(w, q)
	if !ok {
		return
	}
	attempt, slot, after, limit, ok := pageParams(w, q)
	if !ok {
		return
	}
	ref, ok := a.findRun(w, r)
	if !ok {
		return
	}
	if a.noCoordinator(w) {
		return
	}
	if attempt < 0 {
		at, err := a.defaultAttempt(r.Context(), ref, "samples", node, slot)
		if err != nil {
			writeCoordError(w, err)
			return
		}
		attempt = at
	}
	p, err := a.Coordinator.historyRead(r.Context(), "samples", ref.namespace(), ref.uid(), node, attempt, slot, after, limit)
	if err != nil {
		writeCoordError(w, err)
		return
	}
	if p.Samples == nil {
		p.Samples = []history.Sample{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"node": node, "attempt": attempt, "slot": slot,
		"samples": p.Samples, "next": p.Next})
}

// spans answers GET .../runs/{run}/spans: the run's spans from the
// history, {"spans":[…],"truncated":T}, as the coordinator answers them
// (one per span id, the run and node attempt spans first, at most
// history.MaxReadSpans and 8 MiB); at most maxSpanReads at once.
func (a *api) spans(w http.ResponseWriter, r *http.Request) {
	ref, ok := a.findRun(w, r)
	if !ok {
		return
	}
	if a.noCoordinator(w) {
		return
	}
	select {
	case a.spanReads <- struct{}{}:
		defer func() { <-a.spanReads }()
	default:
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusTooManyRequests, "too many spans reads at once; try again shortly")
		return
	}
	body, err := a.Coordinator.spansRead(r.Context(), ref.namespace(), ref.uid())
	if err != nil {
		writeCoordError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// --- stats ---

// statsDays is how many days of outcomes perDay holds when the request
// names no from; maxFillDays the longest range filled day by day.
const (
	statsDays   = 30
	maxFillDays = 366
)

type dayOutcomes struct {
	Day       string `json:"day"`
	Succeeded int64  `json:"succeeded"`
	Failed    int64  `json:"failed"`
	Cancelled int64  `json:"cancelled"`
}

// runStats is the body of GET /api/run-stats:
// counts by phase of the runs created in [from, to), Running and Pending
// from every live Run (of the project), whatever from and to; Last24h and
// Last7d count the runs created in those windows (within the range);
// PerDay is the outcomes per UTC day. A "cascaded" count is left
// out: a Runnel run depends on no other run, a record's failureClass is
// its root node's (never cascade), and the records keep no class per node
// (history.NodeFailureClasses is derived, not stored), so nothing in the
// history tells it.
type runStats struct {
	Running   int64         `json:"running"`
	Pending   int64         `json:"pending"`
	Succeeded int64         `json:"succeeded"`
	Failed    int64         `json:"failed"`
	Cancelled int64         `json:"cancelled"`
	Last24h   int64         `json:"last24h"`
	Last7d    int64         `json:"last7d"`
	PerDay    []dayOutcomes `json:"perDay"`
	Degraded  bool          `json:"degraded,omitempty"`
}

// The stats queries: their WHERE follows (runFilter.where).
const (
	statsCountsSQL = "SELECT phase, count(*) AS n, " +
		"count(*) FILTER (WHERE createdAt >= CAST(? AS TIMESTAMP_NS)) AS d1, " +
		"count(*) FILTER (WHERE createdAt >= CAST(? AS TIMESTAMP_NS)) AS d7 FROM runs"
	statsCountsTail = " GROUP BY ALL"
	statsDaysSQL    = "SELECT strftime(createdAt, '%Y-%m-%d') AS day, phase, count(*) AS n FROM runs"
	statsDaysTail   = " GROUP BY ALL ORDER BY day"
)

// runStatsRoute answers GET /api/run-stats?from&to&project.
func (a *api) runStatsRoute(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var f runFilter
	if p := q.Get("project"); p != "" {
		if !isLabel(p) {
			writeError(w, http.StatusBadRequest, "project %q is not a project name", p)
			return
		}
		f.project = p
	}
	var ok bool
	if f.from, ok = timeParam(w, q, "from"); !ok {
		return
	}
	if f.to, ok = timeParam(w, q, "to"); !ok {
		return
	}
	ctx := r.Context()
	now := a.Now().UTC()
	st := runStats{PerDay: []dayOutcomes{}}
	// Running and Pending: every live Run (of the project), whenever made.
	live, err := a.liveRecords(ctx, runFilter{project: f.project}, nil)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	// degraded answers the live counts only.
	degraded := func() {
		writeJSON(w, http.StatusOK, runStats{Running: st.Running, Pending: st.Pending, PerDay: []dayOutcomes{}, Degraded: true})
	}
	for _, l := range live {
		switch l.Phase {
		case history.PhaseRunning:
			st.Running++
		case history.PhasePending:
			st.Pending++
		}
	}
	if a.History == nil {
		degraded()
		return
	}
	where, args := f.where(nil)
	args = append([]any{sqlTime(now.Add(-24 * time.Hour)), sqlTime(now.Add(-7 * 24 * time.Hour))}, args...)
	res, err := a.History.query(ctx, statsCountsSQL+where+statsCountsTail, args)
	if errors.Is(err, errHistoryDown) {
		degraded()
		return
	}
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	for _, row := range res.Rows {
		var phase string
		var n, d1, d7 int64
		if len(row) < 4 || json.Unmarshal(row[0], &phase) != nil ||
			json.Unmarshal(row[1], &n) != nil || json.Unmarshal(row[2], &d1) != nil || json.Unmarshal(row[3], &d7) != nil {
			writeError(w, http.StatusBadGateway, "the run history's stats answer is not as asked")
			return
		}
		st.Last24h += d1
		st.Last7d += d7
		switch phase {
		case history.PhaseSucceeded:
			st.Succeeded += n
		case history.PhaseFailed:
			st.Failed += n
		case history.PhaseCancelled:
			st.Cancelled += n
		}
	}
	// Outcomes per day: of the range, or of the last statsDays days.
	df := f
	df.phases = []string{history.PhaseSucceeded, history.PhaseFailed, history.PhaseCancelled}
	start := now.AddDate(0, 0, -statsDays+1).Truncate(24 * time.Hour)
	if df.from == nil {
		df.from = &start
	} else {
		start = df.from.UTC()
	}
	end := now
	if df.to != nil && df.to.Before(now) {
		end = df.to.UTC()
	}
	where, args = df.where(nil)
	res, err = a.History.query(ctx, statsDaysSQL+where+statsDaysTail, args)
	if errors.Is(err, errHistoryDown) {
		degraded()
		return
	}
	if err != nil {
		writeHistoryError(w, err)
		return
	}
	byDay := map[string]*dayOutcomes{}
	var days []string
	day := func(d string) *dayOutcomes {
		if o := byDay[d]; o != nil {
			return o
		}
		byDay[d] = &dayOutcomes{Day: d}
		days = append(days, d)
		return byDay[d]
	}
	if end.Sub(start) <= maxFillDays*24*time.Hour {
		for t := start.Truncate(24 * time.Hour); !t.After(end); t = t.Add(24 * time.Hour) {
			day(t.Format(time.DateOnly))
		}
	}
	for _, row := range res.Rows {
		var d, phase string
		var n int64
		if len(row) < 3 || json.Unmarshal(row[0], &d) != nil || json.Unmarshal(row[1], &phase) != nil || json.Unmarshal(row[2], &n) != nil {
			writeError(w, http.StatusBadGateway, "the run history's stats answer is not as asked")
			return
		}
		o := day(d)
		switch phase {
		case history.PhaseSucceeded:
			o.Succeeded += n
		case history.PhaseFailed:
			o.Failed += n
		case history.PhaseCancelled:
			o.Cancelled += n
		}
	}
	slices.Sort(days)
	for _, d := range days {
		st.PerDay = append(st.PerDay, *byDay[d])
	}
	writeJSON(w, http.StatusOK, st)
}

// timeParam reads param of q, RFC 3339; nil when absent. It answers 400
// itself.
func timeParam(w http.ResponseWriter, q url.Values, param string) (*time.Time, bool) {
	v := q.Get(param)
	if v == "" {
		return nil, true
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		writeError(w, http.StatusBadRequest, "%s %q is not an RFC 3339 time", param, v)
		return nil, false
	}
	t = t.UTC()
	return &t, true
}
