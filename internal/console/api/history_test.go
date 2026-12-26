package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// fakeSidecar stands in for runnel-query: it holds one record per run
// (its runs view) and answers the console's own queries by reading their
// SQL as made of the condition constants of runs.go, each ? taken from
// args in order; any other SQL fails the test. A body without args is a
// passthrough query, answered with a fixed row.
type fakeSidecar struct {
	t   *testing.T
	srv *httptest.Server

	mu      sync.Mutex
	recs    []history.Record
	down    bool // answers 503, as before its first sync
	queries []sidecarQuery
	// code, when set, is the status a query is answered with instead
	// (0: answered).
	code func(sql string) int
	// cost are the points of the view cost (cost_test.go answers its
	// queries); maxRows, when set, cuts a cost answer to that many rows,
	// marked truncated, as the sidecar cuts at its limit.
	cost    []costPoint
	maxRows int
}

func (f *fakeSidecar) setCode(code func(sql string) int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.code = code
}

type sidecarQuery struct {
	SQL     string
	Args    []any
	HasArgs bool
}

func newFakeSidecar(t *testing.T) *fakeSidecar {
	f := &fakeSidecar{t: t}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeSidecar) add(recs ...history.Record) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recs = append(f.recs, recs...)
}

func (f *fakeSidecar) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

func (f *fakeSidecar) seen() []sidecarQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.queries)
}

func (f *fakeSidecar) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var raw map[string]json.RawMessage
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&raw))
	var q sidecarQuery
	require.NoError(f.t, json.Unmarshal(raw["sql"], &q.SQL))
	if a, ok := raw["args"]; ok {
		q.HasArgs = true
		require.NoError(f.t, json.Unmarshal(a, &q.Args))
	}
	f.queries = append(f.queries, q)
	if f.down {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "the first sync of the history is not done"})
		return
	}
	if f.code != nil {
		if c := f.code(q.SQL); c != 0 {
			writeJSON(w, c, map[string]string{"error": "failed"})
			return
		}
	}
	if !q.HasArgs {
		writeJSON(w, http.StatusOK, map[string]any{"columns": []map[string]string{{"name": "n", "type": "BIGINT"}},
			"rows": [][]any{{1}}, "truncated": false})
		return
	}
	res, err := f.answer(q.SQL, q.Args)
	if err != nil {
		f.t.Errorf("fake sidecar: %v: %s %v", err, q.SQL, q.Args)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// pred is a condition read from the console's SQL.
type pred func(history.Record) bool

func parseTS(t *testing.T, a any) time.Time {
	ts, err := time.Parse("2006-01-02 15:04:05.000000000", a.(string))
	require.NoError(t, err)
	return ts
}

func created(r history.Record) time.Time {
	if r.CreatedAt == nil {
		return time.Time{}
	}
	return *r.CreatedAt
}

// unlike reads a LIKE pattern the console makes (likeArg): %s% escaped.
func unlike(p string) string {
	p = strings.TrimSuffix(strings.TrimPrefix(p, "%"), "%")
	return strings.NewReplacer(`\\`, `\`, `\%`, `%`, `\_`, `_`).Replace(p)
}

// where reads conditions joined by AND, consuming args.
func (f *fakeSidecar) where(s string, args *[]any) ([]pred, error) {
	next := func() any {
		a := (*args)[0]
		*args = (*args)[1:]
		return a
	}
	var out []pred
	for s != "" {
		var p pred
		switch {
		case strings.HasPrefix(s, condPhaseIn):
			end := strings.Index(s, ")")
			cond := s[:end+1]
			var phases []string
			for range strings.Count(cond, "?") {
				phases = append(phases, next().(string))
			}
			p = func(r history.Record) bool { return slices.Contains(phases, r.Phase) }
			s = s[len(cond):]
		default:
			found := false
			for _, c := range []string{condProject, condEnv, condNamespace, condPipeline, condVia, condLabel, condLabelHas,
				condQ, condFrom, condTo, condCursor, condUID, condRun, condEnvScope} {
				if !strings.HasPrefix(s, c) {
					continue
				}
				found = true
				s = s[len(c):]
				switch c {
				case condProject:
					v := next()
					p = func(r history.Record) bool { return r.Project == v }
				case condEnv:
					v := next()
					p = func(r history.Record) bool { return r.Environment == v }
				case condNamespace:
					v := next()
					p = func(r history.Record) bool { return r.Namespace == v }
				case condPipeline:
					v := next()
					p = func(r history.Record) bool { return r.Pipeline == v }
				case condVia:
					v := next()
					p = func(r history.Record) bool { return r.StartedBy.Via == v }
				case condLabel, condLabelHas:
					path := next().(string)
					k := strings.TrimSuffix(strings.TrimPrefix(path, `$."`), `"`)
					if c == condLabel {
						v := next().(string)
						p = func(r history.Record) bool { l, ok := r.Labels[k]; return ok && l == v }
					} else {
						p = func(r history.Record) bool { _, ok := r.Labels[k]; return ok }
					}
				case condQ:
					n, pl, u := unlike(next().(string)), unlike(next().(string)), next().(string)
					p = func(r history.Record) bool {
						return strings.Contains(strings.ToLower(r.Name), strings.ToLower(n)) ||
							strings.Contains(strings.ToLower(r.Pipeline), strings.ToLower(pl)) || r.UID == u
					}
				case condFrom:
					ts := parseTS(f.t, next())
					p = func(r history.Record) bool { return !created(r).Before(ts) }
				case condTo:
					ts := parseTS(f.t, next())
					p = func(r history.Record) bool { return created(r).Before(ts) }
				case condCursor:
					t1, t2, u := parseTS(f.t, next()), parseTS(f.t, next()), next().(string)
					p = func(r history.Record) bool {
						return created(r).Before(t1) || (created(r).Equal(t2) && r.UID < u)
					}
				case condUID:
					v := next()
					p = func(r history.Record) bool { return r.UID == v }
				case condRun:
					u, n := next(), next()
					p = func(r history.Record) bool { return r.UID == u || r.Name == n }
				case condEnvScope:
					pr, en, ns, ns2 := next(), next(), next(), next()
					p = func(r history.Record) bool {
						return (r.Project == pr && r.Environment == en && r.Namespace == ns) ||
							(r.Project == "" && r.Environment == "" && r.Namespace == ns2)
					}
				}
				break
			}
			if !found {
				return nil, fmt.Errorf("unknown condition at %q", s)
			}
		}
		out = append(out, p)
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

func (f *fakeSidecar) filter(preds []pred) []history.Record {
	var out []history.Record
	for _, r := range f.recs {
		ok := true
		for _, p := range preds {
			ok = ok && p(r)
		}
		if ok {
			out = append(out, r)
		}
	}
	return out
}

// viewColumns are the columns of the runs view, in order.
var viewColumns = []string{"v", "uid", "name", "namespace", "project", "environment", "pipeline", "pipelineGeneration",
	"phase", "message", "summary", "failureClass", "failedNode", "rerunOf", "startNode", "final", "full", "createdAt",
	"startedAt", "endedAt", "recordedAt", "params", "labels", "pipelineSpec", "resolved", "nodes", "startedBy"}

func (f *fakeSidecar) answer(sql string, args []any) (map[string]any, error) {
	if len(args) != strings.Count(sql, "?") {
		return nil, fmt.Errorf("%d args for %d parameters", len(args), strings.Count(sql, "?"))
	}
	if strings.Contains(sql, " FROM cost") {
		return f.costAnswer(sql, args)
	}
	switch {
	case strings.HasPrefix(sql, statsCountsSQL):
		d1, d7 := parseTS(f.t, args[0]), parseTS(f.t, args[1])
		args = args[2:]
		preds, err := f.where(strings.TrimPrefix(strings.TrimSuffix(strings.TrimPrefix(sql, statsCountsSQL), statsCountsTail), " WHERE "), &args)
		if err != nil {
			return nil, err
		}
		type key struct{ phase string }
		counts := map[key][3]int64{}
		for _, r := range f.filter(preds) {
			k := key{r.Phase}
			c := counts[k]
			c[0]++
			if !created(r).Before(d1) {
				c[1]++
			}
			if !created(r).Before(d7) {
				c[2]++
			}
			counts[k] = c
		}
		rows := [][]any{}
		for k, c := range counts {
			rows = append(rows, []any{k.phase, c[0], c[1], c[2]})
		}
		return map[string]any{"columns": []map[string]string{{"name": "phase"}, {"name": "n"}, {"name": "d1"}, {"name": "d7"}},
			"rows": rows, "truncated": false}, nil
	case strings.HasPrefix(sql, statsDaysSQL):
		preds, err := f.where(strings.TrimPrefix(strings.TrimSuffix(strings.TrimPrefix(sql, statsDaysSQL), statsDaysTail), " WHERE "), &args)
		if err != nil {
			return nil, err
		}
		type key struct{ day, phase string }
		counts := map[key]int64{}
		for _, r := range f.filter(preds) {
			counts[key{created(r).UTC().Format(time.DateOnly), r.Phase}]++
		}
		rows := [][]any{}
		for k, n := range counts {
			rows = append(rows, []any{k.day, k.phase, n})
		}
		return map[string]any{"columns": []map[string]string{{"name": "day"}, {"name": "phase"}, {"name": "n"}},
			"rows": rows, "truncated": false}, nil
	}
	rest, ok := strings.CutPrefix(sql, "SELECT ")
	if !ok {
		return nil, fmt.Errorf("not a SELECT")
	}
	cols, rest, ok := strings.Cut(rest, " FROM runs")
	if !ok {
		return nil, fmt.Errorf("not FROM runs")
	}
	var order string
	limit := -1
	if i := strings.Index(rest, " ORDER BY "); i >= 0 {
		order, rest = rest[i:], rest[:i]
		o, l, ok := strings.Cut(order, " LIMIT ")
		if !ok {
			return nil, fmt.Errorf("no LIMIT")
		}
		n, err := strconv.Atoi(l)
		if err != nil {
			return nil, err
		}
		order, limit = o, n
	}
	preds, err := f.where(strings.TrimPrefix(rest, " WHERE "), &args)
	if err != nil {
		return nil, err
	}
	recs := f.filter(preds)
	slices.SortFunc(recs, newerFirst)
	switch order {
	case strings.TrimSuffix(runsOrder, " LIMIT "):
	case strings.TrimSuffix(runLookupOrder, " LIMIT 1"):
		u := args[0]
		args = args[1:]
		slices.SortStableFunc(recs, func(x, y history.Record) int {
			switch {
			case x.UID == u && y.UID != u:
				return -1
			case y.UID == u && x.UID != u:
				return 1
			}
			return 0
		})
	default:
		return nil, fmt.Errorf("unknown order %q", order)
	}
	if len(args) != 0 {
		return nil, fmt.Errorf("%d args left", len(args))
	}
	if limit >= 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	names := viewColumns
	if cols != "*" {
		names = nil
		for _, c := range strings.Split(cols, ",") {
			names = append(names, strings.Trim(strings.TrimSpace(c), `"`))
		}
	}
	columns := make([]map[string]string, len(names))
	for i, n := range names {
		columns[i] = map[string]string{"name": n, "type": "VARCHAR"}
	}
	rows := [][]any{}
	for _, r := range recs {
		b, err := json.Marshal(r)
		require.NoError(f.t, err)
		var m map[string]json.RawMessage
		require.NoError(f.t, json.Unmarshal(b, &m))
		row := make([]any, len(names))
		for i, n := range names {
			v, ok := m[n]
			switch {
			case !ok:
				row[i] = nil
			case jsonColumns[n]:
				row[i] = string(v) // JSON as text, as the views hold it
			default:
				row[i] = v
			}
		}
		rows = append(rows, row)
	}
	return map[string]any{"columns": columns, "rows": rows, "truncated": false}, nil
}

// fakeHistoryCoord stands in for the coordinator's history routes: every
// node attempt has n log lines "line-<seq>" and samples, numbered from 1.
// Its list route lists, for an attempt and slot folder, a chunk per 100
// lines (with merged set, one merged object for all but the last 150
// lines, then chunks); for a node's folder, one chunk in each of the
// node's folders ("<attempt %06d>/<slot>").
type fakeHistoryCoord struct {
	srv *httptest.Server

	mu       sync.Mutex
	lines    int
	merged   bool
	unlisted bool                // the list route lists no attempt folder
	folders  map[string][]string // node → its folders
	listPage int                 // keys per list page (default 1000)
	paths    []string            // the path and query of every request
	spans    int                 // the status of the spans route (200)
	// spansBody, when set, is the spans route's answer instead of
	// fakeSpansBody; with spansGate set, the route tells spansEntered
	// and waits on spansGate before it answers.
	spansBody    []byte
	spansGate    chan struct{}
	spansEntered chan struct{}
}

// fakeSpansBody is the fake's answer to a spans read.
const fakeSpansBody = `{"spans":[{"v":1,"traceId":"0123456789abcdef0123456789abcdef","spanId":"00000000000000a1",` +
	`"name":"run","start":"2026-12-16T12:00:00Z","end":"2026-12-16T12:00:01Z","status":{"code":"ok"},` +
	`"from":"operator"}],"truncated":true}`

func (f *fakeHistoryCoord) setSpans(code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.spans = code
}

// listKeys are the keys the fake lists under prefix p.
func (f *fakeHistoryCoord) listKeys(p string) []string {
	parts := strings.Split(p, "/")
	var keys []string
	switch {
	case len(parts) == 8 && parts[7] == "" && f.unlisted:
	case len(parts) == 8 && parts[7] == "": // history/logs/ns/uid/node/att/slot/
		first := 1
		if f.merged && f.lines > 150 {
			keys = append(keys, fmt.Sprintf("%smerged-%012d-%012d.ndjson.zst", p, 1, f.lines-150))
			first = f.lines - 149
		}
		for seq := first; seq <= f.lines; seq += 100 {
			keys = append(keys, fmt.Sprintf("%s%012d.ndjson", p, seq))
		}
	case len(parts) == 6 && parts[5] == "": // history/logs/ns/uid/node/
		for _, folder := range f.folders[parts[4]] {
			keys = append(keys, p+folder+"/000000000001.ndjson", p+folder+"/000000000101.ndjson")
		}
	}
	slices.Sort(keys)
	return keys
}

func (f *fakeHistoryCoord) setFolders(node string, folders ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.folders == nil {
		f.folders = map[string][]string{}
	}
	f.folders[node] = folders
}

func (f *fakeHistoryCoord) setMerged(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.merged = on
}

func (f *fakeHistoryCoord) setUnlisted(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unlisted = on
}

func (f *fakeHistoryCoord) setListPage(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listPage = n
}

func newFakeHistoryCoord(t *testing.T, lines int) *fakeHistoryCoord {
	f := &fakeHistoryCoord{lines: lines}
	mux := http.NewServeMux()
	page := func(w http.ResponseWriter, r *http.Request, kind string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.paths = append(f.paths, r.URL.Path+"?"+r.URL.RawQuery)
		q := r.URL.Query()
		after, err := strconv.Atoi(q.Get("after"))
		require.NoError(t, err)
		limit, err := strconv.Atoi(q.Get("limit"))
		require.NoError(t, err)
		attempt, err := strconv.Atoi(q.Get("attempt"))
		require.NoError(t, err)
		var lines []history.LogLine
		var samples []history.Sample
		next := after
		for seq := after + 1; seq <= f.lines && len(lines)+len(samples) < limit; seq++ {
			if kind == "logs" {
				lines = append(lines, history.LogLine{Seq: int64(seq), Node: r.PathValue("node"), Attempt: int32(attempt),
					Slot: history.PlainSlot, Msg: fmt.Sprintf("line-%d", seq)})
			} else {
				s := history.Sample{Seq: int64(seq), MemCurrent: int64(seq) << 20}
				if seq > 1 { // the first has no GPU reading
					util, used, total := int64(seq), int64(seq)<<20, int64(15)<<30
					s.GPUs = []history.GPU{{Index: 0, UtilPercent: &util, MemUsed: &used, MemTotal: &total}}
				}
				samples = append(samples, s)
			}
			next = seq
		}
		if kind == "logs" {
			writeJSON(w, http.StatusOK, map[string]any{"lines": lines, "next": next})
		} else {
			writeJSON(w, http.StatusOK, map[string]any{"samples": samples, "next": next})
		}
	}
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/history/logs/{ns}/{uid}/{node}", func(w http.ResponseWriter, r *http.Request) { page(w, r, "logs") })
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/history/samples/{ns}/{uid}/{node}", func(w http.ResponseWriter, r *http.Request) { page(w, r, "samples") })
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/history/spans/{ns}/{uid}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		code, body, gate, entered := f.spans, f.spansBody, f.spansGate, f.spansEntered
		f.mu.Unlock()
		if gate != nil {
			entered <- struct{}{}
			<-gate
		}
		switch code {
		case 0, http.StatusOK:
		case http.StatusForbidden:
			writeJSON(w, code, map[string]string{"error": "not the console"})
			return
		default:
			w.Header().Set("Retry-After", "1")
			writeJSON(w, code, map[string]string{"error": "busy"})
			return
		}
		if body == nil {
			body = []byte(fakeSpansBody)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/history/list", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.paths = append(f.paths, r.URL.Path+"?"+r.URL.RawQuery)
		q := r.URL.Query()
		n := f.listPage
		if n <= 0 {
			n = 1000
		}
		objects := []map[string]any{}
		next := ""
		for _, k := range f.listKeys(q.Get("prefix")) {
			if a := q.Get("after"); a != "" && k <= a {
				continue
			}
			if len(objects) == n {
				next = objects[n-1]["key"].(string)
				break
			}
			objects = append(objects, map[string]any{"key": k, "size": 1})
		}
		writeJSON(w, http.StatusOK, map[string]any{"objects": objects, "next": next})
	})
	// A stream listing and read of any run: one empty port read/out.
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/namespaces/{ns}/runs/{run}/streams", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		f.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"streams": []map[string]any{{"node": "read", "port": "out"}}})
	})
	mux.HandleFunc("GET "+names.ReadAPIPrefix+"/namespaces/{ns}/runs/{run}/streams/{node}/{port}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(names.HeaderReleased, "0")
		w.Header().Set(names.HeaderSealed, "true")
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeHistoryCoord) setLines(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lines = n
}

func (f *fakeHistoryCoord) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.paths)
}

// histEnv is the API with a run history (fake sidecar), the coordinator's
// history routes (fake), and pod logs from a fake clientset (every log
// reads "fake logs").
type histEnv struct {
	*env
	side  *fakeSidecar
	coord *fakeHistoryCoord
}

// startHist starts the API with a fake history; opts change its Config.
func startHist(t *testing.T, opts ...func(*Config)) *histEnv {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	tokenFile := filepath.Join(dir, "coordinator-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("console-token-1\n"), 0o600))
	side := newFakeSidecar(t)
	hc := newFakeHistoryCoord(t, 25)
	hist, err := NewHistory(side.srv.URL)
	require.NoError(t, err)
	coord, err := NewCoordinator(hc.srv.URL, tokenFile, "")
	require.NoError(t, err)
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	e := &env{t: t, cfg: cfg, c: c, clock: time.Now().UTC().Truncate(time.Second)}
	conf := Config{Client: c, Reader: c, Pods: k8sfake.NewSimpleClientset().CoreV1(), Now: func() time.Time { return e.clock },
		Coordinator: coord, History: hist}
	for _, o := range opts {
		o(&conf)
	}
	Register(s, conf)
	e.h = s.Handler()
	return &histEnv{env: e, side: side, coord: hc}
}

// record is a run record of run uid named name in project/env (namespace
// project-env), created at created, with two nodes of 100 and 23 bytes
// out.
func record(uid, name, project, env, pipeline, phase string, created time.Time) history.Record {
	c := created.UTC()
	r := history.Record{V: 1, UID: uid, Name: name, Namespace: project + "-" + env, Project: project, Environment: env,
		Pipeline: pipeline, Phase: phase, StartedBy: history.StartedBy{Via: names.StartedViaConsole}, CreatedAt: &c,
		RecordedAt: c.Add(time.Minute), Final: ended(phase), Full: true,
		Nodes: []history.NodeRecord{
			{ID: "read", Phase: history.PhaseSucceeded, Attempt: 1, Ports: []history.PortRecord{{Name: "out", Bytes: 100}}},
			{ID: "write", Phase: phase, Attempt: 2, Ports: []history.PortRecord{{Name: "out", Bytes: 23}}},
		}}
	if ended(phase) {
		r.Summary = "Imported 3 rows"
	}
	return r
}

// TestHistoryQueryPassthrough: the user's SQL goes to the sidecar as it
// is, without args, and its answer comes back; the body is capped.
func TestHistoryQueryPassthrough(t *testing.T) {
	e := startHist(t)
	w := e.do("POST", "/api/history/query", `{"sql":"SELECT count(*) AS n FROM runs WHERE name = 'x'"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"columns":[{"name":"n","type":"BIGINT"}],"rows":[[1]],"truncated":false}`, w.Body.String())
	q := e.side.seen()
	require.Len(t, q, 1)
	require.Equal(t, "SELECT count(*) AS n FROM runs WHERE name = 'x'", q[0].SQL)
	require.False(t, q[0].HasArgs, "a user's query is sent without args")

	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/history/query", `{"sql":"SELECT 1","args":["x"]}`).Code)
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/history/query", `{"sql":"  "}`).Code)
	big := `{"sql":"SELECT '` + strings.Repeat("a", 64<<10) + `'"}`
	require.Equal(t, http.StatusBadRequest, e.do("POST", "/api/history/query", big).Code)
	require.Len(t, e.side.seen(), 1, "refused bodies never reach the sidecar")

	e.side.setDown(true)
	w = e.do("POST", "/api/history/query", `{"sql":"SELECT 1"}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())

	// Without a sidecar at all: 503 too.
	e.side.srv.Close()
	w = e.do("POST", "/api/history/query", `{"sql":"SELECT 1"}`)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
}

type statsJSON struct {
	Running   int64 `json:"running"`
	Pending   int64 `json:"pending"`
	Succeeded int64 `json:"succeeded"`
	Failed    int64 `json:"failed"`
	Cancelled int64 `json:"cancelled"`
	Last24h   int64 `json:"last24h"`
	Last7d    int64 `json:"last7d"`
	PerDay    []struct {
		Day       string `json:"day"`
		Succeeded int64  `json:"succeeded"`
		Failed    int64  `json:"failed"`
		Cancelled int64  `json:"cancelled"`
	} `json:"perDay"`
	Degraded bool `json:"degraded"`
}

func TestRunStats(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	e.makeRun(ns, "etl-live", "Running")
	e.makeRun(ns, "etl-wait", "")
	now := e.clock
	hour := time.Hour
	day := 24 * hour
	e.side.add(
		record("u1", "etl-1", "cinelabs", "dev", "etl", history.PhaseSucceeded, now.Add(-2*hour)),
		record("u2", "etl-2", "cinelabs", "dev", "etl", history.PhaseSucceeded, now.Add(-3*day)),
		record("u3", "etl-3", "cinelabs", "dev", "etl", history.PhaseFailed, now.Add(-5*hour)),
		record("u4", "etl-4", "cinelabs", "dev", "etl", history.PhaseFailed, now.Add(-5*hour)),
		record("u5", "etl-5", "cinelabs", "dev", "etl", history.PhaseCancelled, now.Add(-10*day)),
		record("u6", "imp-1", "other", "dev", "imp", history.PhaseSucceeded, now.Add(-hour)),
	)
	w := e.do("GET", "/api/run-stats", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	s := decodeBody[statsJSON](t, w)
	require.Equal(t, int64(1), s.Running)
	require.Equal(t, int64(1), s.Pending)
	require.Equal(t, int64(3), s.Succeeded)
	require.Equal(t, int64(2), s.Failed)
	// No "cascaded": a record's failureClass is its root node's, never
	// cascade, and the records keep no class per node to count by.
	require.NotContains(t, w.Body.String(), "cascade")
	require.NotContains(t, statsCountsSQL, "cascade")
	require.Equal(t, int64(1), s.Cancelled)
	require.Equal(t, int64(4), s.Last24h)
	require.Equal(t, int64(5), s.Last7d)
	require.Len(t, s.PerDay, statsDays)
	require.Equal(t, now.Format(time.DateOnly), s.PerDay[len(s.PerDay)-1].Day)
	byDay := map[string][3]int64{}
	for _, d := range s.PerDay {
		byDay[d.Day] = [3]int64{d.Succeeded, d.Failed, d.Cancelled}
	}
	require.Equal(t, [3]int64{1, 0, 0}, byDay[now.Add(-3*day).Format(time.DateOnly)])
	require.Equal(t, [3]int64{0, 0, 1}, byDay[now.Add(-10*day).Format(time.DateOnly)])

	// One project; a range.
	s = decodeBody[statsJSON](t, e.do("GET", "/api/run-stats?project=other", ""))
	require.Equal(t, int64(0), s.Running)
	require.Equal(t, int64(1), s.Succeeded)
	require.Equal(t, int64(0), s.Failed)
	from := now.Add(-4 * day).Format(time.RFC3339)
	s = decodeBody[statsJSON](t, e.do("GET", "/api/run-stats?project=cinelabs&from="+from, ""))
	require.Equal(t, int64(2), s.Succeeded)
	require.Equal(t, int64(0), s.Cancelled)
	require.Len(t, s.PerDay, 5)
	require.Equal(t, int64(1), s.Running, "live Runs whenever made")
	require.Equal(t, int64(1), s.Pending)
	s = decodeBody[statsJSON](t, e.do("GET", "/api/run-stats?to="+now.Add(-200*day).Format(time.RFC3339), ""))
	require.Equal(t, int64(1), s.Running)
	require.Equal(t, int64(0), s.Succeeded)
	require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/run-stats?from=yesterday", "").Code)

	// The second query failing (busy, or past its timeout): degraded too,
	// the live counts only.
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		e.side.setCode(func(sql string) int {
			if strings.HasPrefix(sql, statsDaysSQL) {
				return code
			}
			return 0
		})
		w = e.do("GET", "/api/run-stats", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		s = decodeBody[statsJSON](t, w)
		require.True(t, s.Degraded, code)
		require.Equal(t, int64(1), s.Running)
		require.Equal(t, int64(0), s.Succeeded)
		require.Empty(t, s.PerDay)
	}
	e.side.setCode(nil)

	// The history down: live counts only, degraded.
	e.side.setDown(true)
	w = e.do("GET", "/api/run-stats", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	s = decodeBody[statsJSON](t, w)
	require.True(t, s.Degraded)
	require.Equal(t, int64(1), s.Running)
	require.Equal(t, int64(0), s.Succeeded)
}

// TestRemaskConfig: remask masks a stored record's node config by its own
// resolved sensitive locations (an exact placeholder kept), and its params
// by the schema's locations and by the params those values name. A config
// it cannot read is replaced by "***" and the params left out.
func TestRemaskConfig(t *testing.T) {
	schema := `{"type":"object","properties":{"db":{"type":"object","properties":{"password":{"type":"string","x-sensitive":true}}},` +
		`"token":{"type":"string"},"n":{"type":"integer"}}}`
	spec := &v1alpha1.PipelineSpec{Params: &apiextensionsv1.JSON{Raw: []byte(schema)}, Nodes: []v1alpha1.Node{
		{ID: "fetch", Image: "i", Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"prefix-{{$.token}}","user":"{{$.n}}","x":1}`)}},
		{ID: "load", Image: "i", Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"plain-secret"}`)}},
	}}
	r := history.Record{Full: true, PipelineSpec: spec,
		Params:   json.RawMessage(`{"db":{"password":"pw-1"},"token":"tok-1","n":1}`),
		Resolved: []v1alpha1.ResolvedNode{{ID: "fetch", SensitiveConfig: []string{"/auth", "/user"}}, {ID: "load"}}}
	stored := spec.DeepCopy()
	remask(&r)
	require.JSONEq(t, `{"auth":"***","user":"{{$.n}}","x":1}`, string(r.PipelineSpec.Nodes[0].Config.Raw))
	require.JSONEq(t, `{"auth":"plain-secret"}`, string(r.PipelineSpec.Nodes[1].Config.Raw), "no locations: as stored")
	require.JSONEq(t, `{"db":{"password":"***"},"token":"***","n":"***"}`, string(r.Params))
	require.Equal(t, stored, spec, "the record read is not changed")

	// A config that cannot be read.
	bad := history.Record{Full: true, Params: json.RawMessage(`{"token":"tok-1"}`),
		PipelineSpec: &v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{
			{ID: "fetch", Image: "i", Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":`)}}}},
		Resolved: []v1alpha1.ResolvedNode{{ID: "fetch", SensitiveConfig: []string{"/auth"}}}}
	remask(&bad)
	require.Equal(t, `"***"`, string(bad.PipelineSpec.Nodes[0].Config.Raw))
	require.Nil(t, bad.Params)

	// A record written before sensitiveConfig existed: as before.
	old := history.Record{Full: true, Params: json.RawMessage(`{"token":"tok-1","n":1}`),
		PipelineSpec: &v1alpha1.PipelineSpec{Params: &apiextensionsv1.JSON{Raw: []byte(schema)}, Nodes: []v1alpha1.Node{
			{ID: "fetch", Image: "i", Config: &apiextensionsv1.JSON{Raw: []byte(`{"auth":"prefix-{{$.token}}"}`)}}}},
		Resolved: []v1alpha1.ResolvedNode{{ID: "fetch"}}}
	remask(&old)
	require.JSONEq(t, `{"auth":"prefix-{{$.token}}"}`, string(old.PipelineSpec.Nodes[0].Config.Raw))
	require.JSONEq(t, `{"token":"tok-1","n":1}`, string(old.Params))
}

// TestRunSpans: a run's spans are the coordinator's answer for the run's
// namespace and UID, passed through, for a live run and for one known
// only from history; an unknown run is 404; the coordinator's 503 is 503.
func TestRunSpans(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	live := e.makeRun(ns, "etl-live", "Running")
	e.side.add(record("u-old", "etl-old", "cinelabs", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour)))

	for path, uid := range map[string]string{"etl-live": string(live.UID), "etl-old": "u-old"} {
		w := e.do("GET", "/api/envs/cinelabs/dev/runs/"+path+"/spans", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))
		require.JSONEq(t, fakeSpansBody, w.Body.String())
		reqs := e.coord.requests()
		require.Equal(t, names.ReadAPIPrefix+"/history/spans/"+ns+"/"+uid, reqs[len(reqs)-1], path)
	}

	w := e.do("GET", "/api/envs/cinelabs/dev/runs/etl-404/spans", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())

	e.coord.setSpans(http.StatusServiceUnavailable)
	w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-old/spans", "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())

	// The coordinator refusing the console says so.
	e.coord.setSpans(http.StatusForbidden)
	w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-old/spans", "")
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	require.Equal(t, "the coordinator does not let the console read the run history: not the console", errorOf(t, w))

	// An answer that is not JSON, or past 9 MiB, is the coordinator's fault.
	e.coord.setSpans(http.StatusOK)
	for _, body := range [][]byte{[]byte("<html>"), append(append([]byte(`{"spans":["`), bytes.Repeat([]byte("x"), 9<<20)...), `"],"truncated":false}`...)} {
		e.coord.mu.Lock()
		e.coord.spansBody = body
		e.coord.mu.Unlock()
		w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-old/spans", "")
		require.Equal(t, http.StatusBadGateway, w.Code, w.Body.String()[:min(w.Body.Len(), 200)])
	}
}

// TestRunSpansLimit: at most maxSpanReads spans reads at once; another is
// 429 with Retry-After until one ends.
func TestRunSpansLimit(t *testing.T) {
	e := startHist(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	e.side.add(record("u-old", "etl-old", "cinelabs", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour)))
	const path = "/api/envs/cinelabs/dev/runs/etl-old/spans"
	gate := make(chan struct{})
	e.coord.mu.Lock()
	e.coord.spansGate, e.coord.spansEntered = gate, make(chan struct{}, maxSpanReads)
	e.coord.mu.Unlock()
	done := make(chan *httptest.ResponseRecorder, maxSpanReads)
	for range maxSpanReads {
		go func() { done <- e.do("GET", path, "") }()
	}
	for range maxSpanReads {
		select {
		case <-e.coord.spansEntered:
		case <-time.After(30 * time.Second):
			t.Fatal("the spans reads did not reach the coordinator")
		}
	}
	w := e.do("GET", path, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
	require.Equal(t, "5", w.Header().Get("Retry-After"))

	// One ends: its slot is free again.
	gate <- struct{}{}
	require.Equal(t, http.StatusOK, (<-done).Code)
	e.coord.mu.Lock()
	e.coord.spansGate = nil
	e.coord.mu.Unlock()
	w = e.do("GET", path, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	close(gate)
	require.Equal(t, http.StatusOK, (<-done).Code)
}

// TestRunSpansWithoutCoordinator: without a coordinator configured, the
// spans route says so.
func TestRunSpansWithoutCoordinator(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	e.makeRun("cinelabs-dev", "etl-live", "Running")
	w := e.do("GET", "/api/envs/cinelabs/dev/runs/etl-live/spans", "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
}
