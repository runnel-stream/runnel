package api

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

type runsJSON struct {
	Runs []struct {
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
		Nodes       int               `json:"nodes"`
		NodesDone   int               `json:"nodesDone"`
		Bytes       int64             `json:"bytes"`
		Live        bool              `json:"live"`
	} `json:"runs"`
	Next     string `json:"next"`
	Degraded bool   `json:"degraded"`
}

func (r runsJSON) names() []string {
	out := []string{}
	for _, x := range r.Runs {
		out = append(out, x.Name)
	}
	return out
}

func (e *histEnv) runs(query string) runsJSON {
	e.t.Helper()
	w := e.do("GET", "/api/runs"+query, "")
	require.Equal(e.t, http.StatusOK, w.Code, w.Body.String())
	return decodeBody[runsJSON](e.t, w)
}

func TestRunsListFromHistory(t *testing.T) {
	e := startHist(t)
	now := e.clock
	e.side.add(
		record("u1", "etl-1", "cinelabs", "dev", "etl", history.PhaseSucceeded, now.Add(-3*time.Hour)),
		record("u2", "etl-2", "cinelabs", "prod", "etl", history.PhaseFailed, now.Add(-2*time.Hour)),
		record("u3", "imp-1", "other", "dev", "imp", history.PhaseCancelled, now.Add(-time.Hour)),
	)
	l := e.runs("")
	require.Equal(t, []string{"imp-1", "etl-2", "etl-1"}, l.names())
	require.Empty(t, l.Next)
	require.False(t, l.Degraded)
	r := l.Runs[2]
	require.Equal(t, "u1", r.UID)
	require.Equal(t, "cinelabs", r.Project)
	require.Equal(t, "dev", r.Environment)
	require.Equal(t, "succeeded", r.Phase)
	require.Equal(t, "Imported 3 rows", r.Summary)
	require.Equal(t, names.StartedViaConsole, r.StartedBy.Via)
	require.Equal(t, 2, r.Nodes)
	require.Equal(t, 2, r.NodesDone)
	require.Equal(t, int64(123), r.Bytes)
	require.False(t, r.Live)
	require.Equal(t, 1, l.Runs[1].NodesDone, "the failed node is not done")

	// Pages: newest first, the cursor carries on.
	p1 := e.runs("?limit=2")
	require.Equal(t, []string{"imp-1", "etl-2"}, p1.names())
	require.NotEmpty(t, p1.Next)
	p2 := e.runs("?limit=2&cursor=" + url.QueryEscape(p1.Next))
	require.Equal(t, []string{"etl-1"}, p2.names())
	require.Empty(t, p2.Next)

	// limit is cut to 500; nonsense is 400.
	for _, q := range []string{"?limit=0", "?limit=x", "?cursor=junk", "?phase=bogus", "?startedBy=someone",
		"?from=yesterday", "?project=A_B", "?label=" + url.QueryEscape("a b=c")} {
		require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/runs"+q, "").Code, q)
	}
	e.runs("?limit=100000")
	last := e.side.seen()
	require.True(t, strings.HasSuffix(last[len(last)-1].SQL, " LIMIT 501"), last[len(last)-1].SQL)
}

func TestRunsListLiveOverlay(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	// A: running in Kubernetes, pending in history (behind).
	a := e.makeRun(ns, "etl-a", "Running")
	// B: pending in Kubernetes, not in history yet.
	e.makeRun(ns, "etl-b", "")
	// C: ended in both; the history's row (with its summary) is shown.
	c := e.makeRun(ns, "etl-c", "Succeeded")
	rec := func(run *v1alpha1.Run, phase string) history.Record {
		r := record(string(run.UID), run.Name, "cinelabs", "dev", "etl", phase, run.CreationTimestamp.Time)
		return r
	}
	e.side.add(rec(a, history.PhasePending), rec(c, history.PhaseSucceeded),
		record("u-old", "etl-old", "cinelabs", "dev", "etl", history.PhaseFailed, e.clock.Add(-48*time.Hour)))

	l := e.runs("")
	require.Len(t, l.Runs, 4, l.names())
	byName := map[string]int{}
	for i, r := range l.Runs {
		_, dup := byName[r.Name]
		require.False(t, dup, "%s listed twice", r.Name)
		byName[r.Name] = i
	}
	ra := l.Runs[byName["etl-a"]]
	require.True(t, ra.Live)
	require.Equal(t, "running", ra.Phase)
	require.Equal(t, "cinelabs", ra.Project)
	rb := l.Runs[byName["etl-b"]]
	require.True(t, rb.Live)
	require.Equal(t, "pending", rb.Phase)
	rc := l.Runs[byName["etl-c"]]
	require.False(t, rc.Live)
	require.Equal(t, "Imported 3 rows", rc.Summary, "the history's row of an ended run")
	require.Equal(t, "etl-old", l.Runs[3].Name)

	// Filters apply to the live Runs too.
	require.Equal(t, []string{"etl-a"}, e.runs("?phase=running").names())
	require.ElementsMatch(t, []string{"etl-a", "etl-b"}, e.runs("?phase=running,pending").names())
	require.Empty(t, e.runs("?project=other").Runs)

	// The history down: the live Runs only, degraded, 200.
	e.side.setDown(true)
	l = e.runs("")
	require.True(t, l.Degraded)
	require.ElementsMatch(t, []string{"etl-a", "etl-b", "etl-c"}, l.names())
	e.side.setDown(false)
	e.side.setCode(func(string) int { return http.StatusGatewayTimeout })
	l = e.runs("")
	require.True(t, l.Degraded, "a query past its timeout")
	require.Len(t, l.Runs, 3)
	e.side.setCode(nil)
	e.side.srv.Close() // refused
	l = e.runs("")
	require.True(t, l.Degraded)
	require.Len(t, l.Runs, 3)
}

func TestRunsListFilters(t *testing.T) {
	e := startHist(t)
	now := e.clock
	q := record("u1", "nightly-1", "cinelabs", "dev", "nightly", history.PhaseSucceeded, now.Add(-5*time.Hour))
	q.StartedBy = history.StartedBy{Via: names.StartedViaQueue, Queue: "inbox"}
	q.Labels = map[string]string{"team": "data", names.LabelQueue: "inbox"}
	m := record("u2", "etl-2", "cinelabs", "prod", "etl", history.PhaseFailed, now.Add(-4*time.Hour))
	m.StartedBy.Via = names.StartedViaMCP
	m.Labels = map[string]string{"team": "web"}
	o := record("u3", "etl-3", "other", "dev", "etl", history.PhaseRunning, now.Add(-time.Hour))
	e.side.add(q, m, o)

	for _, c := range []struct {
		query string
		want  []string
	}{
		{"?project=cinelabs", []string{"etl-2", "nightly-1"}},
		{"?project=cinelabs&env=prod", []string{"etl-2"}},
		{"?pipeline=etl", []string{"etl-3", "etl-2"}},
		{"?phase=failed", []string{"etl-2"}},
		{"?phase=failed&phase=running", []string{"etl-3", "etl-2"}},
		{"?startedBy=queue", []string{"nightly-1"}},
		{"?label=team%3Dweb", []string{"etl-2"}},
		{"?label=team", []string{"etl-2", "nightly-1"}},
		{"?label=team&label=" + url.QueryEscape(names.LabelQueue+"=inbox"), []string{"nightly-1"}},
		{"?q=NIGHT", []string{"nightly-1"}},
		{"?q=u3", []string{"etl-3"}},
		{"?q=%25", []string{}},
		{"?q=_", []string{}},
		{"?from=" + url.QueryEscape(now.Add(-270*time.Minute).Format(time.RFC3339)), []string{"etl-3", "etl-2"}},
		{"?to=" + url.QueryEscape(now.Add(-2*time.Hour).Format(time.RFC3339)), []string{"etl-2", "nightly-1"}},
	} {
		require.Equal(t, c.want, e.runs(c.query).names(), c.query)
	}

	// Request input is never SQL: a filter value with a quote matches
	// nothing, and no query's text holds it.
	for _, evil := range []string{"' OR 1=1 --", `etl' OR '1'='1`, "x'); DROP VIEW runs; --"} {
		require.Empty(t, e.runs("?q="+url.QueryEscape(evil)).Runs, evil)
	}
	for _, s := range e.side.seen() {
		require.NotContains(t, s.SQL, "1=1")
		require.NotContains(t, s.SQL, "DROP")
		require.NotContains(t, s.SQL, "NIGHT")
		require.NotContains(t, s.SQL, "cinelabs")
		require.True(t, s.HasArgs)
	}
}

type runDetailJSON struct {
	UID       string          `json:"uid"`
	Name      string          `json:"name"`
	Namespace string          `json:"namespace"`
	Project   string          `json:"project"`
	Phase     string          `json:"phase"`
	Params    json.RawMessage `json:"params"`
	Nodes     []struct {
		ID      string             `json:"id"`
		Metrics map[string]float64 `json:"metrics"`
	} `json:"nodes"`
	Bytes    int64 `json:"bytes"`
	Live     bool  `json:"live"`
	Degraded bool  `json:"degraded"`
}

func (e *histEnv) run(path string) runDetailJSON {
	e.t.Helper()
	w := e.do("GET", path, "")
	require.Equal(e.t, http.StatusOK, w.Code, w.Body.String())
	return decodeBody[runDetailJSON](e.t, w)
}

func TestRunRouteByUIDAfterNameReuse(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	now := e.clock
	e.side.add(
		record("u-old", "etl-1", "cinelabs", "dev", "etl", history.PhaseSucceeded, now.Add(-2*time.Hour)),
		record("u-new", "etl-1", "cinelabs", "dev", "etl", history.PhaseFailed, now.Add(-time.Hour)),
		record("u-gone", "etl-2", "cinelabs", "dev", "etl", history.PhaseSucceeded, now.Add(-3*time.Hour)),
		record("u-elsewhere", "etl-9", "other", "dev", "etl", history.PhaseSucceeded, now.Add(-time.Hour)),
	)
	live := e.makeRun(ns, "etl-2", "Running")

	require.Equal(t, "u-new", e.run("/api/envs/cinelabs/dev/runs/etl-1").UID, "a name is its newest run")
	require.Equal(t, "u-old", e.run("/api/envs/cinelabs/dev/runs/u-old").UID, "a UID is that run")
	d := e.run("/api/envs/cinelabs/dev/runs/etl-2")
	require.Equal(t, string(live.UID), d.UID, "the Run that exists is the newest of its name")
	require.True(t, d.Live)
	require.Equal(t, "u-gone", e.run("/api/envs/cinelabs/dev/runs/u-gone").UID)
	require.Equal(t, string(live.UID), e.run("/api/envs/cinelabs/dev/runs/"+string(live.UID)).UID)
	// Another environment's run is not this one's.
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/u-elsewhere", "").Code)
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-9", "").Code)

	// A namespace name alone is not the environment: a record of another
	// project's environment in a namespace of the same name is not this
	// environment's run; one with no project and environment recorded is.
	foreign := record("u-foreign", "etl-7", "other", "x", "etl", history.PhaseSucceeded, now.Add(-time.Hour))
	foreign.Namespace = ns
	unowned := record("u-unowned", "etl-8", "", "", "etl", history.PhaseSucceeded, now.Add(-time.Hour))
	unowned.Namespace = ns
	e.side.add(foreign, unowned)
	for _, p := range []string{"etl-7", "u-foreign", "etl-7/logs?node=read", "etl-7/samples?node=read", "etl-7/streams/read/out"} {
		w := e.do("GET", "/api/envs/cinelabs/dev/runs/"+p, "")
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", p, w.Body.String())
	}
	require.Equal(t, "u-unowned", e.run("/api/envs/cinelabs/dev/runs/etl-8").UID)
	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "u-foreign")
	require.Contains(t, w.Body.String(), "u-unowned")
}

// TestRunsListCursorWithLiveOverlay: rows of live Runs added after the
// last history row read never push the cursor past history rows not read
// yet; every matching run is listed once over the pages.
func TestRunsListCursorWithLiveOverlay(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	// L: running, only in Kubernetes, the oldest.
	l := e.makeRun(ns, "etl-l", "Running")
	time.Sleep(2100 * time.Millisecond)
	// H1, H2: running in history (behind), succeeded in Kubernetes: the
	// newest.
	h1 := e.makeRun(ns, "etl-h1", "Succeeded")
	h2 := e.makeRun(ns, "etl-h2", "Succeeded")
	t0 := l.CreationTimestamp.Time
	e.side.add(
		record(string(h1.UID), h1.Name, "cinelabs", "dev", "etl", history.PhaseRunning, h1.CreationTimestamp.Time),
		record(string(h2.UID), h2.Name, "cinelabs", "dev", "etl", history.PhaseRunning, h2.CreationTimestamp.Time),
		// H3, H4: running, only in history, between L and H1.
		record("u-h3", "etl-h3", "cinelabs", "dev", "etl", history.PhaseRunning, t0.Add(1500*time.Millisecond)),
		record("u-h4", "etl-h4", "cinelabs", "dev", "etl", history.PhaseRunning, t0.Add(time.Second)),
	)
	var all []string
	cursor := ""
	for page := 0; page < 5; page++ {
		q := "?limit=2&phase=running"
		if cursor != "" {
			q += "&cursor=" + url.QueryEscape(cursor)
		}
		p := e.runs(q)
		all = append(all, p.names()...)
		if p.Next == "" {
			break
		}
		cursor = p.Next
	}
	require.Equal(t, []string{"etl-h3", "etl-h4", "etl-l"}, all)
}

func TestRunGetAfterRunDeleted(t *testing.T) {
	e := startHist(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	r := record("u1", "etl-1", "cinelabs", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour))
	r.Nodes[0].Metrics = map[string]float64{"rows": 3}
	e.side.add(r)
	d := e.run("/api/envs/cinelabs/dev/runs/etl-1")
	require.Equal(t, "u1", d.UID)
	require.Equal(t, "succeeded", d.Phase)
	require.False(t, d.Live)
	require.Equal(t, int64(123), d.Bytes)
	require.Equal(t, 3.0, d.Nodes[0].Metrics["rows"])

	w := e.do("GET", "/api/envs/cinelabs/dev/runs/etl-404", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/cinelabs/dev/runs/a%2Fb", "").Code)

	// The history down and no Run: 503, not 404.
	e.side.setDown(true)
	w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1", "")
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
}

func TestRunGetAfterEnvironmentRemoved(t *testing.T) {
	e := startHist(t)
	e.side.add(record("u1", "etl-1", "gone", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour)))
	d := e.run("/api/envs/gone/dev/runs/etl-1")
	require.Equal(t, "u1", d.UID)
	require.Equal(t, "gone-dev", d.Namespace)
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/envs/gone/prod/runs/etl-1", "").Code)

	// Its logs and samples come from the history, by its namespace and UID.
	w := e.do("GET", "/api/envs/gone/dev/runs/etl-1/logs?node=write", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var logs struct {
		Source  string            `json:"source"`
		Attempt int32             `json:"attempt"`
		Lines   []history.LogLine `json:"lines"`
		Next    int64             `json:"next"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &logs))
	require.Equal(t, "history", logs.Source)
	require.Equal(t, int32(2), logs.Attempt, "the node's latest attempt")
	require.Len(t, logs.Lines, 25)
	reqs := e.coord.requests()
	require.Contains(t, reqs[len(reqs)-1], names.ReadAPIPrefix+"/history/logs/gone-dev/u1/write?")
	require.Contains(t, reqs[len(reqs)-1], "attempt=2")

	w = e.do("GET", "/api/envs/gone/dev/runs/etl-1/samples?node=read&attempt=1&limit=5", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var s struct {
		Samples []history.Sample `json:"samples"`
		Next    int64            `json:"next"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &s))
	require.Len(t, s.Samples, 5)
	require.Nil(t, s.Samples[0].GPUs)
	require.Equal(t, int64(2), *s.Samples[1].GPUs[0].UtilPercent)
	require.Contains(t, w.Body.String(), `"gpus":[{"index":0,"utilPercent":2,"memUsed":2097152,"memTotal":16106127360}]`)
	require.Equal(t, int64(5), s.Next)

	// A stream sample asks the coordinator by namespace and UID.
	w = e.do("GET", "/api/envs/gone/dev/runs/etl-1/streams/read/out", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	reqs = e.coord.requests()
	require.Contains(t, reqs, names.ReadAPIPrefix+"/namespaces/gone-dev/runs/u1/streams")

	// A download asked by UID, as the console asks, is named by the run's
	// name.
	w = e.do("GET", "/api/envs/gone/dev/runs/u1/streams/read/out/download", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, `attachment; filename=etl-1-read-out.ndjson`, w.Header().Get("Content-Disposition"))
}

func TestLogsLivePodThenHistory(t *testing.T) {
	e := startHist(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	run := e.makeRun(ns, "etl-1", "Running")
	run.Status.Nodes = []v1alpha1.NodeStatus{{ID: "read", Phase: v1alpha1.NodeRunning, Attempt: 2}}
	require.NoError(t, e.c.Status().Update(ctx, run))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1-read-2",
		Labels: map[string]string{names.LabelRunUID: string(run.UID), names.LabelNode: "read", names.LabelAttempt: "2"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: names.NodeContainer, Image: "example.com/read:1"}}}}
	require.NoError(t, e.c.Create(ctx, pod))

	// The live attempt: the pod's log.
	w := e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "fake logs", w.Body.String())
	// Followed: server-sent events.
	w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&follow=1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "text/event-stream", w.Header().Get("Content-Type"))
	require.Equal(t, "event: line\ndata: fake logs\n\nevent: end\ndata: {}\n\n", w.Body.String())

	// An earlier attempt has no pod: the history.
	w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&attempt=1&limit=10", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var page struct {
		Source  string            `json:"source"`
		Attempt int32             `json:"attempt"`
		Lines   []history.LogLine `json:"lines"`
		Next    int64             `json:"next"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
	require.Equal(t, "history", page.Source)
	require.Equal(t, int32(1), page.Attempt)
	require.Len(t, page.Lines, 10)
	require.Equal(t, int64(10), page.Next)
	w = e.do("GET", fmt.Sprintf("/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&attempt=1&after=%d", page.Next), "")
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
	require.Len(t, page.Lines, 15)
	require.Equal(t, "line-11", page.Lines[0].Msg)

	// The pod gone: the history, the latest attempt; follow does not
	// follow it.
	require.NoError(t, e.c.Delete(ctx, pod))
	for _, q := range []string{"?node=read", "?node=read&follow=1"} {
		w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs"+q, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
		require.Equal(t, "history", page.Source)
		require.Equal(t, int32(2), page.Attempt)
		require.Len(t, page.Lines, 25)
	}
	// A client that asks for text (the UI) gets the last lines as text.
	r := e.request("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&tail=3", "")
	r.Header.Set("Accept", "text/plain")
	w = e.serve(r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "line-23\nline-24\nline-25\n", w.Body.String())
	sc := bufio.NewScanner(strings.NewReader(w.Body.String()))
	n := 0
	for sc.Scan() {
		n++
	}
	require.Equal(t, 3, n)
	// A log of many pages: its real last lines.
	e.coord.setLines(12000)
	w = e.serve(r.Clone(r.Context()))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "line-11998\nline-11999\nline-12000\n", w.Body.String())
	e.coord.setLines(25)
	require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&attempt=-1", "").Code)
	for _, route := range []string{"logs", "samples"} {
		w = e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/"+route+"?node=read&attempt=0", "")
		require.Equal(t, http.StatusBadRequest, w.Code, route)
		require.Contains(t, w.Body.String(), "attempts start at 1", route)
	}
	require.Equal(t, http.StatusBadRequest, e.do("GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&after=x", "").Code)
}

func TestSensitiveParamsMaskedInViews(t *testing.T) {
	e := startHist(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	schema := `{"type":"object","properties":{"token":{"type":"string","x-sensitive":true},"day":{"type":"string"}}}`
	p := pipeline(ns, "etl")
	p.Spec.Params = &apiextensionsv1.JSON{Raw: []byte(schema)}
	require.NoError(t, e.c.Create(ctx, p))
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"},
			Params: &apiextensionsv1.JSON{Raw: []byte(`{"token":"s3cret-value-1","day":"2026-12-10"}`)}}}
	require.NoError(t, e.c.Create(ctx, run))
	run.Status.Phase = v1alpha1.RunRunning
	run.Status.Message = "connecting with s3cret-value-1"
	run.Status.Nodes = []v1alpha1.NodeStatus{{ID: "a", Phase: v1alpha1.NodeRunning, Message: "node a: s3cret-value-1"}}
	require.NoError(t, e.c.Status().Update(ctx, run))
	// A Run whose Pipeline cannot be read: its params are left out.
	orphan := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "orphan-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "missing"},
			Params: &apiextensionsv1.JSON{Raw: []byte(`{"token":"s3cret-value-2"}`)}}}
	require.NoError(t, e.c.Create(ctx, orphan))
	// A record of the history whose params were not masked (a builder
	// that missed it): masked again by its own frozen spec.
	r := record("u-h", "etl-0", "cinelabs", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour))
	r.Params = json.RawMessage(`{"token":"s3cret-value-3","day":"2026-12-09"}`)
	r.PipelineSpec = &v1alpha1.PipelineSpec{Params: &apiextensionsv1.JSON{Raw: []byte(schema)}}
	e.side.add(r)

	d := e.run("/api/envs/cinelabs/dev/runs/etl-1")
	require.True(t, d.Live)
	require.JSONEq(t, `{"token":"***","day":"2026-12-10"}`, string(d.Params))
	require.JSONEq(t, `{"token":"***","day":"2026-12-09"}`, string(e.run("/api/envs/cinelabs/dev/runs/etl-0").Params))
	require.Empty(t, e.run("/api/envs/cinelabs/dev/runs/orphan-1").Params)

	for _, path := range []string{"/api/envs/cinelabs/dev/runs/etl-1", "/api/envs/cinelabs/dev/runs/etl-0",
		"/api/envs/cinelabs/dev/runs/orphan-1", "/api/runs", "/api/envs/cinelabs/dev"} {
		w := e.do("GET", path, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), "s3cret-value", path)
	}
}

// TestLiveNodeMessage: a node of a live Run comes with its message, in the
// run's route and in the environment view; once the Run has ended it has
// none, as the history keeps none.
func TestLiveNodeMessage(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	const msg = `waiting for a node (class "gpu"): the autoscaler is adding one`
	set := func(run *v1alpha1.Run, phase v1alpha1.NodePhase) {
		run.Status.Nodes = []v1alpha1.NodeStatus{{ID: "train", Phase: phase, Attempt: 1, Message: msg}, {ID: "save", Phase: v1alpha1.NodePending}}
		require.NoError(t, e.c.Status().Update(t.Context(), run))
	}
	set(e.makeRun(ns, "etl-live", "Running"), v1alpha1.NodeRunning)
	set(e.makeRun(ns, "etl-done", "Failed"), v1alpha1.NodeFailed)
	type nodes []struct {
		ID      string  `json:"id"`
		Phase   string  `json:"phase"`
		Attempt int     `json:"attempt"`
		Message *string `json:"message"`
	}
	check := func(got nodes, live bool, phase string) {
		t.Helper()
		require.Len(t, got, 2)
		require.Equal(t, "train", got[0].ID)
		require.Equal(t, phase, got[0].Phase)
		require.Equal(t, 1, got[0].Attempt)
		require.Nil(t, got[1].Message)
		if !live {
			require.Nil(t, got[0].Message)
			return
		}
		require.NotNil(t, got[0].Message)
		require.Equal(t, msg, *got[0].Message)
	}
	one := func(name string) nodes {
		w := e.do("GET", "/api/envs/cinelabs/dev/runs/"+name, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var v struct {
			Nodes nodes `json:"nodes"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		return v.Nodes
	}
	check(one("etl-live"), true, "running")
	check(one("etl-done"), false, "failed")

	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var v struct {
		Runs []struct {
			Name  string `json:"name"`
			Nodes nodes  `json:"nodes"`
		} `json:"runs"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
	require.Len(t, v.Runs, 2)
	for _, r := range v.Runs {
		if r.Name == "etl-live" {
			check(r.Nodes, true, "Running")
		} else {
			check(r.Nodes, false, "Failed")
		}
	}
}

func TestEnvViewRunsFromHistory(t *testing.T) {
	e := startHist(t)
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	for i := range 60 {
		e.side.add(record(fmt.Sprintf("u%02d", i), fmt.Sprintf("etl-%02d", i), "cinelabs", "dev", "etl",
			history.PhaseSucceeded, e.clock.Add(-time.Duration(60-i)*time.Hour)))
	}
	e.side.add(record("u-other", "imp-1", "cinelabs", "prod", "imp", history.PhaseSucceeded, e.clock))
	live := e.makeRun(ns, "etl-live", "Running")

	w := e.do("GET", "/api/envs/cinelabs/dev", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var v struct {
		Runs []struct {
			UID   string `json:"uid"`
			Name  string `json:"name"`
			Phase string `json:"phase"`
			Live  bool   `json:"live"`
			Nodes []struct {
				Phase string `json:"phase"`
			} `json:"nodes"`
		} `json:"runs"`
		RunsDegraded bool `json:"runsDegraded"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
	require.Len(t, v.Runs, maxRuns)
	require.Equal(t, "etl-live", v.Runs[0].Name)
	require.Equal(t, string(live.UID), v.Runs[0].UID)
	require.True(t, v.Runs[0].Live)
	require.Equal(t, "etl-59", v.Runs[1].Name)
	require.Equal(t, "Succeeded", v.Runs[1].Phase, "phases as Kubernetes writes them")
	require.Equal(t, "Succeeded", v.Runs[1].Nodes[0].Phase)
	require.Equal(t, "etl-11", v.Runs[maxRuns-1].Name)
	require.False(t, v.RunsDegraded)

	e.side.setDown(true)
	require.NoError(t, json.Unmarshal(e.do("GET", "/api/envs/cinelabs/dev", "").Body.Bytes(), &v))
	require.True(t, v.RunsDegraded)
	require.Len(t, v.Runs, 1)
	require.Equal(t, "etl-live", v.Runs[0].Name)
}

// request is a request as do sends it; serve sends it.
func (e *env) request(method, path, body string) *http.Request {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", "Bearer "+testToken)
	return r
}

func (e *env) serve(r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	return w
}

// TestParallelNodeDefaultAttempt: a read of a parallel node's logs or
// samples that names a slot and no attempt takes the slot's attempt: from
// the live Run's slot status, else the highest attempt folder in the
// history holding that slot (NodeStatus.Attempt is 0 for a parallel node).
func TestParallelNodeDefaultAttempt(t *testing.T) {
	e := startHist(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	attemptOf := func(path string) int32 {
		t.Helper()
		w := e.do("GET", path, "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var page struct {
			Attempt int32 `json:"attempt"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
		return page.Attempt
	}

	// Live: the slot's own attempt.
	run := e.makeRun(ns, "etl-1", "Running")
	run.Status.Nodes = []v1alpha1.NodeStatus{{ID: "work", Phase: v1alpha1.NodeRunning,
		Slots: []v1alpha1.SlotStatus{{Slot: 0, Attempt: 3}, {Slot: 1, Attempt: 5}}}}
	require.NoError(t, e.c.Status().Update(ctx, run))
	require.Equal(t, int32(5), attemptOf("/api/envs/cinelabs/dev/runs/etl-1/logs?node=work&slot=1&limit=10"))
	require.Equal(t, int32(3), attemptOf("/api/envs/cinelabs/dev/runs/etl-1/samples?node=work&slot=0"))

	// Ended, its Run gone: the highest attempt folder of the slot, listed
	// a key a page so that the rest of each folder is skipped.
	rec := record("u9", "etl-9", "gone", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour))
	rec.Nodes = append(rec.Nodes, history.NodeRecord{ID: "work", Phase: history.PhaseSucceeded})
	e.side.add(rec)
	e.coord.setFolders("work", "000001/0", "000001/1", "000002/1", "000003/0")
	e.coord.setListPage(1)
	before := len(e.coord.requests())
	require.Equal(t, int32(2), attemptOf("/api/envs/gone/dev/runs/etl-9/logs?node=work&slot=1&limit=10"))
	lists := 0
	for _, r := range e.coord.requests()[before:] {
		if strings.Contains(r, "/history/list?") {
			lists++
			require.Contains(t, r, "prefix=history%2Flogs%2Fgone-dev%2Fu9%2Fwork%2F")
		}
	}
	require.LessOrEqual(t, lists, 5, "one page per folder")
	require.Equal(t, int32(3), attemptOf("/api/envs/gone/dev/runs/etl-9/logs?node=work&slot=0&limit=10"))
	require.Equal(t, int32(3), attemptOf("/api/envs/gone/dev/runs/etl-9/samples?node=work&slot=0"))
	require.Equal(t, int32(0), attemptOf("/api/envs/gone/dev/runs/etl-9/logs?node=work&slot=7&limit=10"), "no such slot")
}

// TestHistoryTextReadsFromTheTail: the last lines of a long log in the
// history, as text, are read from just before the tail (the attempt's
// folder listed first), in one page; a merged object counts by its last
// line; a log whose folder tells nothing is read from the start, at most
// maxTextPages pages, under a note.
func TestHistoryTextReadsFromTheTail(t *testing.T) {
	e := startHist(t)
	e.side.add(record("u1", "etl-1", "gone", "dev", "etl", history.PhaseSucceeded, e.clock.Add(-time.Hour)))
	text := func(tail int) (string, []string) {
		t.Helper()
		before := len(e.coord.requests())
		r := e.request("GET", fmt.Sprintf("/api/envs/gone/dev/runs/etl-1/logs?node=write&tail=%d", tail), "")
		r.Header.Set("Accept", "text/plain")
		w := e.serve(r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var reads []string
		for _, q := range e.coord.requests()[before:] {
			if strings.Contains(q, "/history/logs/") {
				reads = append(reads, q)
			}
		}
		return w.Body.String(), reads
	}
	e.coord.setLines(12000)
	for _, merged := range []bool{false, true} {
		e.coord.setMerged(merged)
		body, reads := text(3)
		require.Equal(t, "line-11998\nline-11999\nline-12000\n", body, "merged %v", merged)
		require.Len(t, reads, 1, "merged %v", merged)
		body, reads = text(500)
		lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
		require.Len(t, lines, 500)
		require.Equal(t, "line-11501", lines[0])
		require.Len(t, reads, 1)
	}
	e.coord.setMerged(false)

	e.coord.setLines(25000)
	e.coord.setUnlisted(true)
	body, reads := text(2)
	require.Len(t, reads, maxTextPages)
	require.Equal(t, fmt.Sprintf("[history: only %d pages of the log of attempt 2 were read; it goes on past line 20000: read it with after=20000]\nline-19999\nline-20000\n", maxTextPages), body)
}
