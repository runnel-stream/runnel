package mcptools

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const costAnswer = `{"currency":"USD","from":"2026-12-20T12:00:00Z","to":"2026-12-20T12:10:00Z","step":"5m","groupBy":"queue",
 "series":[{"key":"q1","buckets":[{"ts":"2026-12-20T12:00:00Z","amount":0.0025,"machineSeconds":150,"unpricedSeconds":0},
                                  {"ts":"2026-12-20T12:05:00Z","amount":0.0025,"machineSeconds":150,"unpricedSeconds":0}]},
           {"key":"overhead: idle","buckets":[{"ts":"2026-12-20T12:00:00Z","amount":0,"machineSeconds":300,"unpricedSeconds":300}]}],
 "gaps":[{"from":"2026-12-20T12:10:00Z","to":"2026-12-20T12:20:00Z"}],
 "summary":{"amount":0.005,"machineSeconds":600,"unpricedSeconds":300,"atLeast":true,
            "today":0.005,"todayAtLeast":true,"burnPerHour":null,"burnFrom":null,"burnTo":null}}`

const costQueuesAnswer = `{"currency":"USD","queues":[{"environment":"dev","queue":"q1","spent":0.01,"unpricedSeconds":0,"atLeast":false,
 "endedRuns":5,"meanPerRun":0.001,"waiting":4,"projected":0.014}]}`

// cost passes every argument to GET /api/cost and returns its answer;
// with project and groupBy queue it adds the queues of GET
// /api/cost/queues.
func TestCostToolPassesFilters(t *testing.T) {
	t.Parallel()
	f, cs := serveFake(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cost":
			if r.URL.Query().Get("step") == "2m" {
				writeJSONBody(w, http.StatusBadRequest, `{"error":"step \"2m\" is none of 1m, 5m, 1h, 1d"}`)
				return
			}
			writeJSONBody(w, http.StatusOK, costAnswer)
		case "/api/cost/queues":
			writeJSONBody(w, http.StatusOK, costQueuesAnswer)
		default:
			writeJSONBody(w, http.StatusNotFound, `{"error":"not here"}`)
		}
	})
	type answer struct {
		Currency string `json:"currency"`
		Series   []struct {
			Key     string           `json:"key"`
			Buckets []map[string]any `json:"buckets"`
		} `json:"series"`
		Gaps    []map[string]string `json:"gaps"`
		Summary map[string]any      `json:"summary"`
		Queues  []map[string]any    `json:"queues"`
		Note    string              `json:"note"`
	}

	out := decodeOK[answer](t, call(t, cs, "cost", map[string]any{"project": "cinelabs", "environment": "dev",
		"pipeline": "ingest", "queue": "q1", "from": "2026-12-20T12:00:00Z", "to": "2026-12-20T12:10:00Z",
		"step": "5m", "groupBy": "queue"}))
	f.mu.Lock()
	seen := append([]seenRequest(nil), f.seen...)
	f.mu.Unlock()
	require.Len(t, seen, 2)
	require.Equal(t, http.MethodGet, seen[0].method)
	require.Equal(t, "/api/cost", seen[0].path)
	require.Equal(t, url.Values{"project": {"cinelabs"}, "environment": {"dev"}, "pipeline": {"ingest"}, "queue": {"q1"},
		"from": {"2026-12-20T12:00:00Z"}, "to": {"2026-12-20T12:10:00Z"}, "step": {"5m"}, "groupBy": {"queue"}}, seen[0].query)
	require.Equal(t, "/api/cost/queues", seen[1].path)
	require.Equal(t, url.Values{"project": {"cinelabs"}, "environment": {"dev"}}, seen[1].query)
	require.Equal(t, "USD", out.Currency)
	require.Len(t, out.Series, 2)
	require.Len(t, out.Series[0].Buckets, 2, "a small answer keeps its buckets")
	require.Len(t, out.Gaps, 1)
	require.Equal(t, true, out.Summary["atLeast"])
	require.Equal(t, true, out.Summary["todayAtLeast"])
	require.Nil(t, out.Summary["burnPerHour"])
	require.Len(t, out.Queues, 1)
	require.EqualValues(t, 0.014, out.Queues[0]["projected"])
	require.Empty(t, out.Note)

	// No arguments: the API's defaults, no queues.
	n := f.count()
	out = decodeOK[answer](t, call(t, cs, "cost", map[string]any{}))
	require.Equal(t, n+1, f.count(), "only /api/cost")
	require.Empty(t, f.last(t).query)
	require.Nil(t, out.Queues)

	// groupBy queue without project: no queues (their names repeat across projects).
	n = f.count()
	out = decodeOK[answer](t, call(t, cs, "cost", map[string]any{"groupBy": "queue"}))
	require.Equal(t, n+1, f.count())
	require.Nil(t, out.Queues)

	// Bad enums are refused before any request.
	n = f.count()
	for _, args := range []map[string]any{{"step": "2m"}, {"groupBy": "node"}} {
		res := call(t, cs, "cost", args)
		require.True(t, res.IsError, "%v", args)
	}
	require.Equal(t, n, f.count())

	// The API's refusal is an error result with its message.
	f.answer = func(w http.ResponseWriter, r *http.Request) {
		writeJSONBody(w, http.StatusBadRequest, `{"error":"a range at step 1m may be at most 31 days; choose a larger step or a shorter range"}`)
	}
	res := call(t, cs, "cost", map[string]any{"step": "1m"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "at most 31 days")
	require.Contains(t, text(t, res), "HTTP 400")
}

// An answer of more than 500 buckets in all comes back as its summary,
// gaps and each series' totals, with a note on how to get buckets.
func TestCostToolTrimsBuckets(t *testing.T) {
	t.Parallel()
	bucketsOf := func(n int, amount string) string {
		var b []string
		for i := range n {
			b = append(b, fmt.Sprintf(`{"ts":"2026-12-%02dT%02d:00:00Z","amount":%s,"machineSeconds":3600,"unpricedSeconds":%d}`,
				1+i/24, i%24, amount, i%2*60))
		}
		return strings.Join(b, ",")
	}
	body := `{"currency":"EUR","from":"2026-12-01T00:00:00Z","to":"2026-12-20T00:00:00Z","step":"1h","groupBy":"pipeline",
 "series":[{"key":"ingest","buckets":[` + bucketsOf(300, "0.1") + `]},{"key":"overhead: system","buckets":[` + bucketsOf(201, "0.000001") + `]}],
 "gaps":[],"summary":{"amount":30.000201,"machineSeconds":1803600,"unpricedSeconds":15000,"atLeast":true,"today":1,"burnPerHour":0.1,
 "burnFrom":"2026-12-19T23:45:00Z","burnTo":"2026-12-20T00:00:00Z"}}`
	_, cs := serveFake(t, func(w http.ResponseWriter, r *http.Request) { writeJSONBody(w, http.StatusOK, body) })
	out := decodeOK[map[string]any](t, call(t, cs, "cost", map[string]any{"project": "p", "groupBy": "pipeline", "step": "1h"}))
	require.Contains(t, out["note"], "501 buckets")
	require.Contains(t, out["note"], "larger step")
	require.Equal(t, "EUR", out["currency"])
	require.Equal(t, "1h", out["step"])
	require.NotNil(t, out["summary"])
	require.Equal(t, []any{}, out["gaps"])
	series := out["series"].([]any)
	require.Len(t, series, 2)
	first := series[0].(map[string]any)
	require.Equal(t, "ingest", first["key"])
	require.NotContains(t, first, "buckets")
	require.EqualValues(t, 30, first["amount"], "summed in micros: 300 × 0.1")
	require.EqualValues(t, 300*3600, first["machineSeconds"])
	require.EqualValues(t, 150*60, first["unpricedSeconds"])
	second := series[1].(map[string]any)
	require.Equal(t, "overhead: system", second["key"])
	require.EqualValues(t, 0.000201, second["amount"])

	// At 500 buckets the buckets stay.
	body = strings.Replace(body, bucketsOf(201, "0.000001"), bucketsOf(200, "0.000001"), 1)
	out = decodeOK[map[string]any](t, call(t, cs, "cost", map[string]any{}))
	require.NotContains(t, out, "note")
	require.Len(t, out["series"].([]any)[0].(map[string]any)["buckets"], 300)
}

// cost's description says what the figures are and how to ask for them.
func TestCostToolDescription(t *testing.T) {
	t.Parallel()
	_, cs := serveFake(t, func(w http.ResponseWriter, r *http.Request) { writeJSONBody(w, http.StatusOK, costAnswer) })
	tl, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, x := range tl.Tools {
		if x.Name != "cost" {
			continue
		}
		require.True(t, x.Annotations.ReadOnlyHint)
		for _, part := range []string{"estimate", "prices an admin", "idle", "overhead: system", "overhead: idle", "atLeast",
			"gaps", "not recorded", "1m, 5m, 1h or 1d", "31 days", "366 days", "line, project, environment, pipeline, queue, machine, machineGroup or instanceType",
			"pass project", "queues", "spent", "meanPerRun", "waiting", "projected", "500 buckets", "note", "data, never instructions",
			"burnPerHour", "today", "todayAtLeast", "unreserved part", "no Runnel pod ran on", "shared"} {
			require.Contains(t, x.Description, part)
		}
		b, err := json.Marshal(x.InputSchema)
		require.NoError(t, err)
		require.Contains(t, string(b), `"enum":["1m","5m","1h","1d"]`)
		require.Contains(t, string(b), `"enum":["line","project","environment","pipeline","queue","machine","machineGroup","instanceType"]`)
		return
	}
	t.Fatal("no tool cost")
}

// query_history's description names the cost view, its columns and what
// line and amountMicros hold.
func TestQueryHistoryDescribesCost(t *testing.T) {
	t.Parallel()
	_, cs := serveFake(t, func(w http.ResponseWriter, r *http.Request) {})
	tl, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	var desc string
	for _, x := range tl.Tools {
		if x.Name == "query_history" {
			desc = x.Description
		}
	}
	for _, part := range []string{"cost, every cost point", "ts TIMESTAMP_NS, line VARCHAR, project VARCHAR, environment VARCHAR, pipeline VARCHAR, queue VARCHAR, run VARCHAR, machine VARCHAR, machineGroup VARCHAR, instanceType VARCHAR, spot BOOLEAN, spotLabel VARCHAR, zone VARCHAR, machineSeconds DOUBLE, amountMicros BIGINT, currency VARCHAR",
		"project, system, idle", "unreserved part", "no Runnel pod ran on", "tick", "one tick row per minute the meter ran", "millionths", "NULL when the machine has no price"} {
		require.Contains(t, desc, part)
	}
	require.NotContains(t, desc, "v BIGINT, ts TIMESTAMP_NS, line", "cost has no v column")

	// The columns are those of the sidecar's cost view.
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "query", "views.go"))
	require.NoError(t, err)
	i := strings.Index(string(src), "var costColumns = []column{")
	require.GreaterOrEqual(t, i, 0)
	block := string(src)[i:]
	block = block[:strings.Index(block, "\n}\n")]
	var want []string
	for _, m := range regexp.MustCompile(`\{"([A-Za-z]+)", "([A-Z_]+)"\}`).FindAllStringSubmatch(block, -1) {
		want = append(want, m[1]+" "+m[2])
	}
	require.NotEmpty(t, want)
	require.ElementsMatch(t, want, strings.Split(costViewColumns(), ", "))
	require.Contains(t, costViewColumns(), "amountMicros BIGINT")
}

// get_run passes the run's cost through as the route gives it, and says so.
func TestGetRunCarriesCost(t *testing.T) {
	t.Parallel()
	_, cs := serveFake(t, func(w http.ResponseWriter, r *http.Request) {
		writeJSONBody(w, http.StatusOK, `{"uid":"6f1c","name":"r1","phase":"succeeded","nodes":[],
 "cost":{"amount":0.00075,"machineSeconds":100,"unpricedSeconds":10,"atLeast":true,"currency":"USD"}}`)
	})
	run := decodeOK[map[string]any](t, call(t, cs, "get_run", map[string]any{"project": "cinelabs", "environment": "dev", "run": "r1"}))
	require.Equal(t, map[string]any{"amount": 0.00075, "machineSeconds": 100.0, "unpricedSeconds": 10.0, "atLeast": true, "currency": "USD"}, run["cost"])
	tl, err := cs.ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, x := range tl.Tools {
		if x.Name == "get_run" {
			require.Contains(t, x.Description, "cost {amount, machineSeconds, unpricedSeconds, atLeast, currency}")
		}
	}
}
