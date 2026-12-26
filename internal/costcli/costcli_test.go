package costcli

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/local/localtest"
)

// console is a fake console API: it records each request and answers
// with answer.
type console struct {
	mu     sync.Mutex
	reqs   []*http.Request
	answer func(w http.ResponseWriter, r *http.Request)
}

func newConsole(t *testing.T, answer func(w http.ResponseWriter, r *http.Request)) (*console, connectFunc) {
	t.Helper()
	c := &console{answer: answer}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.reqs = append(c.reqs, r.Clone(context.Background()))
		c.mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		c.answer(w, r)
	}))
	t.Cleanup(srv.Close)
	return c, func(context.Context, *options, io.Writer) (*Client, func(), error) {
		return &Client{Base: srv.URL, Token: "tok", HTTP: srv.Client()}, func() {}, nil
	}
}

func (c *console) last(t *testing.T) *http.Request {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.reqs)
	return c.reqs[len(c.reqs)-1]
}

func (c *console) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.reqs)
}

func jsonAnswer(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}

// now is the clock of every test.
var now = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func runCLI(t *testing.T, conn connectFunc, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := exitCode(run(t.Context(), args, conn, func() time.Time { return now }, &stdout, &stderr), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

const pipelineAnswer = `{"currency":"USD","from":"2026-12-19T12:00:00Z","to":"2026-12-20T12:00:00Z","step":"1h","groupBy":"pipeline",
 "series":[
  {"key":"ingest","buckets":[{"ts":"2026-12-20T10:00:00Z","amount":1.5,"machineSeconds":3600,"unpricedSeconds":0},
                             {"ts":"2026-12-20T11:00:00Z","amount":10.85,"machineSeconds":3600,"unpricedSeconds":0}]},
  {"key":"overhead: idle","buckets":[{"ts":"2026-12-20T11:00:00Z","amount":0.0025,"machineSeconds":1800,"unpricedSeconds":1080}]}],
 "gaps":[],
 "summary":{"amount":12.3525,"machineSeconds":9000,"unpricedSeconds":1080,"atLeast":false,"today":12.3525,
            "burnPerHour":0.048,"burnFrom":"2026-12-20T11:45:00Z","burnTo":"2026-12-20T12:00:00Z"}}`

// runnel cost asks GET /api/cost for the range and grouping and prints one
// row per key and the total.
func TestCostCLITable(t *testing.T) {
	t.Parallel()
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/cost" {
			jsonAnswer(w, http.StatusNotFound, `{"error":"not here"}`)
			return
		}
		jsonAnswer(w, http.StatusOK, pipelineAnswer)
	})
	code, out, errOut := runCLI(t, conn, "--project", "cinelabs", "--environment", "dev", "--by", "pipeline")
	require.Equal(t, exitOK, code, errOut)
	r := c.last(t)
	require.Equal(t, http.MethodGet, r.Method)
	require.Equal(t, url.Values{"project": {"cinelabs"}, "environment": {"dev"}, "groupBy": {"pipeline"},
		"from": {"2026-12-19T12:00:00Z"}, "to": {"2026-12-20T12:00:00Z"}, "step": {"1h"}}, r.URL.Query())
	require.Equal(t, ""+
		"KEY             AMOUNT      MACHINE-HOURS  UNPRICED-HOURS\n"+
		"ingest          12.35 USD   2.0            0.0\n"+
		"overhead: idle  0.0025 USD  0.5            0.3\n"+
		"total 12.35 USD  burn 0.0480/h (estimate)\n", out)

	// JSON: the API's answer as it came.
	code, out, _ = runCLI(t, conn, "--project", "cinelabs", "-o", "json")
	require.Equal(t, exitOK, code)
	require.Equal(t, pipelineAnswer+"\n", out)
	require.Equal(t, url.Values{"project": {"cinelabs"}, "from": {"2026-12-19T12:00:00Z"}, "to": {"2026-12-20T12:00:00Z"},
		"step": {"1h"}}, c.last(t).URL.Query(), "no --by: the API's default grouping")

	// The console's refusal: its message, exit 1.
	c.answer = func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, http.StatusServiceUnavailable, `{"error":"the run history is not configured"}`)
	}
	code, _, errOut = runCLI(t, conn)
	require.Equal(t, exitFailed, code)
	require.Contains(t, errOut, "the run history is not configured (HTTP 503)")
}

// With unpriced time the total reads "at least"; with no burn rate,
// "burn -"; minutes not recorded get a line of their own.
func TestCostCLIAtLeast(t *testing.T) {
	t.Parallel()
	_, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, http.StatusOK, `{"currency":"EUR","from":"2026-12-20T06:00:00Z","to":"2026-12-20T12:00:00Z","step":"5m","groupBy":"line",
 "series":[{"key":"project","buckets":[{"ts":"2026-12-20T11:00:00Z","amount":0.5,"machineSeconds":7200,"unpricedSeconds":3600}]}],
 "gaps":[{"from":"2026-12-20T10:00:00Z","to":"2026-12-20T10:10:00Z"},{"from":"2026-12-20T11:00:00Z","to":"2026-12-20T11:05:00Z"}],
 "summary":{"amount":0.5,"machineSeconds":7200,"unpricedSeconds":3600,"atLeast":true,"today":0.5,
            "burnPerHour":null,"burnFrom":null,"burnTo":null}}`)
	})
	code, out, errOut := runCLI(t, conn, "--since", "6h")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, ""+
		"KEY      AMOUNT      MACHINE-HOURS  UNPRICED-HOURS\n"+
		"project  0.5000 EUR  2.0            1.0\n"+
		"total at least 0.5000 EUR  burn - (estimate)\n"+
		"not recorded: 15 minutes\n", out)
}

// The step follows the range: up to 6 hours 5m, up to 7 days 1h, else 1d.
func TestCostCLIStep(t *testing.T) {
	t.Parallel()
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, http.StatusOK, `{"currency":"","series":[],"gaps":[],"summary":{"amount":0,"atLeast":false,"burnPerHour":null}}`)
	})
	for since, want := range map[string][2]string{
		"30m":  {"5m", "2026-12-20T11:30:00Z"},
		"6h":   {"5m", "2026-12-20T06:00:00Z"},
		"6h1m": {"1h", "2026-12-20T05:59:00Z"},
		"168h": {"1h", "2026-12-13T12:00:00Z"},
		"169h": {"1d", "2026-12-13T11:00:00Z"},
		"720h": {"1d", "2026-11-20T12:00:00Z"},
	} {
		code, out, errOut := runCLI(t, conn, "--since", since)
		require.Equal(t, exitOK, code, errOut)
		q := c.last(t).URL.Query()
		require.Equal(t, want[0], q.Get("step"), since)
		require.Equal(t, want[1], q.Get("from"), since)
		require.Equal(t, "2026-12-20T12:00:00Z", q.Get("to"), since)
		require.Equal(t, "KEY  AMOUNT  MACHINE-HOURS  UNPRICED-HOURS\ntotal 0.0000  burn - (estimate)\n", out, since)
	}
}

// Usage errors are decided before any request: grouping by environment,
// pipeline or queue needs --project, as their names repeat across
// projects.
func TestCostCLIUsage(t *testing.T) {
	t.Parallel()
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) { jsonAnswer(w, http.StatusOK, pipelineAnswer) })
	for _, by := range []string{"environment", "pipeline", "queue"} {
		code, _, errOut := runCLI(t, conn, "--by", by)
		require.Equal(t, exitUsage, code, by)
		require.Contains(t, errOut, "--by "+by+" needs --project", by)
	}
	for _, args := range [][]string{
		{"--by", "node"},
		{"--since", "2d"},
		{"--since", "0s"},
		{"--since", "-1h"},
		{"--since", "8785h"},
		{"-o", "yaml"},
		{"extra"},
	} {
		code, _, errOut := runCLI(t, conn, args...)
		require.Equal(t, exitUsage, code, "%v: %s", args, errOut)
		require.Contains(t, errOut, "Run 'runnel cost --help'", args)
	}
	require.Zero(t, c.count())

	// Help prints the usage and the flags.
	code, out, _ := runCLI(t, conn, "--help")
	require.Equal(t, exitOK, code)
	for _, part := range []string{"runnel cost", "--by", "--since", "--project", "--environment", "estimate", "-output"} {
		require.Contains(t, out, part)
	}
	for _, by := range []string{"project", "environment", "pipeline", "queue", "machine", "machineGroup", "instanceType", "line"} {
		code, _, errOut := runCLI(t, conn, "--project", "p", "--by", by)
		require.Equal(t, exitOK, code, "%s: %s", by, errOut)
	}
}

func TestLocalFlag(t *testing.T) {
	localtest.CheckFlags(t, func(flags ...string) (int, string) {
		var out bytes.Buffer
		code := Main(t.Context(), flags, &out, &out)
		return code, out.String()
	})
}
