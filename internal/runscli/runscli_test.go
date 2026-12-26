package runscli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"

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

func runCLI(t *testing.T, conn connectFunc, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := exitCode(run(t.Context(), args, conn, &stdout, &stderr), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

const runsPage = `{"runs":[
 {"uid":"u2","name":"ingest-1765360800","project":"cinelabs","environment":"dev","pipeline":"ingest","phase":"running",
  "startedBy":{"via":"queue","queue":"videos"},"createdAt":"2026-12-10T10:00:00Z","startedAt":"2026-12-10T10:00:05Z","nodes":3,"nodesDone":1,"live":true},
 {"uid":"u1","name":"ingest-1765357200","project":"cinelabs","environment":"dev","pipeline":"ingest","phase":"failed",
  "startedBy":{"via":"mcp"},"createdAt":"2026-12-10T09:00:00Z","startedAt":"2026-12-10T09:00:02Z","endedAt":"2026-12-10T09:02:17Z","nodes":3,"nodesDone":2}
],"next":"CUR2","degraded":true}`

// runnel runs list passes its filters to GET /api/runs and prints a table,
// the next page's cursor and the degraded warning on stderr.
func TestCLIRunsList(t *testing.T) {
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/runs" {
			jsonAnswer(w, http.StatusNotFound, `{"error":"not here"}`)
			return
		}
		if r.URL.Query().Get("pipeline") == "broken" {
			jsonAnswer(w, http.StatusBadRequest, `{"error":"pipeline \"broken\" refused"}`)
			return
		}
		jsonAnswer(w, http.StatusOK, runsPage)
	})
	code, out, errOut := runCLI(t, conn, "list", "--project", "cinelabs", "--env", "dev", "--pipeline", "ingest",
		"--phase", "running", "--phase", "failed", "--label", "team=a", "--label", "urgent", "--started-by", "queue",
		"--search", "ingest", "--from", "2026-12-01T00:00:00Z", "--to", "2026-12-11T00:00:00Z", "--limit", "2", "--cursor", "CUR1")
	require.Equal(t, exitOK, code, errOut)
	r := c.last(t)
	require.Equal(t, http.MethodGet, r.Method)
	require.Equal(t, url.Values{"project": {"cinelabs"}, "env": {"dev"}, "pipeline": {"ingest"}, "phase": {"running,failed"},
		"label": {"team=a", "urgent"}, "startedBy": {"queue"}, "q": {"ingest"}, "from": {"2026-12-01T00:00:00Z"},
		"to": {"2026-12-11T00:00:00Z"}, "limit": {"2"}, "cursor": {"CUR1"}}, r.URL.Query())
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	require.Len(t, lines, 3, out)
	for _, h := range []string{"NAME", "PROJECT", "ENV", "PIPELINE", "PHASE", "STARTED BY", "CREATED", "DURATION", "NODES"} {
		require.Contains(t, lines[0], h)
	}
	require.Regexp(t, `^ingest-1765360800\s+cinelabs\s+dev\s+ingest\s+running \(live\)\s+queue videos\s+2026-12-10T10:00:00Z\s+\S+\s+1/3$`, lines[1])
	require.Regexp(t, `^ingest-1765357200\s+cinelabs\s+dev\s+ingest\s+failed\s+mcp\s+2026-12-10T09:00:00Z\s+2m15s\s+2/3$`, lines[2])
	require.Contains(t, errOut, "--cursor CUR2")
	require.Contains(t, errOut, "the run history could not be read")

	// JSON: the page as the console gave it.
	code, out, _ = runCLI(t, conn, "list", "-o", "json")
	require.Equal(t, exitOK, code)
	require.Equal(t, url.Values{}, c.last(t).URL.Query())
	var page struct {
		Runs []map[string]any `json:"runs"`
		Next string           `json:"next"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &page))
	require.Len(t, page.Runs, 2)
	require.Equal(t, "CUR2", page.Next)

	// Usage errors: decided before any request.
	n := c.count()
	for _, args := range [][]string{
		{"list", "--from", "yesterday"},
		{"list", "--limit", "0"},
		{"list", "--output", "yaml"},
		{"list", "extra"},
		{"nosuch"},
	} {
		code, _, errOut := runCLI(t, conn, args...)
		require.Equal(t, exitUsage, code, "%v: %s", args, errOut)
	}
	require.Equal(t, n, c.count())

	// The console's refusal: its message, exit 1.
	code, _, errOut = runCLI(t, conn, "list", "--pipeline", "broken")
	require.Equal(t, exitFailed, code)
	require.Contains(t, errOut, `pipeline "broken" refused`)
	require.Contains(t, errOut, "HTTP 400")
}

// runnel runs get prints the run and its nodes; -o json the record.
func TestCLIRunsGet(t *testing.T) {
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		jsonAnswer(w, http.StatusOK, `{"uid":"u1","name":"ingest-1","namespace":"cinelabs-dev","project":"cinelabs","environment":"dev",
 "pipeline":"ingest","phase":"failed","message":"node fetch failed","failureClass":"oom","failedNode":"fetch","startedBy":{"via":"cli"},
 "createdAt":"2026-12-10T09:00:00Z","startedAt":"2026-12-10T09:00:02Z","endedAt":"2026-12-10T09:02:17Z",
 "nodes":[{"id":"fetch","phase":"failed","attempt":3,"restarts":3,"lastFailure":{"attempt":3,"exitCode":137,"reason":"OOMKilled","message":"killed"},
  "ports":[{"name":"output","bytes":2048}],"metrics":{"rows":20812}}],"final":true,"bytes":2048,"live":false}`)
	})
	code, out, errOut := runCLI(t, conn, "get", "ingest-1", "--project", "cinelabs", "--env", "dev")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "/api/envs/cinelabs/dev/runs/ingest-1", c.last(t).URL.EscapedPath())
	for _, want := range []string{"ingest-1", "u1", "failed", "node fetch failed", "oom", "fetch", "cli", "2m15s",
		"OOMKilled", "137", "rows=20812", "2.0 KiB"} {
		require.Contains(t, out, want)
	}
	code, out, _ = runCLI(t, conn, "get", "--project", "cinelabs", "--env", "dev", "-o", "json", "u1")
	require.Equal(t, exitOK, code)
	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &rec))
	require.Equal(t, "oom", rec["failureClass"])

	code, _, errOut = runCLI(t, conn, "get", "ingest-1")
	require.Equal(t, exitUsage, code)
	require.Contains(t, errOut, "--project")
}

// runnel runs logs: the last lines as text; --after and --limit a page of
// the history; --all every page.
func TestCLIRunsLogs(t *testing.T) {
	const total = 2500
	c, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !q.Has("after") && !q.Has("limit") {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = io.WriteString(w, "line 2499\nline 2500\n")
			return
		}
		after, _ := strconv.Atoi(q.Get("after"))
		limit, _ := strconv.Atoi(q.Get("limit"))
		type line struct {
			Seq int    `json:"seq"`
			Msg string `json:"msg"`
		}
		lines := []line{}
		for s := after + 1; s <= total && len(lines) < limit; s++ {
			lines = append(lines, line{s, fmt.Sprintf("line %d", s)})
		}
		next := after
		if len(lines) > 0 {
			next = lines[len(lines)-1].Seq
		}
		b, _ := json.Marshal(map[string]any{"source": "history", "attempt": 0, "lines": lines, "next": next})
		jsonAnswer(w, http.StatusOK, string(b))
	})
	base := []string{"logs", "ingest-1", "--project", "cinelabs", "--env", "dev", "--node", "fetch"}

	code, out, errOut := runCLI(t, conn, append(base, "--tail", "2", "--attempt", "0")...)
	require.Equal(t, exitOK, code, errOut)
	r := c.last(t)
	require.Equal(t, "/api/envs/cinelabs/dev/runs/ingest-1/logs", r.URL.Path)
	require.Equal(t, url.Values{"node": {"fetch"}, "tail": {"2"}, "attempt": {"0"}}, r.URL.Query())
	require.Equal(t, "text/plain", r.Header.Get("Accept"))
	require.Equal(t, "line 2499\nline 2500\n", out)

	code, out, errOut = runCLI(t, conn, append(base, "--after", "10", "--limit", "3")...)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "line 11\nline 12\nline 13\n", out)
	require.Contains(t, errOut, "--after 13")

	n := c.count()
	code, out, errOut = runCLI(t, conn, append(base, "--all")...)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, 3, c.count()-n, "pages of 1000")
	require.Equal(t, total, strings.Count(out, "\n"))
	require.True(t, strings.HasPrefix(out, "line 1\nline 2\n"))
	require.True(t, strings.HasSuffix(out, "line 2500\n"))

	code, _, errOut = runCLI(t, conn, "logs", "ingest-1", "--project", "cinelabs", "--env", "dev")
	require.Equal(t, exitUsage, code)
	require.Contains(t, errOut, "--node")
	code, _, _ = runCLI(t, conn, append(base, "--all", "--tail", "5")...)
	require.Equal(t, exitUsage, code)
}

// Control characters a pipeline or a person wrote (newlines, tabs, ESC
// and the other C0 and C1 characters) never reach the terminal from a
// table: a run's message cannot break a row or recolour the screen.
func TestCLIRunsControlCharacters(t *testing.T) {
	_, conn := newConsole(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/runs" {
			jsonAnswer(w, http.StatusOK, `{"runs":[{"uid":"u1","name":"a\u001b[2Jb","project":"p","environment":"e",
 "pipeline":"x\ny","phase":"failed","startedBy":{"via":"cli\tz"},"createdAt":"2026-12-10T09:00:00Z","nodes":1,"nodesDone":1}],"next":""}`)
			return
		}
		jsonAnswer(w, http.StatusOK, `{"uid":"u1","name":"r","project":"p","environment":"e","pipeline":"x","phase":"failed",
 "message":"line one\nline two\u001b[31m red\u009b1m\u0007\r","summary":"s\u0000t","startedBy":{"via":"cli"},
 "nodes":[{"id":"n\u001b]0;title\u0007","phase":"failed","attempt":0,"restarts":0,
  "lastFailure":{"attempt":0,"exitCode":1,"reason":"Error","message":"boom\n\u001b[1A"}}]}`)
	})
	check := func(out string) {
		t.Helper()
		require.NotContains(t, out, "\x1b")
		require.NotContains(t, out, "\u009b")
		require.NotContains(t, out, "\x07")
		require.NotContains(t, out, "\x00")
		require.NotContains(t, out, "\r")
	}
	code, out, errOut := runCLI(t, conn, "list")
	require.Equal(t, exitOK, code, errOut)
	check(out)
	require.Len(t, strings.Split(strings.TrimRight(out, "\n"), "\n"), 2, "one header, one row:\n%s", out)
	require.Contains(t, out, "x y")

	code, out, errOut = runCLI(t, conn, "get", "r", "--project", "p", "--env", "e")
	require.Equal(t, exitOK, code, errOut)
	check(out)
	require.Contains(t, out, "line one line two")
	for _, l := range strings.Split(out, "\n") {
		require.NotEqual(t, "line two", strings.TrimSpace(l), "the message broke its row")
	}
}

func TestClean(t *testing.T) {
	require.Equal(t, "a b c�[0m�d", clean("a\nb\tc\x1b[0m\u0085d"))
	require.Equal(t, "plain ünïcode", clean("plain ünïcode"))
}

// A run a Schedule started prints as cron and the Schedule's name; the
// --started-by help lists cron.
func TestStartedByCron(t *testing.T) {
	var row runRow
	require.NoError(t, json.Unmarshal([]byte(`{"name":"etl","startedBy":{"via":"cron","schedule":"nightly"}}`), &row))
	require.Equal(t, "cron nightly", row.StartedBy.String())
	require.Equal(t, "cron", startedBy{Via: "cron"}.String())

	var o options
	f := flags(&o).Lookup("started-by")
	require.NotNil(t, f)
	require.Contains(t, f.Usage, "cron")
}

func TestLocalFlag(t *testing.T) {
	localtest.CheckFlags(t, func(flags ...string) (int, string) {
		var out bytes.Buffer
		code := Main(t.Context(), append([]string{"list"}, flags...), &out, &out)
		return code, out.String()
	})
}
