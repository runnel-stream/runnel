package queuecli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

type result struct {
	code        int
	out, errOut string
}

// runCtx runs the tool under ctx.
func runCtx(ctx context.Context, s *sys, args ...string) result {
	var out, errb bytes.Buffer
	s.stdout, s.stderr = &out, &errb
	code := s.main(ctx, args)
	return result{code, out.String(), errb.String()}
}

// startPush runs `queue push q1 -f -` of e in the background with a pipe
// as its stdin.
func startPush(ctx context.Context, t *testing.T, e *realEnv, s *sys) (*io.PipeWriter, <-chan result) {
	t.Helper()
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	s.stdin = pr
	done := make(chan result, 1)
	args := append([]string{"queue", "push", "q1", "-f", "-"}, e.conn()...)
	go func() { done <- runCtx(ctx, s, args...) }()
	return pw, done
}

func waitResult(t *testing.T, done <-chan result) result {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("the push did not end")
	}
	return result{}
}

// A partial batch is sent once no line has come for quietFlush.
func TestPushFlushesWhenQuiet(t *testing.T) {
	e := newRealEnv(t)
	pw, done := startPush(context.Background(), t, e, e.sys(""))
	_, err := io.WriteString(pw, "{\"n\":1}\n")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return e.clk.pending() == 1 }, 5*time.Second, time.Millisecond)
	e.clk.advance(quietFlush)
	require.Eventually(t, func() bool { return len(e.items(queue.StateWaiting)) == 1 }, 5*time.Second, time.Millisecond)
	require.Equal(t, 1, e.postCount())

	_, err = io.WriteString(pw, "{\"n\":2}\nbad\n{\"n\":3}\n")
	require.NoError(t, err)
	require.NoError(t, pw.Close())
	r := waitResult(t, done)
	require.Equal(t, exitFailed, r.code, r.errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 1 bad lines\n", r.out)
	require.Equal(t, "line 3: params are not valid JSON\n", r.errOut)
	require.Equal(t, 2, e.postCount())
	require.Len(t, e.items(queue.StateWaiting), 3)
}

// An interrupt ends a push with the summary of what it pushed, exit 1.
func TestPushInterrupted(t *testing.T) {
	t.Run("between batches", func(t *testing.T) {
		e := newRealEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := e.sys("")
		s.onBatch = cancel
		pw, done := startPush(ctx, t, e, s)
		_, err := io.WriteString(pw, "{\"n\":1}\n")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return e.clk.pending() == 1 }, 5*time.Second, time.Millisecond)
		e.clk.advance(quietFlush)
		r := waitResult(t, done)
		require.Equal(t, exitFailed, r.code)
		require.Equal(t, "pushed 1: 1 created, 0 already there, 0 refused, 0 bad lines\n", r.out)
		require.Equal(t, "runnel: interrupted\n", r.errOut)
	})
	t.Run("before", func(t *testing.T) {
		e := newRealEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		r := runCtx(ctx, e.sys("{\"n\":1}\n"), append([]string{"queue", "push", "q1", "-f", "-"}, e.conn()...)...)
		require.Equal(t, exitFailed, r.code)
		require.Equal(t, "pushed 0: 0 created, 0 already there, 0 refused, 0 bad lines\n", r.out)
		require.Equal(t, "runnel: interrupted\n", r.errOut)
	})
}

// The report counts items: a repeated line is one item, whose first
// answer decides whether it was skipped.
func TestReportCountsItems(t *testing.T) {
	e := newRealEnv(t)
	lines := "{\"n\":1}\n{\"n\":1}\n{\"n\":2}\n"
	code, _, errOut := e.push(lines)
	require.Equal(t, exitOK, code, errOut)
	e.dispatch(succeed)

	e.clk.onSleep = func() { e.dispatch(succeed) }
	code, out, errOut := e.push(lines+"{\"n\":3}\n{\"n\":3}\n", "--wait")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 5: 1 created, 4 already there, 0 refused, 0 bad lines\n"+
		"done     1\n"+
		"skipped  2   (already done before this push)\n"+
		"failed   0\n"+
		"dropped  0\n", out)
}

// Without --wait a push keeps no record per item, and only the first
// maxShown bad lines; the counts stay right.
func TestPushRemembersOnlyWithWait(t *testing.T) {
	e := newRealEnv(t)
	var b strings.Builder
	for range 300 {
		b.WriteString("bad\n{}\n")
	}
	s := e.sys("")
	s.stdout, s.stderr = io.Discard, io.Discard
	ctx := context.Background()
	c, _, err := s.connectTo(ctx, &connFlags{coordinator: e.srv.URL, namespace: "team-a"}, "q1", nil)
	require.NoError(t, err)
	rep, err := s.push(ctx, c, &pushOpts{noKeys: true}, strings.NewReader(b.String()))
	require.NoError(t, err)
	require.Nil(t, rep.ids)
	require.Len(t, rep.bad, maxShown)
	require.Equal(t, 300, rep.nBad)
	require.Equal(t, 300, rep.created)

	rep, err = s.push(ctx, c, &pushOpts{wait: true}, strings.NewReader("{\"n\":1}\n{\"n\":1}\n"))
	require.NoError(t, err)
	require.Len(t, rep.ids, 1)
}

const nasty = "a\x1b[31mred\u009b2J\u202eevil\x00z"

// nastyShown is nasty as the tool prints it.
const nastyShown = "a\\x1b[31mred\\u009b2J\\u202eevil\\x00z"

func requirePrintable(t *testing.T, s string) {
	t.Helper()
	for _, bad := range []string{"\x1b", "\u009b", "\u202e", "\x00"} {
		require.NotContains(t, s, bad)
	}
}

func TestClean(t *testing.T) {
	require.Equal(t, nastyShown, clean(nasty, 200))
	require.Equal(t, "héllo 世界 x", clean("  héllo\n\t世界 \r\n x  ", 200))
	require.Equal(t, `\u2066\u200f\u061c`, clean("\u2066\u200f\u061c", 200))
	require.Equal(t, "ab", clean("ab\x1bcd", 4), "an escape is not cut")
	require.Equal(t, "世界", clean("世界の", 2), "a cut falls between runes")
	require.Equal(t, `\x7f`, clean("\x7f", 10))
}

// Messages, keys and error texts from outside reach the terminal escaped:
// in the report, in a listing and in errors.
func TestNothingUnprintableReachesTheTerminal(t *testing.T) {
	e := newRealEnv(t)
	key, err := json.Marshal(nasty)
	require.NoError(t, err)
	e.clk.onSleep = func() {
		e.dispatch(func(json.RawMessage) (queue.Outcome, string) { return queue.OutcomeFailed, nasty })
	}
	code, out, errOut := e.push(`{"id":`+string(key)+"}\n", "--wait", "--key-field", "id")
	require.Equal(t, exitFailed, code, errOut)
	requirePrintable(t, out)
	require.Contains(t, out, "  "+queue.ItemID(nasty)+"  "+nastyShown+"  tries 1  "+nastyShown+"\n")

	code, out, errOut = run(e.sys(""), append([]string{"queue", "list", "q1", "--state", "failed"}, e.conn()...)...)
	require.Equal(t, exitOK, code, errOut)
	requirePrintable(t, out)
	require.Contains(t, out, nastyShown)

	code, _, errOut = run(e.sys(""), append([]string{"queue", "drop", "q1", nasty}, e.conn()...)...)
	require.Equal(t, exitFailed, code)
	require.Equal(t, nastyShown+": not an item id; ids are shown by: runnel queue list q1 --state STATE\n", errOut)

	f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var res []queue.PushResult
			for _, it := range pushLines(t, r) {
				res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "error", Error: nasty})
			}
			answer(w, res)
			return
		}
		b, _ := json.Marshal(map[string]string{"error": nasty})
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write(b)
	})
	s := testSys(newFakeClock(), "{}\n", map[string]string{envQueueToken: testToken})
	r := runCtx(context.Background(), s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
	require.Equal(t, exitFailed, r.code)
	require.Equal(t, "line 1: "+nastyShown+"\n", r.errOut)
	r = runCtx(context.Background(), s, append([]string{"queue", "stats", "q1"}, f.conn()...)...)
	require.Equal(t, exitUnreachable, r.code)
	requirePrintable(t, r.errOut)
	require.Contains(t, r.errOut, nastyShown)
}

func TestPlainHTTPWarning(t *testing.T) {
	for url, warns := range map[string]bool{
		"http://10.1.2.3:8045":       true,
		"http://coord.example":       true,
		"http://127.0.0.1:8045":      false,
		"http://localhost:8045":      false,
		"http://[::1]:8045":          false,
		"https://coord.example:8045": false,
	} {
		s := testSys(newFakeClock(), "", map[string]string{envQueueToken: testToken})
		var errb bytes.Buffer
		s.stderr = &errb
		_, err := s.resolve(context.Background(), &connFlags{coordinator: url, namespace: "team-a"})
		require.NoError(t, err, url)
		if warns {
			require.Contains(t, errb.String(), "runnel: warning: --coordinator "+url+" is plain http", url)
		} else {
			require.Empty(t, errb.String(), url)
		}
	}
}

// A poll of the stats that fails is repeated until the coordinator
// answers, or --wait-timeout passes.
func TestWaitRetriesFailedPolls(t *testing.T) {
	serve := func(fail func(n int) bool) *fakeServer {
		stats := 0
		return newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost:
				var res []queue.PushResult
				for _, it := range pushLines(t, r) {
					res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "created"})
				}
				answer(w, res)
			case strings.HasSuffix(r.URL.Path, "/stats"):
				stats++
				if fail(stats) {
					http.Error(w, `{"error":"store down"}`, http.StatusInternalServerError)
					return
				}
				if stats == 1 {
					_, _ = w.Write([]byte(`{"waiting":1}`))
					return
				}
				_, _ = w.Write([]byte(`{"waiting":0,"done":1}`))
			default:
				_, _ = w.Write([]byte(`{"items":[],"next":""}`))
			}
		})
	}
	t.Run("recovers", func(t *testing.T) {
		f := serve(func(n int) bool { return n >= 2 && n <= 5 })
		s := testSys(newFakeClock(), "{}\n", map[string]string{envQueueToken: testToken})
		r := runCtx(context.Background(), s, append([]string{"queue", "push", "q1", "-f", "-", "--wait"}, f.conn()...)...)
		require.Equal(t, exitOK, r.code, r.errOut)
		require.Contains(t, r.out, "done     1\n")
	})
	t.Run("until the wait timeout", func(t *testing.T) {
		f := serve(func(n int) bool { return n > 1 })
		clk := newFakeClock()
		s := testSys(clk, "{}\n", map[string]string{envQueueToken: testToken})
		r := runCtx(context.Background(), s, append([]string{"queue", "push", "q1", "-f", "-", "--wait", "--wait-timeout", "5m"}, f.conn()...)...)
		require.Equal(t, exitFailed, r.code, r.errOut)
		require.Contains(t, r.errOut, "store down")
		require.Contains(t, r.errOut, "; the items keep running; asking again until it answers; last seen: 1 waiting, 0 retrying, 0 running\n")
		require.Contains(t, r.errOut, "runnel: stopped waiting after 5m0s; the coordinator has not answered since it was lost; last seen: 1 waiting, 0 retrying, 0 running; the items keep running\n")
		require.Equal(t, 1, strings.Count(r.errOut, "asking again"), "one line when it is lost, not one per poll")
		require.Equal(t, 5*time.Minute, clk.total())
	})
}

// A missing -f file is a usage error found before any connection is made
// or token minted (but after the flags' pairing is checked).
func TestPushFileMissingBeforeConnecting(t *testing.T) {
	var opened []string
	s := testSys(newFakeClock(), "", nil)
	s.readFile = func(p string) ([]byte, error) { opened = append(opened, p); return nil, nil }
	s.exists = func(p string) bool { opened = append(opened, p); return true }
	missing := filepath.Join(t.TempDir(), "nope")
	r := runCtx(context.Background(), s, "queue", "push", "q1", "-f", missing, "--namespace", "team-a",
		"--coordinator", "http://127.0.0.1:1", "--kubeconfig", "kc", "--context", "c", "--service-account", "sa")
	require.Equal(t, exitUsage, r.code)
	require.Contains(t, r.errOut, "runnel: -f: open "+missing)
	require.Empty(t, opened)

	r = runCtx(context.Background(), s, "queue", "push", "q1", "-f", missing, "--kubeconfig", "kc")
	require.Equal(t, exitUsage, r.code)
	require.Contains(t, r.errOut, "--kubeconfig and --context go together")
}

// A line answered error after the store kept its item is pushed again
// under the same key: with --no-keys too, it stays one item, counted once,
// as created.
func TestRetryAfterErrorIsOneItem(t *testing.T) {
	for _, flags := range [][]string{{"--no-keys"}, nil} {
		var mu sync.Mutex
		stored := map[string]string{} // id -> key
		var keys []string
		f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			var res []queue.PushResult
			for _, it := range pushLines(t, r) {
				keys = append(keys, it.Key)
				id := queue.ItemID(it.Key)
				if it.Key == "" {
					id = queue.RandomID()
				}
				if _, ok := stored[id]; ok {
					res = append(res, queue.PushResult{ID: id, Result: "exists", State: queue.StateWaiting})
					continue
				}
				stored[id] = it.Key
				res = append(res, queue.PushResult{ID: id, Result: "error", Error: "the ready entry failed"})
			}
			answer(w, res)
		})
		s := testSys(newFakeClock(), "{\"n\":1}\n", map[string]string{envQueueToken: testToken})
		args := append(append([]string{"queue", "push", "q1", "-f", "-"}, flags...), f.conn()...)
		r := runCtx(context.Background(), s, args...)
		require.Equal(t, exitOK, r.code, "%v: %s", flags, r.errOut)
		require.Equal(t, "pushed 1: 1 created, 0 already there, 0 refused, 0 bad lines\n", r.out, flags)
		require.Len(t, stored, 1, flags)
		require.Len(t, keys, 2, flags)
		require.Equal(t, keys[0], keys[1], flags)
		require.NotEmpty(t, keys[0], flags)
	}
}

// An item answered exists and done after an earlier answer error counts as
// already there; one answered exists at once, too.
func TestRetryAnsweredDoneIsAlreadyThere(t *testing.T) {
	n := 0
	f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		n++
		var res []queue.PushResult
		for _, it := range pushLines(t, r) {
			id := queue.ItemID(it.Key)
			if n == 1 {
				res = append(res, queue.PushResult{ID: id, Result: "busy"})
				continue
			}
			res = append(res, queue.PushResult{ID: id, Result: "exists", State: queue.StateDone})
		}
		answer(w, res)
	})
	s := testSys(newFakeClock(), "{\"n\":1}\n", map[string]string{envQueueToken: testToken})
	r := runCtx(context.Background(), s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
	require.Equal(t, exitOK, r.code, r.errOut)
	require.Equal(t, "pushed 1: 0 created, 1 already there, 0 refused, 0 bad lines\n", r.out)
}

func TestKeyColumn(t *testing.T) {
	require.Equal(t, "-", keyColumn(queueapi.ItemView{ID: queue.ItemID("x")}))
	require.Equal(t, nastyShown, keyColumn(queueapi.ItemView{Key: nasty}))
}
