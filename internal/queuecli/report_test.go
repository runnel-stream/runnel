package queuecli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// succeed ends every attempt well.
func succeed(json.RawMessage) (queue.Outcome, string) { return queue.OutcomeSucceeded, "" }

func TestWaitReport(t *testing.T) {
	t.Run("some failed", func(t *testing.T) {
		e := newRealEnv(t)
		line := func(i int) string { return fmt.Sprintf(`{"n":%d}`, i) }
		// Two items were done before this push.
		code, _, errOut := e.push(line(0) + "\n" + line(1) + "\n")
		require.Equal(t, exitOK, code, errOut)
		e.dispatch(succeed)

		var b strings.Builder
		for i := range 50 {
			b.WriteString(line(i) + "\n")
		}
		failing := map[string]bool{}
		for _, i := range []int{3, 13, 23, 33, 43} {
			failing[line(i)] = true
		}
		dispatched := false
		e.clk.onSleep = func() {
			if !dispatched {
				dispatched = true
				e.dispatch(func(p json.RawMessage) (queue.Outcome, string) {
					if failing[string(p)] {
						return queue.OutcomeFailed, "node extract failed:\nexit status 1: no face found"
					}
					return queue.OutcomeSucceeded, ""
				})
			}
		}
		code, out, errOut := e.push(b.String(), "--wait")
		require.Equal(t, exitFailed, code, errOut)
		var failedKeys []string
		for l := range failing {
			failedKeys = append(failedKeys, sha(l))
		}
		sort.Strings(failedKeys)
		want := "pushed 50: 48 created, 2 already there, 0 refused, 0 bad lines\n" +
			"done     43\n" +
			"skipped  2   (already done before this push)\n" +
			"failed   5\n" +
			"dropped  0\n"
		for _, k := range failedKeys {
			want += "  " + queue.ItemID(k) + "  " + k + "  tries 1  node extract failed: exit status 1: no face found\n"
		}
		require.Equal(t, want, out)
		require.Empty(t, errOut)
		// One idle reading at least 11 s after the last push answer.
		require.GreaterOrEqual(t, e.clk.total(), settle)
	})
	t.Run("all done", func(t *testing.T) {
		e := newRealEnv(t)
		e.clk.onSleep = func() { e.dispatch(succeed) }
		code, out, errOut := e.push("{\"n\":1}\n{\"n\":2}\n", "--wait")
		require.Equal(t, exitOK, code, errOut)
		require.Equal(t, "pushed 2: 2 created, 0 already there, 0 refused, 0 bad lines\n"+
			"done     2\n"+
			"skipped  0   (already done before this push)\n"+
			"failed   0\n"+
			"dropped  0\n", out)
	})
	t.Run("dropped and keyless", func(t *testing.T) {
		e := newRealEnv(t)
		e.clk.onSleep = func() {
			for _, v := range e.items(queue.StateWaiting) {
				require.NoError(t, e.st.Drop(t.Context(), ref, v.Item.ID, time.Hour))
			}
		}
		code, out, errOut := e.push("{\"n\":1}\n", "--wait", "--no-keys")
		require.Equal(t, exitFailed, code, errOut)
		require.Contains(t, out, "done     0\n")
		require.Contains(t, out, "dropped  1\n  ")
		require.Contains(t, out, "  tries 0  dropped\n")
	})
}

// A queue that reads idle at once is not believed until settle has passed
// since the last push answer.
func TestWaitSettles(t *testing.T) {
	stats := 0
	f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			var res []queue.PushResult
			for _, it := range pushLines(t, r) {
				res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "created"})
			}
			answer(w, res)
		case strings.HasSuffix(r.URL.Path, "/stats"):
			stats++
			_, _ = w.Write([]byte(`{"waiting":0,"retrying":0,"running":0,"done":1}`))
		default:
			_, _ = w.Write([]byte(`{"items":[],"next":""}`))
		}
	})
	clk := newFakeClock()
	s := testSys(clk, "{\"n\":1}\n", map[string]string{envQueueToken: testToken})
	code, out, errOut := run(s, append([]string{"queue", "push", "q1", "-f", "-", "--wait"}, f.conn()...)...)
	require.Equal(t, exitOK, code, errOut)
	require.Contains(t, out, "done     1\n")
	require.Equal(t, 12*time.Second, clk.total()) // polls at 0, 2, …, 12 s
	require.Equal(t, 7, stats)
}

func TestWaitTimeout(t *testing.T) {
	e := newRealEnv(t)
	code, out, errOut := e.push("{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n", "--wait", "--wait-timeout", "30s")
	require.Equal(t, exitFailed, code)
	require.Equal(t, "runnel: stopped waiting after 30s: the queue still has 3 waiting, 0 retrying, 0 running\n", errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 0 bad lines\n"+
		"skipped  0   (already done before this push)\n"+
		"failed   0\n"+
		"dropped  0\n", out)
	require.Equal(t, 30*time.Second, e.clk.total())

	code, _, _ = e.push("{}\n", "--wait-timeout", "30s")
	require.Equal(t, exitUsage, code, "--wait-timeout without --wait")
}

// TestWaitOutlastsLongOutage: ten minutes in which the coordinator answers
// 502 and then drops the connection, and the wait goes on and reports
// correctly once it answers again; the pause between polls grows from
// 2 s to 30 s, and stderr has one line for the loss, one more every 5
// minutes it lasts, and one for the return.
func TestWaitOutlastsLongOutage(t *testing.T) {
	clk := newFakeClock()
	var downFrom time.Time
	var polls []time.Time
	f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			var res []queue.PushResult
			for _, it := range pushLines(t, r) {
				res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "created"})
			}
			answer(w, res)
		case strings.HasSuffix(r.URL.Path, "/stats"):
			now := clk.Now()
			if downFrom.IsZero() {
				downFrom = now
				_, _ = w.Write([]byte(`{"waiting":2}`))
				return
			}
			polls = append(polls, now)
			switch d := now.Sub(downFrom); {
			case d < 5*time.Minute:
				http.Error(w, "bad gateway", http.StatusBadGateway)
			case d < 10*time.Minute:
				// The port-forward is gone: the connection drops.
				conn, _, err := w.(http.Hijacker).Hijack()
				require.NoError(t, err)
				_ = conn.Close()
			default:
				_, _ = w.Write([]byte(`{"waiting":0,"done":2}`))
			}
		default:
			_, _ = w.Write([]byte(`{"items":[],"next":""}`))
		}
	})
	s := testSys(clk, "{\"n\":1}\n{\"n\":2}\n", map[string]string{envQueueToken: testToken})
	r := runCtx(context.Background(), s, append([]string{"queue", "push", "q1", "-f", "-", "--wait"}, f.conn()...)...)
	require.Equal(t, exitOK, r.code, r.errOut)
	require.Equal(t, "pushed 2: 2 created, 0 already there, 0 refused, 0 bad lines\n"+
		"done     2\n"+
		"skipped  0   (already done before this push)\n"+
		"failed   0\n"+
		"dropped  0\n", r.out)
	require.Equal(t, 1, strings.Count(r.errOut, "runnel: the coordinator cannot be reached: "), r.errOut)
	require.Contains(t, r.errOut, "502 Bad Gateway")
	require.Equal(t, 1, strings.Count(r.errOut, "runnel: the coordinator answers again; waiting on\n"), r.errOut)
	// Lost, said again 5 minutes on with how long, and back.
	require.Equal(t, 1, strings.Count(r.errOut, "runnel: the coordinator still cannot be reached, for 5m"), r.errOut)
	require.Contains(t, r.errOut, "; the items keep running; asking again; last seen: 2 waiting, 0 retrying, 0 running\n")
	require.Equal(t, 3, strings.Count(r.errOut, "\n"), r.errOut)
	var gaps []time.Duration
	for i := 1; i < len(polls); i++ {
		gaps = append(gaps, polls[i].Sub(polls[i-1]))
	}
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second},
		gaps[:5], "the pause grows from 2 s to 30 s")
	for _, g := range gaps[5:] {
		require.LessOrEqual(t, g, 30*time.Second)
	}
}

// TestWaitTokenFileRenewed: the coordinator refuses the token of the file
// (it expired); the wait goes on, and continues once the file holds a new
// token, which is read again for every poll.
func TestWaitTokenFileRenewed(t *testing.T) {
	e := newRealEnv(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeFile(t, tokenFile, "old")
	var mu sync.Mutex
	valid := "old"
	e.authz = func(tok, _, _, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		if tok != valid {
			return queueapi.ErrUnauthenticated
		}
		return nil
	}
	sleeps := 0
	e.clk.onSleep = func() {
		sleeps++
		switch sleeps {
		case 1: // the old token expires
			mu.Lock()
			valid = "new"
			mu.Unlock()
			e.dispatch(succeed)
		case 6: // and is renewed
			writeFile(t, tokenFile, "new")
		}
	}
	args := []string{"queue", "push", "q1", "-f", "-", "--coordinator", e.srv.URL, "--namespace", "team-a",
		"--token-file", tokenFile, "--wait"}
	code, out, errOut := run(testSys(e.clk, "{\"n\":1}\n", nil), args...)
	require.Equal(t, exitOK, code, errOut)
	require.Contains(t, out, "done     1\n")
	require.Contains(t, errOut, "runnel: the coordinator refused the token (it is read again for every poll): ")
	require.Contains(t, errOut, "runnel: the coordinator answers again; waiting on\n")
	require.Equal(t, 2, strings.Count(errOut, "\n"), errOut)
}

// TestWaitFixedTokenRefused: a token from RUNNEL_QUEUE_TOKEN cannot change,
// so its refusal ends the wait at once, saying the items keep running.
func TestWaitFixedTokenRefused(t *testing.T) {
	e := newRealEnv(t)
	pushed := false
	e.clk.onSleep = func() {
		if !pushed {
			pushed = true
			e.mu.Lock()
			e.authz = func(string, string, string, string) error { return queueapi.ErrUnauthenticated }
			e.mu.Unlock()
		}
	}
	code, _, errOut := e.push("{\"n\":1}\n", "--wait")
	require.Equal(t, exitUnreachable, code, errOut)
	require.Contains(t, errOut, "the token was refused while waiting")
	require.Contains(t, errOut, "the items keep running: run `runnel queue stats q1`; last seen: 1 waiting, 0 retrying, 0 running")
}
