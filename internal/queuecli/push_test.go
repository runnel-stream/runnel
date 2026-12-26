package queuecli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/queue"
)

func TestPushFile(t *testing.T) {
	e := newRealEnv(t)
	lines := []string{`{"url":"a"}`, `{"url":"b"}`, `{"url":"c"}`}
	path := filepath.Join(t.TempDir(), "items.jsonl")
	writeFile(t, path, strings.Join(lines, "\n")+"\n")

	code, out, errOut := run(e.sys(""), append([]string{"queue", "push", "q1", "-f", path}, e.conn()...)...)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 0 bad lines\n", out)
	require.Empty(t, errOut)

	got := map[string]string{}
	for _, v := range e.items(queue.StateWaiting) {
		got[v.Item.Key] = string(v.Item.Params)
		require.Equal(t, queue.ItemID(v.Item.Key), v.Item.ID)
	}
	want := map[string]string{}
	for _, l := range lines {
		want[sha(l)] = l
	}
	require.Equal(t, want, got)
}

func TestPushSameFileTwiceQueuesNothing(t *testing.T) {
	e := newRealEnv(t)
	lines := "{\"n\":1}\n{\"n\":2}\r\n{\"n\":3}" // a CRLF line, a last line without its newline
	code, out, errOut := e.push(lines)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 0 bad lines\n", out)
	code, out, errOut = e.push(lines)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 3: 0 created, 3 already there, 0 refused, 0 bad lines\n", out)
	require.Len(t, e.items(queue.StateWaiting), 3)
}

func TestPushParamMode(t *testing.T) {
	e := newRealEnv(t)
	lines := []string{"https://example.com/a", `say "hi" {not json}`}
	code, out, errOut := e.push(strings.Join(lines, "\n")+"\n", "--param", "url")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 2: 2 created, 0 already there, 0 refused, 0 bad lines\n", out)
	got := map[string]map[string]string{}
	for _, v := range e.items(queue.StateWaiting) {
		var p map[string]string
		require.NoError(t, json.Unmarshal(v.Item.Params, &p))
		got[v.Item.Key] = p
	}
	require.Equal(t, map[string]map[string]string{
		sha(lines[0]): {"url": lines[0]},
		sha(lines[1]): {"url": lines[1]},
	}, got)
}

func TestPushKeyField(t *testing.T) {
	e := newRealEnv(t)
	code, out, errOut := e.push("{\"id\":\"yt:abc\",\"x\":1}\n{\"id\":7,\"x\":2}\n{\"id\":-1.5e3}\n", "--key-field", "id")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 0 bad lines\n", out)
	var keys []string
	for _, v := range e.items(queue.StateWaiting) {
		keys = append(keys, v.Item.Key)
	}
	sort.Strings(keys)
	require.Equal(t, []string{"-1.5e3", "7", "yt:abc"}, keys)

	// The same key with other params is the same item.
	code, out, errOut = e.push("{\"id\":\"yt:abc\",\"x\":99}\n", "--key-field", "id")
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 1: 0 created, 1 already there, 0 refused, 0 bad lines\n", out)

	for _, extra := range [][]string{{"--key-field", "id", "--no-keys"}, {"--key-field", "id", "--param", "url"}} {
		code, _, errOut = e.push("{}\n", extra...)
		require.Equal(t, exitUsage, code, "%v: %s", extra, errOut)
	}
}

func TestPushNoKeysMakesNewItems(t *testing.T) {
	e := newRealEnv(t)
	for range 2 {
		code, out, errOut := e.push("{\"n\":1}\n{\"n\":2}\n", "--no-keys")
		require.Equal(t, exitOK, code, errOut)
		require.Equal(t, "pushed 2: 2 created, 0 already there, 0 refused, 0 bad lines\n", out)
	}
	items := e.items(queue.StateWaiting)
	require.Len(t, items, 4)
	keys := map[string]bool{}
	for _, v := range items {
		require.Regexp(t, `^nokey-[0-9a-f]{32}$`, v.Item.Key)
		keys[v.Item.Key] = true
	}
	require.Len(t, keys, 4, "each line of each invocation has a key of its own")
}

func TestPushReportsBadLines(t *testing.T) {
	e := newRealEnv(t)
	long := `{"id":"long","pad":"` + strings.Repeat("x", 70<<10) + `"}`
	lines := []string{
		`{"id":"a"}`,             // 1 good
		``,                       // 2 empty
		`not json`,               // 3 not JSON
		`[1,2]`,                  // 4 not an object
		long,                     // 5 too long
		`{"x":1}`,                // 6 no key field
		`{"id":true}`,            // 7 key field of another type
		`{"a":1,"a":2,"id":"r"}`, // 8 a repeated member
		"{\"id\":\"b\"}\r",       // 9 good, CRLF
		`{"id":"c"}`,             // 10 good, no newline at the end
	}
	code, out, errOut := e.push(strings.Join(lines, "\n"), "--key-field", "id")
	require.Equal(t, exitFailed, code, errOut)
	require.Equal(t, "pushed 3: 3 created, 0 already there, 0 refused, 7 bad lines\n", out)
	require.Equal(t, strings.Join([]string{
		"line 2: empty",
		"line 3: params are not valid JSON",
		"line 4: params are not a JSON object",
		"line 5: longer than 64 KiB",
		`line 6: no field "id"`,
		`line 7: field "id" is not a string or a number`,
		`line 8: params repeat the member "a"`,
	}, "\n")+"\n", errOut)
	var keys []string
	for _, v := range e.items(queue.StateWaiting) {
		keys = append(keys, v.Item.Key)
	}
	sort.Strings(keys)
	require.Equal(t, []string{"a", "b", "c"}, keys)
}

func TestPushShowsAtMostAHundredBadLines(t *testing.T) {
	e := newRealEnv(t)
	code, out, errOut := e.push(strings.Repeat("nope\n", 130))
	require.Equal(t, exitFailed, code)
	require.Equal(t, "pushed 0: 0 created, 0 already there, 0 refused, 130 bad lines\n", out)
	got := strings.Split(strings.TrimSuffix(errOut, "\n"), "\n")
	require.Len(t, got, 101)
	require.Equal(t, "line 100: params are not valid JSON", got[99])
	require.Equal(t, "… and 30 more", got[100])
}

func TestPushSplitsLargeFiles(t *testing.T) {
	t.Run("items", func(t *testing.T) {
		e := newRealEnv(t)
		var b strings.Builder
		for i := range 2500 {
			fmt.Fprintf(&b, "{\"n\":%d}\n", i)
		}
		code, out, errOut := e.push(b.String())
		require.Equal(t, exitOK, code, errOut)
		require.Equal(t, "pushed 2500: 2500 created, 0 already there, 0 refused, 0 bad lines\n", out)
		require.Equal(t, 3, e.postCount())
		require.Len(t, e.items(queue.StateWaiting), 2500)
	})
	t.Run("bytes", func(t *testing.T) {
		e := newRealEnv(t)
		var b strings.Builder
		for i := range 200 {
			fmt.Fprintf(&b, "{\"n\":%d,\"pad\":%q}\n", i, strings.Repeat("y", 50<<10))
		}
		code, out, errOut := e.push(b.String())
		require.Equal(t, exitOK, code, errOut)
		require.Equal(t, "pushed 200: 200 created, 0 already there, 0 refused, 0 bad lines\n", out)
		require.Equal(t, 3, e.postCount())
		for _, n := range e.bodies {
			require.LessOrEqual(t, n, maxBatchBytes)
		}
	})
}

func TestPushRetriesBusy(t *testing.T) {
	created := func(t *testing.T, w http.ResponseWriter, r *http.Request) {
		var res []queue.PushResult
		for _, it := range pushLines(t, r) {
			res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "created"})
		}
		answer(w, res)
	}
	t.Run("then success", func(t *testing.T) {
		f := newFakeServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
			if n == 1 {
				w.Header().Set("Retry-After", "3")
				http.Error(w, `{"error":"busy"}`, http.StatusServiceUnavailable)
				return
			}
			created(t, w, r)
		})
		clk := newFakeClock()
		s := testSys(clk, "{\"n\":1}\n", map[string]string{envQueueToken: testToken})
		code, out, errOut := run(s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
		require.Equal(t, exitOK, code, errOut)
		require.Equal(t, "pushed 1: 1 created, 0 already there, 0 refused, 0 bad lines\n", out)
		require.Equal(t, 2, f.count())
		require.Equal(t, 3*time.Second, clk.total())
	})
	t.Run("gives up after two minutes", func(t *testing.T) {
		f := newFakeServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "10")
			http.Error(w, `{"error":"busy"}`, http.StatusServiceUnavailable)
		})
		clk := newFakeClock()
		s := testSys(clk, "{\"n\":1}\n", map[string]string{envQueueToken: testToken})
		code, out, errOut := run(s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
		require.Equal(t, exitUnreachable, code)
		require.Contains(t, errOut, "stayed busy for 2m0s")
		require.Equal(t, "pushed 0: 0 created, 0 already there, 0 refused, 0 bad lines\n", out)
		require.Equal(t, 2*time.Minute, clk.total())
		require.Equal(t, 13, f.count())
	})
}

func TestPushRetriesBusyItem(t *testing.T) {
	t.Run("busy then error", func(t *testing.T) {
		var rounds [][]string
		f := newFakeServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
			items := pushLines(t, r)
			var params []string
			var res []queue.PushResult
			for _, it := range items {
				params = append(params, string(it.Params))
				pr := queue.PushResult{ID: queue.ItemID(it.Key), Result: "created"}
				switch {
				case string(it.Params) == `{"n":2}` && n == 1:
					pr = queue.PushResult{ID: pr.ID, Result: "busy"}
				case string(it.Params) == `{"n":3}`:
					pr = queue.PushResult{ID: pr.ID, Result: "error", Error: "the store said no\nreally"}
				}
				res = append(res, pr)
			}
			rounds = append(rounds, params)
			answer(w, res)
		})
		clk := newFakeClock()
		s := testSys(clk, "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n", map[string]string{envQueueToken: testToken})
		code, out, errOut := run(s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
		require.Equal(t, exitFailed, code)
		require.Equal(t, "pushed 3: 2 created, 0 already there, 1 refused, 0 bad lines\n", out)
		require.Equal(t, "line 3: the store said no really\n", errOut)
		require.Equal(t, [][]string{
			{`{"n":1}`, `{"n":2}`, `{"n":3}`},
			{`{"n":2}`, `{"n":3}`},
			{`{"n":3}`},
			{`{"n":3}`},
		}, rounds)
		require.Equal(t, 3*itemRetryWait, clk.total())
	})
	t.Run("busy for five minutes", func(t *testing.T) {
		f := newFakeServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
			var res []queue.PushResult
			for _, it := range pushLines(t, r) {
				res = append(res, queue.PushResult{ID: queue.ItemID(it.Key), Result: "busy"})
			}
			answer(w, res)
		})
		clk := newFakeClock()
		s := testSys(clk, "\n{\"n\":1}\n", map[string]string{envQueueToken: testToken})
		code, out, errOut := run(s, append([]string{"queue", "push", "q1", "-f", "-"}, f.conn()...)...)
		require.Equal(t, exitFailed, code)
		require.Equal(t, "pushed 1: 0 created, 0 already there, 1 refused, 1 bad lines\n", out)
		require.Equal(t, "line 1: empty\nline 2: busy for 5 minutes\n", errOut)
		require.Equal(t, busyItemBudget, clk.total())
	})
}

func TestLineReader(t *testing.T) {
	// Lines longer than the reader's buffer, under and over the limit; the
	// reading goes on after a line over it.
	under := strings.Repeat("a", maxLine)
	over := strings.Repeat("b", maxLine+1)
	lr := newLineReader(strings.NewReader(under + "\r\n" + over + "\nlast"))
	n, text, long, err := lr.next()
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.False(t, long)
	require.Equal(t, under, string(text))
	n, _, long, err = lr.next()
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.True(t, long)
	n, text, long, err = lr.next()
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.False(t, long)
	require.Equal(t, "last", string(text))
	_, _, _, err = lr.next()
	require.ErrorIs(t, err, io.EOF)
}

func TestPushFileMissing(t *testing.T) {
	e := newRealEnv(t)
	code, _, errOut := run(e.sys(""), append([]string{"queue", "push", "q1", "-f", filepath.Join(t.TempDir(), "nope")}, e.conn()...)...)
	require.Equal(t, exitUsage, code)
	require.Contains(t, errOut, "-f:")
}
