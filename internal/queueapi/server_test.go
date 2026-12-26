package queueapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
)

const (
	prefix = "root"
	token  = "tok"
)

// *coord.Metrics is the Recorder the coordinator gives the handler.
var _ queueapi.Recorder = (*coord.Metrics)(nil)

// stubQueues knows the queues of its map, by namespace/name.
type stubQueues map[string]queueapi.QueueInfo

func (q stubQueues) Lookup(_ context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if info, ok := q[namespace+"/"+name]; ok {
		return info, nil
	}
	return queueapi.QueueInfo{}, queueapi.ErrNoQueue
}

// recorder records what the handler counts.
type recorder struct {
	mu      sync.Mutex
	pushes  map[string]int // namespace/queue/result
	refused map[string]int // namespace/queue
}

func (r *recorder) QueuePush(namespace, q, result string, n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pushes[namespace+"/"+q+"/"+result] += n
}

func (r *recorder) QueueRefused(namespace, q string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refused[namespace+"/"+q]++
}

func (r *recorder) refusedOf(key string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refused[key]
}

func (r *recorder) refusals() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, v := range r.refused {
		n += v
	}
	return n
}

// env is a handler on a bucket.Store on Mem, served by httptest.
type env struct {
	t       *testing.T
	mem     *objstore.Mem
	st      *bucket.Store
	queues  stubQueues
	rec     *recorder
	h       http.Handler
	srv     *httptest.Server
	authErr func(namespace, queue, verb string) error

	mu    sync.Mutex
	calls []authCall
}

func newEnv(t *testing.T) *env {
	t.Helper()
	mem := objstore.NewMem()
	st, err := bucket.New(mem, prefix, bucket.Options{})
	require.NoError(t, err)
	e := &env{t: t, mem: mem, st: st, rec: &recorder{pushes: map[string]int{}, refused: map[string]int{}},
		queues: stubQueues{"team-a/q1": {UID: "uid-1", KeepFinished: time.Hour}}}
	authz := func(_ context.Context, tok, namespace, q, verb string) error {
		e.mu.Lock()
		e.calls = append(e.calls, authCall{namespace, q, verb})
		f := e.authErr
		e.mu.Unlock()
		if tok != token {
			return queueapi.ErrUnauthenticated
		}
		if f != nil {
			return f(namespace, q, verb)
		}
		return nil
	}
	e.h = queueapi.NewHandler(st, e.queues, authz, queueapi.Options{Recorder: e.rec, Logf: t.Logf})
	e.srv = httptest.NewServer(e.h)
	t.Cleanup(e.srv.Close)
	return e
}

func (e *env) setAuth(f func(namespace, queue, verb string) error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.authErr = f
}

// authCall is what reached the authorizer.
type authCall struct{ namespace, queue, verb string }

// takeVerbs returns the calls of the authorizer so far, and forgets them.
func (e *env) takeVerbs() []authCall {
	e.mu.Lock()
	defer e.mu.Unlock()
	v := e.calls
	e.calls = nil
	return v
}

func qpath(ns, q, rest string) string {
	return names.QueueAPIPrefix + "/namespaces/" + ns + "/queues/" + q + rest
}

// do sends a request with the token (none when tok is "") and returns the
// response with its body read.
func (e *env) do(method, path, tok string, body []byte) (*http.Response, []byte) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, rd)
	require.NoError(e.t, err)
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(e.t, err)
	b, err := io.ReadAll(resp.Body)
	require.NoError(e.t, err)
	require.NoError(e.t, resp.Body.Close())
	return resp, b
}

func (e *env) push(lines ...string) []queue.PushResult {
	e.t.Helper()
	resp, body := e.do(http.MethodPost, qpath("team-a", "q1", "/items"), token, []byte(strings.Join(lines, "\n")+"\n"))
	require.Equal(e.t, http.StatusOK, resp.StatusCode, string(body))
	return decodeResults(e.t, body)
}

func decodeResults(t *testing.T, body []byte) []queue.PushResult {
	t.Helper()
	var out []queue.PushResult
	dec := json.NewDecoder(bytes.NewReader(body))
	for dec.More() {
		var r queue.PushResult
		require.NoError(t, dec.Decode(&r))
		out = append(out, r)
	}
	return out
}

func (e *env) ref() queue.Ref { return queue.Ref{Namespace: "team-a", UID: "uid-1", Name: "q1"} }

// reason is the reason field of an error body.
func reason(t *testing.T, body []byte) string {
	t.Helper()
	var b struct {
		Reason string `json:"reason"`
	}
	require.NoError(t, json.Unmarshal(body, &b), string(body))
	return b.Reason
}

func TestPushAnswersPerItem(t *testing.T) {
	e := newEnv(t)
	res := e.push(`{"key":"a","params":{"x":1}}`, `{"params":{"y":2}}`, `{"key":"b"}`)
	require.Len(t, res, 3)
	require.Equal(t, queue.PushResult{ID: queue.ItemID("a"), Result: "created"}, res[0])
	require.Equal(t, "created", res[1].Result)
	require.True(t, queue.ValidID(res[1].ID))
	require.Equal(t, queue.PushResult{ID: queue.ItemID("b"), Result: "created"}, res[2])
	v, err := e.st.Get(t.Context(), e.ref(), queue.ItemID("b"))
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(v.Item.Params), "no params is {}")
	v, err = e.st.Get(t.Context(), e.ref(), queue.ItemID("a"))
	require.NoError(t, err)
	require.JSONEq(t, `{"x":1}`, string(v.Item.Params))
	require.Equal(t, 3, e.rec.pushes["team-a/q1/created"])
}

func TestPushTwiceAnswersExists(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a","params":{}}`)
	res := e.push(`{"key":"a","params":{"other":true}}`)
	require.Equal(t, []queue.PushResult{{ID: queue.ItemID("a"), Result: "exists", State: queue.StateWaiting}}, res)
	require.Equal(t, 1, e.rec.pushes["team-a/q1/exists"])
	require.Equal(t, 1, e.rec.pushes["team-a/q1/created"])
}

func TestPushBadLineDoesNotStopTheRest(t *testing.T) {
	e := newEnv(t)
	res := e.push(
		`{"key":"a","params":{}}`,
		`not json`,
		``,
		`{"key":"b","params":[1]}`,
		`{"key":"c","params":{},"extra":1}`,
		`{"key":"d","params":{"k":1,"k":2}}`,
		`{"key":"e"} {"key":"f"}`,
		`[1]`,
		`{"key":"g","params":{}}`,
	)
	require.Len(t, res, 9, "one answer per line, in order")
	require.Equal(t, "created", res[0].Result)
	require.Equal(t, "created", res[8].Result)
	require.Equal(t, queue.ItemID("g"), res[8].ID)
	for i := 1; i <= 7; i++ {
		require.Equal(t, "error", res[i].Result, "line %d", i+1)
		require.NotEmpty(t, res[i].Error, "line %d", i+1)
	}
	require.Equal(t, queue.ItemID("b"), res[3].ID, "a line whose key was read names its item")
	_, err := e.st.Get(t.Context(), e.ref(), queue.ItemID("b"))
	require.ErrorIs(t, err, queue.ErrNoItem)
	s, err := e.st.Stats(t.Context(), e.ref())
	require.NoError(t, err)
	require.EqualValues(t, 2, s.Waiting)
}

func TestPushTooManyItems(t *testing.T) {
	e := newEnv(t)
	lines := make([]string, queue.MaxPushItems+1)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"key":"k%d"}`, i)
	}
	resp, _ := e.do(http.MethodPost, qpath("team-a", "q1", "/items"), token, []byte(strings.Join(lines, "\n")))
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	objs, err := e.mem.List(t.Context(), "")
	require.NoError(t, err)
	require.Empty(t, objs, "nothing stored")

	res := e.push(lines[:queue.MaxPushItems]...)
	require.Len(t, res, queue.MaxPushItems, "1000 lines are fine, with or without a last newline")
}

func TestPushTooLarge(t *testing.T) {
	e := newEnv(t)
	body := []byte(`{"key":"a","params":{}}` + "\n" + `{"key":"b","params":{"x":"`)
	body = append(body, bytes.Repeat([]byte("y"), 8<<20)...)
	body = append(body, []byte(`"}}`+"\n")...)
	resp, _ := e.do(http.MethodPost, qpath("team-a", "q1", "/items"), token, body)
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	objs, err := e.mem.List(t.Context(), "")
	require.NoError(t, err)
	require.Empty(t, objs, "decided before any item is stored")
}

func TestVerbPerRoute(t *testing.T) {
	e := newEnv(t)
	id := queue.ItemID("a")
	e.setAuth(func(string, string, string) error { return queueapi.ErrForbidden })
	for _, c := range []struct{ method, path, verb string }{
		{http.MethodPost, "/items", "create"},
		{http.MethodGet, "/items?state=waiting", "get"},
		{http.MethodGet, "/items/" + id, "get"},
		{http.MethodGet, "/stats", "get"},
		{http.MethodPost, "/items/" + id + "/requeue", "update"},
		{http.MethodDelete, "/items/" + id, "delete"},
	} {
		resp, _ := e.do(c.method, qpath("team-a", "q1", c.path), token, []byte(`{"key":"a"}`))
		require.Equal(t, http.StatusForbidden, resp.StatusCode, "%s %s", c.method, c.path)
		require.Equal(t, []authCall{{"team-a", "q1", c.verb}}, e.takeVerbs(), "%s %s", c.method, c.path)
	}
}

func TestParseErrors(t *testing.T) {
	e := newEnv(t)
	for _, c := range []struct {
		method, path string
		code         int
	}{
		{http.MethodPut, qpath("team-a", "q1", "/items"), http.StatusMethodNotAllowed},
		{http.MethodPost, qpath("team-a", "q1", "/stats"), http.StatusMethodNotAllowed},
		{http.MethodGet, qpath("team-a", "q1", "/nope"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "q1", "/items/NOTHEX"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "q1", "/items"), http.StatusBadRequest},
		{http.MethodGet, qpath("team-a", "q1", "/items?state=expired"), http.StatusBadRequest},
		{http.MethodGet, qpath("team-a", "q1", "/items?state=waiting&limit=x"), http.StatusBadRequest},
		{http.MethodGet, qpath("team-a", "q1", "/items?state=waiting&limit=0"), http.StatusBadRequest},
		{http.MethodGet, qpath("team-a", "..", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath("Team-A", "q1", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "-q1", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "q1-", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "q.1", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath("team-a", "q%2F1", "/stats"), http.StatusNotFound},
		{http.MethodGet, qpath(strings.Repeat("a", 64), "q1", "/stats"), http.StatusNotFound},
		{http.MethodGet, "/other", http.StatusNotFound},
	} {
		resp, _ := e.do(c.method, c.path, token, nil)
		require.Equal(t, c.code, resp.StatusCode, "%s %s", c.method, c.path)
	}
	require.Empty(t, e.takeVerbs(), "parse errors come before authorization")
}

func TestUnauthenticated(t *testing.T) {
	e := newEnv(t)
	resp, _ := e.do(http.MethodGet, qpath("team-a", "q1", "/stats"), "", nil)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))
	require.Empty(t, e.takeVerbs(), "no token: the authorizer is not asked")
	resp, _ = e.do(http.MethodGet, qpath("team-a", "q1", "/stats"), "wrong", nil)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))
}

func TestForbidden(t *testing.T) {
	e := newEnv(t)
	e.setAuth(func(string, string, string) error { return queueapi.ErrForbidden })
	resp, _ := e.do(http.MethodGet, qpath("team-a", "q1", "/stats"), token, nil)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp, _ = e.do(http.MethodGet, qpath("team-a", "nope", "/stats"), token, nil)
	require.Equal(t, http.StatusForbidden, resp.StatusCode, "a forbidden caller does not learn whether the queue exists")
}

func TestUnknownQueue(t *testing.T) {
	e := newEnv(t)
	resp, body := e.do(http.MethodGet, qpath("team-a", "nope", "/stats"), token, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "no_queue", reason(t, body))
	resp, body = e.do(http.MethodGet, qpath("team-b", "q1", "/items/"+queue.ItemID("a")), token, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "no_queue", reason(t, body))
}

func TestAuthorizationBusyIs503(t *testing.T) {
	e := newEnv(t)
	for _, err := range []error{queueapi.ErrBusy, fmt.Errorf("x: %w", coord.ErrUnavailable), fmt.Errorf("other")} {
		e.setAuth(func(string, string, string) error { return err })
		resp, _ := e.do(http.MethodGet, qpath("team-a", "q1", "/stats"), token, nil)
		require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, "%v", err)
		require.Equal(t, "1", resp.Header.Get("Retry-After"))
	}
	require.Zero(t, e.rec.refusals(), "only a refused slot counts as refused")
}

func TestLookupUnavailableIs503(t *testing.T) {
	mem := objstore.NewMem()
	st, err := bucket.New(mem, prefix, bucket.Options{})
	require.NoError(t, err)
	h := queueapi.NewHandler(st, failingQueues{}, func(context.Context, string, string, string, string) error { return nil }, queueapi.Options{})
	req := httptest.NewRequest(http.MethodGet, qpath("team-a", "q1", "/stats"), nil)
	req.Header.Set("Authorization", "Bearer x")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Equal(t, "1", w.Header().Get("Retry-After"))
}

type failingQueues struct{}

func (failingQueues) Lookup(context.Context, string, string) (queueapi.QueueInfo, error) {
	return queueapi.QueueInfo{}, fmt.Errorf("not synced: %w", coord.ErrUnavailable)
}

// TestBusyAnswers503: requests doing store work hold a slot; beyond 32 in
// all, or 8 in one namespace, a request is refused at once with 503 and
// Retry-After: 1, and counted.
func TestBusyAnswers503(t *testing.T) {
	for _, c := range []struct {
		name      string
		hold      []string // namespaces of the stalled requests
		refusedNS string
	}{
		{"in all", spread(32, 8), "ns-8"},
		{"in one namespace", spread(8, 1), "ns-0"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			for _, ns := range append(c.hold, c.refusedNS) {
				e.queues[ns+"/q1"] = queueapi.QueueInfo{UID: "uid-" + ns, KeepFinished: time.Hour}
			}
			release := e.mem.Stall()
			defer release()
			var wg sync.WaitGroup
			codes := make(chan int, len(c.hold))
			for _, ns := range c.hold {
				wg.Add(1)
				go func() {
					defer wg.Done()
					req, _ := http.NewRequest(http.MethodGet, e.srv.URL+qpath(ns, "q1", "/stats"), nil)
					req.Header.Set("Authorization", "Bearer "+token)
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						codes <- 0
						return
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					codes <- resp.StatusCode
				}()
			}
			require.Eventually(t, func() bool { return queueapi.InFlight(e.h) == len(c.hold) }, 5*time.Second, 5*time.Millisecond)
			// Refused at once: a request that waited would stall with the store.
			req, err := http.NewRequest(http.MethodGet, e.srv.URL+qpath(c.refusedNS, "q1", "/stats"), nil)
			require.NoError(t, err)
			req.Header.Set("Authorization", "Bearer "+token)
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			require.NoError(t, err, "refused at once, not queued")
			_ = resp.Body.Close()
			require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
			require.Equal(t, "1", resp.Header.Get("Retry-After"))
			require.Equal(t, 1, e.rec.refusedOf(c.refusedNS+"/q1"))
			release()
			wg.Wait()
			close(codes)
			for code := range codes {
				require.Equal(t, http.StatusOK, code)
			}
			require.Zero(t, queueapi.InFlight(e.h), "every slot given back")
		})
	}
}

// spread returns n namespaces, i%k of them each.
func spread(n, k int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("ns-%d", i%k)
	}
	return out
}

func TestRequeueWrongStateIs409(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a"}`)
	id := queue.ItemID("a")
	resp, body := e.do(http.MethodPost, qpath("team-a", "q1", "/items/"+id+"/requeue"), token, nil)
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	require.Equal(t, "wrong_state", reason(t, body))
	resp, body = e.do(http.MethodPost, qpath("team-a", "q1", "/items/"+queue.ItemID("zz")+"/requeue"), token, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "no_item", reason(t, body))

	resp, _ = e.do(http.MethodDelete, qpath("team-a", "q1", "/items/"+id), token, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	resp, _ = e.do(http.MethodPost, qpath("team-a", "q1", "/items/"+id+"/requeue"), token, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode, "a dropped item requeues")
}

func TestDropRunningIs409(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a"}`)
	leased, _, err := e.st.Lease(t.Context(), e.ref(), 10, 10)
	require.NoError(t, err)
	require.Len(t, leased, 1)
	resp, body := e.do(http.MethodDelete, qpath("team-a", "q1", "/items/"+queue.ItemID("a")), token, nil)
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	require.Equal(t, "wrong_state", reason(t, body))
}

func TestDropKeepsTheQueuesKeepFinished(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a"}`)
	before := time.Now()
	resp, _ := e.do(http.MethodDelete, qpath("team-a", "q1", "/items/"+queue.ItemID("a")), token, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	v, err := e.st.Get(t.Context(), e.ref(), queue.ItemID("a"))
	require.NoError(t, err)
	require.Equal(t, queue.StateDropped, v.State)
	da := v.Events[len(v.Events)-1].DeleteAfter
	require.NotNil(t, da)
	require.WithinDuration(t, before.Add(time.Hour), *da, 30*time.Second)
}

func TestGetAndStats(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a","params":{"x":1}}`)
	id := queue.ItemID("a")
	resp, _ := e.do(http.MethodDelete, qpath("team-a", "q1", "/items/"+id), token, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	resp, body := e.do(http.MethodGet, qpath("team-a", "q1", "/items/"+id), token, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var v queueapi.ItemView
	require.NoError(t, json.Unmarshal(body, &v))
	require.Equal(t, id, v.ID)
	require.Equal(t, "a", v.Key)
	require.JSONEq(t, `{"x":1}`, string(v.Params))
	require.Equal(t, queue.StateDropped, v.State)
	require.Len(t, v.History, 1)
	require.Equal(t, queue.EventDropped, v.History[0].Kind)

	resp, body = e.do(http.MethodGet, qpath("team-a", "q1", "/items/"+queue.ItemID("b")), token, nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "no_item", reason(t, body))

	resp, body = e.do(http.MethodGet, qpath("team-a", "q1", "/stats"), token, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var s queue.Stats
	require.NoError(t, json.Unmarshal(body, &s))
	require.EqualValues(t, 1, s.Dropped)
}

func TestListPages(t *testing.T) {
	e := newEnv(t)
	for i := range 5 {
		e.push(fmt.Sprintf(`{"key":"k%d"}`, i))
	}
	seen := map[string]bool{}
	after := ""
	for pages := 0; ; pages++ {
		require.Less(t, pages, 5)
		resp, body := e.do(http.MethodGet, qpath("team-a", "q1", "/items?state=waiting&limit=2&after="+after), token, nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
		var page struct {
			Items []queueapi.ItemView `json:"items"`
			Next  string              `json:"next"`
		}
		require.NoError(t, json.Unmarshal(body, &page))
		require.LessOrEqual(t, len(page.Items), 2)
		for _, it := range page.Items {
			require.False(t, seen[it.ID])
			require.Equal(t, queue.StateWaiting, it.State)
			require.Empty(t, it.History)
			seen[it.ID] = true
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	require.Len(t, seen, 5)

	resp, body := e.do(http.MethodGet, qpath("team-a", "q1", "/items?state=failed&limit=5000"), token, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, "a large limit is cut")
	require.JSONEq(t, `{"items":[],"next":""}`, string(body))
}

func TestKeysUseTheLookedUpUID(t *testing.T) {
	e := newEnv(t)
	e.push(`{"key":"a"}`, `{"params":{}}`)
	resp, _ := e.do(http.MethodDelete, qpath("team-a", "q1", "/items/"+queue.ItemID("a")), token, nil)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	objs, err := e.mem.List(t.Context(), "")
	require.NoError(t, err)
	require.NotEmpty(t, objs)
	root := queue.Keys{Prefix: prefix, Namespace: "team-a", QueueUID: "uid-1"}.Root()
	for _, o := range objs {
		require.True(t, strings.HasPrefix(o.Key, root), o.Key)
	}
}

// TestPushRepeatedMemberInAnyCase: encoding/json matches member names in
// any letter case, so a line naming key twice that way is refused.
func TestPushRepeatedMemberInAnyCase(t *testing.T) {
	e := newEnv(t)
	res := e.push(`{"key":"a","Key":"b"}`, `{"params":{},"PARAMS":{"x":1}}`, `{"KEY":"c"}`, `{"key":"d","params":{"a":1,"A":2}}`)
	require.Len(t, res, 4)
	require.Equal(t, "error", res[0].Result)
	require.Contains(t, res[0].Error, "Key")
	require.Equal(t, "error", res[1].Result)
	require.Equal(t, queue.PushResult{ID: queue.ItemID("c"), Result: "created"}, res[2], "one member in another case is the key")
	require.Equal(t, "created", res[3].Result, "inside params, names are the pipeline's")
}

// TestSlotReleasedOnRefusedPush: a push refused inside its slot (413,
// 400) gives the slot back, and the next request is served.
func TestSlotReleasedOnRefusedPush(t *testing.T) {
	e := newEnv(t)
	big := append([]byte(`{"params":{"x":"`), bytes.Repeat([]byte("y"), 8<<20)...)
	resp, _ := e.do(http.MethodPost, qpath("team-a", "q1", "/items"), token, append(big, []byte(`"}}`)...))
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
	require.Zero(t, queueapi.InFlight(e.h))
	resp, _ = e.do(http.MethodPost, qpath("team-a", "q1", "/items"), token, bytes.Repeat([]byte("{}\n"), queue.MaxPushItems+1))
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Zero(t, queueapi.InFlight(e.h))
	require.Len(t, e.push(`{"key":"a"}`), 1)
}
