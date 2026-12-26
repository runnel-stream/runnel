package queuecli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
)

const testToken = "tok"

// fakeClock is a clock whose Sleep returns at once, moving the time on;
// onSleep, when set, runs after each Sleep. After fires when the time is
// moved past its deadline, by Sleep or advance.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	slept   time.Duration
	onSleep func()
	waiters []waiter
}

type waiter struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, waiter{c.now.Add(d), ch})
	return ch
}

// pending is the number of After channels not fired yet.
func (c *fakeClock) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiters)
}

// advanceLocked moves the time on by d and fires the Afters due.
func (c *fakeClock) advanceLocked(d time.Duration) {
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if w.at.After(c.now) {
			kept = append(kept, w)
			continue
		}
		w.ch <- c.now
	}
	c.waiters = kept
}

// advance moves the time on by d, as nothing in the tool sleeping.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.advanceLocked(d)
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.advanceLocked(d)
	c.slept += d
	f := c.onSleep
	c.mu.Unlock()
	if f != nil {
		f()
	}
	return nil
}

func (c *fakeClock) total() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.slept
}

// stubQueues knows the queue team-a/q1.
type stubQueues struct{}

func (stubQueues) Lookup(_ context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if namespace == "team-a" && name == "q1" {
		return queueapi.QueueInfo{UID: "uid-1", KeepFinished: time.Hour}, nil
	}
	return queueapi.QueueInfo{}, queueapi.ErrNoQueue
}

var ref = queue.Ref{Namespace: "team-a", UID: "uid-1", Name: "q1"}

// realEnv is the real queue API over a bucket.Store on Mem, whose time is
// the fake clock's.
type realEnv struct {
	t      *testing.T
	clk    *fakeClock
	st     *bucket.Store
	srv    *httptest.Server
	authz  func(tok, namespace, q, verb string) error
	mu     sync.Mutex
	posts  int
	bodies []int
}

func newRealEnv(t *testing.T) *realEnv {
	t.Helper()
	clk := newFakeClock()
	st, err := bucket.New(objstore.NewMem(), "root", bucket.Options{Now: clk.Now})
	require.NoError(t, err)
	e := &realEnv{t: t, clk: clk, st: st}
	authz := func(_ context.Context, tok, namespace, q, verb string) error {
		e.mu.Lock()
		f := e.authz
		e.mu.Unlock()
		if f != nil {
			return f(tok, namespace, q, verb)
		}
		if tok != testToken {
			return queueapi.ErrUnauthenticated
		}
		return nil
	}
	h := queueapi.NewHandler(st, stubQueues{}, authz, queueapi.Options{Logf: t.Logf})
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/items") {
			b, _ := io.ReadAll(r.Body)
			e.mu.Lock()
			e.posts++
			e.bodies = append(e.bodies, len(b))
			e.mu.Unlock()
			r.Body = io.NopCloser(bytes.NewReader(b))
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(e.srv.Close)
	return e
}

// sys is a sys on the fake clock whose environment holds the token, with
// no pod around it.
func (e *realEnv) sys(stdin string) *sys {
	return testSys(e.clk, stdin, map[string]string{envQueueToken: testToken})
}

func testSys(clk clock, stdin string, env map[string]string) *sys {
	return &sys{stdin: strings.NewReader(stdin), getenv: func(k string) string { return env[k] }, clock: clk,
		readFile: os.ReadFile, exists: func(string) bool { return false }}
}

// conn are the connection flags of e.
func (e *realEnv) conn() []string {
	return []string{"--coordinator", e.srv.URL, "--namespace", "team-a"}
}

// run runs the tool with args and returns its exit code, stdout and stderr.
func run(s *sys, args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	s.stdout, s.stderr = &out, &errb
	code := s.main(context.Background(), args)
	return code, out.String(), errb.String()
}

// push runs `queue push q1 -f -` of lines with extra flags.
func (e *realEnv) push(lines string, extra ...string) (int, string, string) {
	args := append([]string{"queue", "push", "q1", "-f", "-"}, e.conn()...)
	return run(e.sys(lines), append(args, extra...)...)
}

// items lists every item of q1 in state st, straight from the store.
func (e *realEnv) items(st queue.State) []queue.View {
	e.t.Helper()
	var all []queue.View
	after := ""
	for {
		page, next, err := e.st.List(context.Background(), ref, st, after, 1000)
		require.NoError(e.t, err)
		all = append(all, page...)
		if next == "" {
			return all
		}
		after = next
	}
}

// dispatch plays the dispatcher: it starts every due item and ends each
// with the outcome outcome gives it (succeeded: done; anything else:
// failed, at once).
func (e *realEnv) dispatch(outcome func(params json.RawMessage) (queue.Outcome, string)) {
	e.t.Helper()
	ctx := context.Background()
	for {
		leased, _, err := e.st.Lease(ctx, ref, 10000, 1000)
		require.NoError(e.t, err)
		if len(leased) == 0 {
			return
		}
		for _, a := range leased {
			o, msg := outcome(a.Params)
			require.NoError(e.t, e.st.Finish(ctx, ref, queue.Finish{ID: a.ID, Life: a.Life, Attempt: a.Attempt,
				Outcome: o, Message: msg, Final: true, Keep: time.Hour}))
		}
	}
}

func (e *realEnv) postCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.posts
}

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// fakeServer serves h as a coordinator, counting requests.
type fakeServer struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []string // method path
}

func newFakeServer(t *testing.T, h func(n int, w http.ResponseWriter, r *http.Request)) *fakeServer {
	f := &fakeServer{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.reqs = append(f.reqs, r.Method+" "+r.URL.Path)
		n := len(f.reqs)
		f.mu.Unlock()
		h(n, w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeServer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func (f *fakeServer) conn() []string {
	return []string{"--coordinator", f.srv.URL, "--namespace", "team-a"}
}

// pushLines decodes the items of a push request.
func pushLines(t *testing.T, r *http.Request) []queue.PushItem {
	var items []queue.PushItem
	sc := bufio.NewScanner(r.Body)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var it queue.PushItem
		require.NoError(t, json.Unmarshal(sc.Bytes(), &it))
		items = append(items, it)
	}
	return items
}

// answer writes push results.
func answer(w http.ResponseWriter, results []queue.PushResult) {
	w.Header().Set("Content-Type", "application/jsonl")
	enc := json.NewEncoder(w)
	for _, r := range results {
		_ = enc.Encode(r)
	}
}

// jwt is an unsigned token with claims.
func jwt(claims map[string]any) string {
	b, _ := json.Marshal(claims)
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(`{"alg":"RS256"}`)) + "." + enc.EncodeToString(b) + ".c2ln"
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}
