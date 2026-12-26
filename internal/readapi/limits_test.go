package readapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// maxInFlight is the ruling's cap of concurrent read-API requests.
const maxInFlight = 32

// inA records every store access of f as one for namespace a, the only
// namespace these tests read (they bypass fixture.do).
func inA(f *fixture) *fixture {
	f.store.mu.Lock()
	f.store.ns = "a"
	f.store.mu.Unlock()
	return f
}

// logBuf collects the lines a handler logs.
type logBuf struct {
	mu    sync.Mutex
	lines []string
}

func (l *logBuf) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, strings.TrimSuffix(fmt.Sprintf(format, args...), "\n"))
}

func (l *logBuf) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// blockingAuthz lets tokGood through and holds "block" until released or
// the request ends.
type blockingAuthz struct {
	release chan struct{}
	entered atomic.Int32
}

func (b *blockingAuthz) authorize(ctx context.Context, token, _, _ string) error {
	switch token {
	case "block":
		b.entered.Add(1)
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	case tokGood:
		return nil
	}
	return readapi.ErrUnauthenticated
}

// serveAsync serves one GET of path with token on h, in the background.
func serveAsync(h http.Handler, path, token string) <-chan *httptest.ResponseRecorder {
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		done <- w
	}()
	return done
}

func serveNow(t *testing.T, h http.Handler, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	select {
	case w := <-serveAsync(h, path, token):
		return w
	case <-time.After(5 * time.Second):
		t.Fatal("the request was not answered at once")
		return nil
	}
}

// holdStore holds every List and Get of node src's keys in the
// namespaces in held (one held call per request for streams) until a
// token arrives on release (or release is closed, or the request ends),
// and panics for namespace "boom".
type holdStore struct {
	objstore.Store
	held    map[string]bool
	release chan struct{}
	entered atomic.Int32
}

func newHoldStore(f *fixture, held ...string) *holdStore {
	s := &holdStore{Store: f.mem, held: map[string]bool{}, release: make(chan struct{})}
	for _, ns := range held {
		s.held[ns] = true
	}
	return s
}

func (s *holdStore) hold(ctx context.Context, key string) error {
	ns, _, _ := strings.Cut(strings.TrimPrefix(key, prefix+"/"), "/")
	if ns == "boom" {
		panic("store exploded")
	}
	if !s.held[ns] || !strings.Contains(key, "/nodes/src/") {
		return nil
	}
	s.entered.Add(1)
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *holdStore) List(ctx context.Context, p string) ([]objstore.ObjectInfo, error) {
	if err := s.hold(ctx, p); err != nil {
		return nil, err
	}
	return s.Store.List(ctx, p)
}

func (s *holdStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if err := s.hold(ctx, key); err != nil {
		return nil, 0, err
	}
	return s.Store.Get(ctx, key)
}

// addRuns gives f a run r in each namespace, its streams empty.
func addRuns(f *fixture, namespaces ...string) {
	f.runs.mu.Lock()
	defer f.runs.mu.Unlock()
	for _, ns := range namespaces {
		f.runs.runs[ns+"/r"] = topology(ns)
	}
}

func requireBusy(t *testing.T, w *httptest.ResponseRecorder, msg string) {
	t.Helper()
	require.Equal(t, http.StatusServiceUnavailable, w.Code, msg)
	require.Equal(t, "1", w.Header().Get("Retry-After"), msg)
}

// TestReadSlotCap: at most 32 authorised requests do store work at a
// time; the next one is refused at once with 503 and Retry-After, without
// being queued, and a finished request frees its slot.
func TestReadSlotCap(t *testing.T) {
	f := newFixture(t)
	addRuns(f, "n0", "n1", "n2", "n3", "n4")
	s := newHoldStore(f, "n0", "n1", "n2", "n3")
	h := readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	defer close(s.release)

	var held []<-chan *httptest.ResponseRecorder
	for i := range maxInFlight {
		held = append(held, serveAsync(h, runPath(fmt.Sprintf("n%d", i%4), "r")+"/streams", tokGood))
	}
	require.Eventually(t, func() bool { return s.entered.Load() == maxInFlight }, 5*time.Second, time.Millisecond)

	for _, path := range []string{
		runPath("n4", "r") + "/streams",
		runPath("n4", "r") + "/streams/src/out",
		runPath("n4", "r") + "/nodes/agg/checkpoints",
		runPath("n4", "r") + "/nodes/agg/checkpoints/1",
	} {
		requireBusy(t, serveNow(t, h, path, tokGood), path)
	}

	// One finishes; the next is served.
	s.release <- struct{}{}
	require.Eventually(t, func() bool {
		for _, c := range held {
			select {
			case w := <-c:
				require.Equal(t, http.StatusOK, w.Code)
				return true
			default:
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, http.StatusOK, serveNow(t, h, runPath("n4", "r")+"/streams", tokGood).Code)
}

// TestNamespaceSlotCap: one namespace holds at most 8 slots; its 9th
// request is refused while another namespace is served.
func TestNamespaceSlotCap(t *testing.T) {
	f := newFixture(t)
	addRuns(f, "n0")
	s := newHoldStore(f, "n0")
	h := readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	defer close(s.release)

	for range 8 {
		serveAsync(h, runPath("n0", "r")+"/streams", tokGood)
	}
	require.Eventually(t, func() bool { return s.entered.Load() == 8 }, 5*time.Second, time.Millisecond)
	requireBusy(t, serveNow(t, h, runPath("n0", "r")+"/streams/src/out", tokGood), "9th of n0")
	requireBytes(t, serveNow(t, h, readPath("b", "src", "out", ""), tokGood), content("b")["src/out"], 13, false)
}

// TestRefusedCallersHoldNoSlot: callers stuck in their review, or refused
// by it, hold no read slot: a reader the authorizer knows is still served.
func TestRefusedCallersHoldNoSlot(t *testing.T) {
	f := inA(newFixture(t))
	b := &blockingAuthz{release: make(chan struct{})}
	h := readapi.NewHandler(f.store, nil, prefix, f.runs, b.authorize, t.Logf)
	defer close(b.release)

	for range maxInFlight {
		serveAsync(h, runPath("a", "r")+"/streams", "block")
	}
	require.Eventually(t, func() bool { return b.entered.Load() == maxInFlight }, 5*time.Second, time.Millisecond)
	for range 2 * maxInFlight {
		require.Equal(t, http.StatusUnauthorized, serveNow(t, h, runPath("a", "r")+"/streams", tokBad).Code)
	}
	requireBytes(t, serveNow(t, h, readPath("a", "src", "out", ""), tokGood), content("a")["src/out"], 20, false)
}

// TestAuthorizerBusyIs503: an authorizer without room for a fresh review
// has the request refused at once, to be retried.
func TestAuthorizerBusyIs503(t *testing.T) {
	f := newFixture(t)
	authz := func(context.Context, string, string, string) error { return fmt.Errorf("review: %w", readapi.ErrBusy) }
	h := readapi.NewHandler(f.store, nil, prefix, f.runs, authz, t.Logf)
	requireBusy(t, serveNow(t, h, runPath("a", "r")+"/streams", tokGood), "busy authorizer")
	require.Zero(t, f.runs.calls)
}

// TestPanicFreesSlot: a request that panics gives its slots back.
func TestPanicFreesSlot(t *testing.T) {
	f := newFixture(t)
	addRuns(f, "boom")
	s := newHoldStore(f)
	h := readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	for range maxInFlight + 1 {
		func() {
			defer func() { require.NotNil(t, recover(), "the request panics, it is not refused") }()
			req := httptest.NewRequest(http.MethodGet, runPath("boom", "r")+"/streams", nil)
			req.Header.Set("Authorization", "Bearer "+tokGood)
			h.ServeHTTP(httptest.NewRecorder(), req)
		}()
	}
	require.Equal(t, http.StatusOK, serveNow(t, h, runPath("b", "r")+"/streams", tokGood).Code)
}

// gatedStore holds the Get of any key ending in gate until open is closed
// or the request ends, and fails it with failErr when set.
type gatedStore struct {
	objstore.Store
	gate    string
	open    chan struct{}
	reached chan struct{}
	failErr error
	once    sync.Once
	waiting atomic.Int32 // Gets held at the gate
}

func (s *gatedStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, s.gate) {
		s.once.Do(func() { close(s.reached) })
		if s.failErr != nil {
			return nil, 0, s.failErr
		}
		s.waiting.Add(1)
		defer s.waiting.Add(-1)
		select {
		case <-s.open:
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
	}
	return s.Store.Get(ctx, key)
}

func newGatedStore(f *fixture, gate string) *gatedStore {
	return &gatedStore{Store: f.store, gate: gate, open: make(chan struct{}), reached: make(chan struct{})}
}

// secondSegment is the key suffix of the second 4-byte segment of a/src/out.
const secondSegment = "00000000000000000004.seg"

// TestReadStreamsSegments: the bytes of the first segment reach the client
// while the second is still being fetched.
func TestReadStreamsSegments(t *testing.T) {
	f := inA(newFixture(t))
	s := newGatedStore(f, secondSegment)
	srv := httptest.NewServer(readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, t.Logf))
	defer srv.Close()

	type answer struct {
		resp  *http.Response
		first []byte
		err   error
	}
	got := make(chan answer, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+readPath("a", "src", "out", "limit=20"), nil)
		req.Header.Set("Authorization", "Bearer "+tokGood)
		resp, err := srv.Client().Do(req)
		if err != nil {
			got <- answer{err: err}
			return
		}
		first := make([]byte, segBytes)
		_, err = io.ReadFull(resp.Body, first)
		got <- answer{resp: resp, first: first, err: err}
	}()
	var a answer
	select {
	case a = <-got:
	case <-time.After(5 * time.Second):
		close(s.open)
		t.Fatal("the first segment did not reach the client while the second was being fetched")
	}
	require.NoError(t, a.err)
	defer a.resp.Body.Close()
	want := content("a")["src/out"]
	require.Equal(t, http.StatusOK, a.resp.StatusCode)
	require.Equal(t, "20", a.resp.Header.Get(names.HeaderReleased))
	require.Equal(t, "false", a.resp.Header.Get(names.HeaderSealed))
	require.Equal(t, int64(20), a.resp.ContentLength)
	require.Equal(t, want[:segBytes], a.first)

	close(s.open)
	rest, err := io.ReadAll(a.resp.Body)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want[segBytes:], rest))
}

// TestStoreFailureMidStreamIsDetectable: when the store fails after the
// first bytes went out, the client sees an incomplete body, never a
// complete-looking 200; the cause is logged.
func TestStoreFailureMidStreamIsDetectable(t *testing.T) {
	f := inA(newFixture(t))
	s := newGatedStore(f, secondSegment)
	s.failErr = errors.New("bucket\nmelted")
	logs := &logBuf{}
	srv := httptest.NewServer(readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, logs.logf))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+readPath("a", "src", "out", "limit=20"), nil)
	req.Header.Set("Authorization", "Bearer "+tokGood)
	resp, err := srv.Client().Do(req)
	if err == nil {
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var body []byte
		body, err = io.ReadAll(resp.Body)
		require.Less(t, len(body), 20)
	}
	require.Error(t, err, "a short body must not look complete")
	require.Eventually(t, func() bool {
		for _, l := range logs.all() {
			if strings.Contains(l, `"bucket\nmelted"`) {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond, "%q", logs.all())
}

// TestDisconnectFreesSlot: a client that goes away mid-read frees its
// slot.
func TestDisconnectFreesSlot(t *testing.T) {
	f := inA(newFixture(t))
	s := newGatedStore(f, secondSegment)
	h := readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, t.Logf)
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer close(s.open)

	for range 7 {
		serveAsync(h, readPath("a", "src", "out", ""), tokGood)
	}
	require.Eventually(t, func() bool { return s.waiting.Load() == 7 }, 5*time.Second, time.Millisecond)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // before srv.Close, which waits for the handler
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+readPath("a", "src", "out", "limit=20"), nil)
		req.Header.Set("Authorization", "Bearer "+tokGood)
		if resp, err := srv.Client().Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	// The 8th is mid-read: its first segment is out, the second being
	// fetched.
	require.Eventually(t, func() bool { return s.waiting.Load() == 8 }, 5*time.Second, time.Millisecond)
	requireBusy(t, serveNow(t, h, runPath("a", "r")+"/streams", tokGood), "a's 9th")
	cancel()

	require.Eventually(t, func() bool {
		return serveNow(t, h, runPath("a", "r")+"/streams", tokGood).Code == http.StatusOK
	}, 5*time.Second, 10*time.Millisecond)
}

// TestSlowReaderFreesSlot: a reader that stops reading has its request
// ended at the write deadline, and its slot freed.
func TestSlowReaderFreesSlot(t *testing.T) {
	f := inA(newFixture(t))
	h := readapi.NewHandlerWriteTimeout(f.store, prefix, f.runs, f.authz.authorize, t.Logf, time.Second)
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Eight readers of 16 MiB each that read nothing past the headers.
	for range 8 {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+readPath("a", "big", "out", "limit=16777216"), nil)
		req.Header.Set("Authorization", "Bearer "+tokGood)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		defer resp.Body.Close()
	}
	requireBusy(t, serveNow(t, h, runPath("a", "r")+"/streams", tokGood), "a's 9th")
	require.Eventually(t, func() bool {
		return serveNow(t, h, runPath("a", "r")+"/streams", tokGood).Code == http.StatusOK
	}, 10*time.Second, 50*time.Millisecond, "the stalled reads end at their write deadline")
}

// TestServerErrorsAreLogged: a 500 logs its cause, quoted, once.
func TestServerErrorsAreLogged(t *testing.T) {
	f := inA(newFixture(t))
	logs := &logBuf{}
	h := readapi.NewHandler(f.store, nil, prefix, f.runs, f.authz.authorize, logs.logf)
	f.mem.FailNext("list", 1, errors.New("list\tfailed"))
	req := httptest.NewRequest(http.MethodGet, runPath("a", "r")+"/streams", nil)
	req.Header.Set("Authorization", "Bearer "+tokGood)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	lines := logs.all()
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], `list\tfailed`)
	require.NotContains(t, lines[0], tokGood)

	// A refusal or a missing run is not a server error and is not logged.
	require.Equal(t, http.StatusNotFound, serveNow(t, h, runPath("a", "nope")+"/streams", tokGood).Code)
	require.Equal(t, http.StatusForbidden, serveNow(t, h, runPath("a", "r")+"/streams", tokForbidden).Code)
	require.Len(t, logs.all(), 1)
}

// TestSlowCheckpointReaderFreesSlot: a reader that stops reading a large
// checkpoint has its request ended at the write deadline, and its slot and
// its namespace's count freed. Every route that holds a slot writes under
// the deadline, not only stream reads.
func TestSlowCheckpointReaderFreesSlot(t *testing.T) {
	f := inA(newFixture(t))
	// Larger than any checkpoint SaveCheckpoint writes (about 350 KiB at
	// most), so that it cannot fit the socket buffers on any test host;
	// the handler serves the object as stored.
	big := []byte(`{"state":"` + strings.Repeat("x", 16<<20) + `"}`)
	must(f.mem.PutIfAbsent(context.Background(), stream.CheckpointKey(prefix, "a", "uid-a", "agg", 9), big, wire.CRC32C(big)))
	h := readapi.NewHandlerWriteTimeout(f.store, prefix, f.runs, f.authz.authorize, t.Logf, time.Second)
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Eight readers of a 16 MiB checkpoint that read nothing past the
	// headers.
	for range 8 {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+runPath("a", "r")+"/nodes/agg/checkpoints/9", nil)
		req.Header.Set("Authorization", "Bearer "+tokGood)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		defer resp.Body.Close()
	}
	// (The streams list would read the stored checkpoint, which is not a
	// valid one; a stream read does not.)
	requireBusy(t, serveNow(t, h, readPath("a", "src", "out", ""), tokGood), "a's 9th")
	require.Eventually(t, func() bool {
		return serveNow(t, h, readPath("a", "src", "out", ""), tokGood).Code == http.StatusOK
	}, 10*time.Second, 50*time.Millisecond, "the stalled checkpoint reads end at their write deadline")
}

// TestUnavailableIsRetried: an authorizer or a run lookup that cannot
// answer now is a 503 with Retry-After, like every refusal for want of
// room.
func TestUnavailableIsRetried(t *testing.T) {
	f := newFixture(t)
	requireBusy(t, f.get(t, runPath("a", "r")+"/streams", tokDown), "authorizer unavailable")
	requireBusy(t, f.get(t, runPath("a", "down")+"/streams", tokGood), "lookup unavailable")
}

// TestParallelFailureMidStreamIsDetectable: a parallel port's read that
// fails after its first bytes went out ends in a body shorter than its
// Content-Length, which the client sees as an error, and gives its slot
// back.
func TestParallelFailureMidStreamIsDetectable(t *testing.T) {
	f := inA(newParallelFixture(t))
	// The second part of batch 200 of emb/out: "fgh", after "abc" and "de".
	s := newGatedStore(f, "00000000000000000200/s2-a1-0/out/00000000000000000001.part")
	s.failErr = errors.New("part\nmelted")
	logs := &logBuf{}
	srv := httptest.NewServer(readapi.NewHandler(s, nil, prefix, f.runs, f.authz.authorize, logs.logf))
	defer srv.Close()

	for range maxInFlight + 1 {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+parPath("out", ""), nil)
		req.Header.Set("Authorization", "Bearer "+tokGood)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, int64(9), resp.ContentLength)
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.Error(t, err, "a short body must not look complete")
		require.Equal(t, "abcde", string(body))
	}
	require.Eventually(t, func() bool {
		for _, l := range logs.all() {
			if strings.Contains(l, `part\nmelted`) {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond, "%q", logs.all())
	// Every aborted request gave its slot back.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+parPath("err", ""), nil)
	req.Header.Set("Authorization", "Bearer "+tokGood)
	resp, err := srv.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "xy", string(body))
}
