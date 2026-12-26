package readapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const prefix = "root"

// access is one key or prefix the handler asked the store for, during a
// request for namespace ns.
type access struct{ ns, key string }

// allAccesses gathers the accesses of every test's requests; TestMain
// checks them all against the namespace of their request.
var (
	allMu       sync.Mutex
	allAccesses []access
)

func TestMain(m *testing.M) {
	code := m.Run()
	allMu.Lock()
	for _, a := range allAccesses {
		if !strings.HasPrefix(a.key, prefix+"/"+a.ns+"/") {
			fmt.Fprintf(os.Stderr, "a request for namespace %q read %q\n", a.ns, a.key)
			code = 1
		}
	}
	allMu.Unlock()
	os.Exit(code)
}

// recordingStore records every Get, Head and List with the namespace of the
// request being served.
type recordingStore struct {
	objstore.Store
	mu   sync.Mutex
	ns   string
	seen []access
}

func (s *recordingStore) record(key string) {
	s.mu.Lock()
	a := access{s.ns, key}
	s.seen = append(s.seen, a)
	s.mu.Unlock()
	allMu.Lock()
	allAccesses = append(allAccesses, a)
	allMu.Unlock()
}

func (s *recordingStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.record(key)
	return s.Store.Get(ctx, key)
}

func (s *recordingStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	s.record(key)
	return s.Store.Head(ctx, key)
}

func (s *recordingStore) List(ctx context.Context, p string) ([]objstore.ObjectInfo, error) {
	s.record(p)
	return s.Store.List(ctx, p)
}

func (s *recordingStore) ListPages(ctx context.Context, p, after string, fn func([]objstore.ObjectInfo) error) error {
	s.record(p)
	return s.Store.ListPages(ctx, p, after, fn)
}

func (s *recordingStore) accesses() []access {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]access(nil), s.seen...)
}

// fakeRuns maps "<namespace>/<name>" to a topology.
type fakeRuns struct {
	mu    sync.Mutex
	runs  map[string]coord.RunTopology
	calls int
}

func (f *fakeRuns) Lookup(_ context.Context, namespace, name string) (coord.RunTopology, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if name == "down" {
		return coord.RunTopology{}, fmt.Errorf("cache: %w", coord.ErrUnavailable)
	}
	rt, ok := f.runs[namespace+"/"+name]
	if !ok {
		return coord.RunTopology{}, readapi.ErrNoRun
	}
	return rt, nil
}

// Tokens the fake authorizer knows.
const (
	tokGood      = "good"
	tokForbidden = "forbidden"
	tokBad       = "bad"
	tokDown      = "down"
)

type authzCall struct{ token, ns, run string }

type fakeAuthz struct {
	mu    sync.Mutex
	calls []authzCall
}

func (f *fakeAuthz) authorize(_ context.Context, token, namespace, run string) error {
	f.mu.Lock()
	f.calls = append(f.calls, authzCall{token, namespace, run})
	f.mu.Unlock()
	switch token {
	case tokGood:
		return nil
	case tokForbidden:
		return readapi.ErrForbidden
	case tokDown:
		return fmt.Errorf("review: %w", coord.ErrUnavailable)
	}
	return readapi.ErrUnauthenticated
}

func (f *fakeAuthz) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

const (
	segBytes = 4
	bigLen   = 16<<20 + 5
)

// topology is the run named r in namespace ns.
func topology(ns string) coord.RunTopology {
	rt := coord.RunTopology{Namespace: ns, RunUID: "uid-" + ns, Nodes: []coord.NodeSpec{
		{ID: "src", Mode: stream.ModeReplay, Outputs: []string{"out"}},
		{ID: "agg", Mode: stream.ModeCheckpoint, Outputs: []string{"out", "err"},
			Input: &coord.EdgeRef{Node: "src", Port: "out"}},
		{ID: "fin", Mode: stream.ModeAtomic, Outputs: []string{"out"},
			Input: &coord.EdgeRef{Node: "agg", Port: "out"}},
		{ID: "sink", Mode: stream.ModeReplay, Input: &coord.EdgeRef{Node: "fin", Port: "out"}},
	}}
	if ns == "a" {
		rt.Nodes = append(rt.Nodes, coord.NodeSpec{ID: "big", Mode: stream.ModeReplay, Outputs: []string{"out"}})
	}
	return rt
}

// content is what a namespace's streams hold; b's differ from a's.
func content(ns string) map[string][]byte {
	fill := func(n int, seed byte) []byte {
		p := make([]byte, n)
		for i := range p {
			p[i] = seed + byte(i*7)
		}
		return p
	}
	seed := byte(1)
	srcLen := 20
	if ns == "b" {
		seed, srcLen = 101, 13
	}
	c := map[string][]byte{
		"src/out": fill(srcLen, seed),
		"agg/out": fill(9, seed+1),
		"agg/err": fill(2, seed+2),
		"fin/out": fill(7, seed+3),
	}
	if ns == "a" {
		c["big/out"] = fill(bigLen, seed+4)
	}
	return c
}

type fixture struct {
	mem   *objstore.Mem
	cache *segcache.Cache // the coordinator's, empty unless a test adds to it
	store *recordingStore
	runs  *fakeRuns
	authz *fakeAuthz
	h     http.Handler
}

var (
	baseOnce sync.Once
	baseMem  *objstore.Mem
)

// base writes both namespaces' runs through real Logs, once.
func base(t *testing.T) *objstore.Mem {
	baseOnce.Do(func() {
		ctx := context.Background()
		mem := objstore.NewMem()
		for _, ns := range []string{"a", "b"} {
			rt, c := topology(ns), content(ns)
			for _, n := range rt.Nodes {
				for _, p := range n.Outputs {
					opts := stream.Options{SegmentBytes: segBytes}
					if n.ID == "big" {
						opts.SegmentBytes = 1 << 20
					}
					k := stream.Key{Namespace: ns, RunUID: rt.RunUID, Node: n.ID, Port: p}
					l, err := stream.Open(ctx, mem, prefix, k, n.Mode, opts)
					must(err)
					must(l.StartEpoch(ctx, 1, 0))
					must(l.Append(0, c[n.ID+"/"+p]))
					must(l.Flush(ctx))
					if n.ID == "fin" {
						must(l.Seal(ctx))
					}
					must(l.Close())
				}
			}
			for seq, out := range []map[string]uint64{{"out": 3, "err": 0}, {"out": 5, "err": 0}} {
				must(stream.SaveCheckpoint(ctx, mem, prefix, ns, rt.RunUID, "agg",
					stream.Checkpoint{Seq: uint64(seq + 1), Epoch: 1, Out: out, State: json.RawMessage(`{"ns":"` + ns + `"}`)}))
			}
		}
		baseMem = mem
	})
	require.NotNil(t, baseMem)
	return baseMem
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	// Each fixture gets its own copy, so FailNext does not leak between
	// tests.
	mem := objstore.NewMem()
	src := base(t)
	objs, err := src.List(context.Background(), "")
	require.NoError(t, err)
	for _, o := range objs {
		data, crc, err := src.Get(context.Background(), o.Key)
		require.NoError(t, err)
		require.NoError(t, mem.PutIfAbsent(context.Background(), o.Key, data, crc))
	}
	f := &fixture{mem: mem, cache: segcache.New(1<<20, nil), store: &recordingStore{Store: mem}, authz: &fakeAuthz{}, runs: &fakeRuns{runs: map[string]coord.RunTopology{
		"a/r": topology("a"),
		"b/r": topology("b"),
		// A run whose topology names another namespace's run: keys still
		// come from the namespace of the URL.
		"a/evil": {Namespace: "b", RunUID: "uid-b", Nodes: topology("b").Nodes},
	}}}
	f.h = readapi.NewHandler(f.store, f.cache, prefix, f.runs, f.authz.authorize, t.Logf)
	return f
}

// get serves GET path with token (none when empty).
func (f *fixture) get(t *testing.T, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	return f.do(t, http.MethodGet, path, token)
}

func (f *fixture) do(t *testing.T, method, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	ns := ""
	if rest, ok := strings.CutPrefix(path, names.ReadAPIPrefix+"/namespaces/"); ok {
		ns, _, _ = strings.Cut(rest, "/")
	}
	f.store.mu.Lock()
	f.store.ns = ns
	f.store.mu.Unlock()
	w := httptest.NewRecorder()
	f.h.ServeHTTP(w, req)
	return w
}

func runPath(ns, run string) string {
	return names.ReadAPIPrefix + "/namespaces/" + ns + "/runs/" + run
}

type streamEntry struct {
	Node     string `json:"node"`
	Port     string `json:"port"`
	Mode     string `json:"mode"`
	Length   uint64 `json:"length"`
	Released uint64 `json:"released"`
	Sealed   bool   `json:"sealed"`
}

func TestListStreams(t *testing.T) {
	f := newFixture(t)
	w := f.get(t, runPath("a", "r")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var got struct{ Streams []streamEntry }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, []streamEntry{
		{"src", "out", "replay", 20, 20, false},
		{"agg", "out", "checkpoint", 9, 5, false},
		{"agg", "err", "checkpoint", 2, 0, false},
		{"fin", "out", "atomic", 7, 7, true},
		{"big", "out", "replay", bigLen, bigLen, false},
	}, got.Streams)

	w = f.get(t, runPath("b", "r")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, streamEntry{"src", "out", "replay", 13, 13, false}, got.Streams[0])
	require.Len(t, got.Streams, 4)
}

func readPath(ns, node, port, query string) string {
	p := runPath(ns, "r") + "/streams/" + node + "/" + port
	if query != "" {
		p += "?" + query
	}
	return p
}

func requireBytes(t *testing.T, w *httptest.ResponseRecorder, want []byte, released uint64, sealed bool) {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/octet-stream", w.Header().Get("Content-Type"))
	require.Equal(t, strconv.FormatUint(released, 10), w.Header().Get(names.HeaderReleased))
	require.Equal(t, strconv.FormatBool(sealed), w.Header().Get(names.HeaderSealed))
	require.True(t, bytes.Equal(want, w.Body.Bytes()), "got %d bytes, want %d", w.Body.Len(), len(want))
}

func TestReadRange(t *testing.T) {
	f := newFixture(t)
	a, b := content("a"), content("b")
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=3&limit=10"), tokGood), a["src/out"][3:13], 20, false)
	requireBytes(t, f.get(t, readPath("a", "src", "out", ""), tokGood), a["src/out"], 20, false)
	requireBytes(t, f.get(t, readPath("b", "src", "out", "offset=1&limit=5"), tokGood), b["src/out"][1:6], 13, false)
	// Never beyond released, though the stream holds more.
	requireBytes(t, f.get(t, readPath("a", "agg", "out", "offset=2&limit=100"), tokGood), a["agg/out"][2:5], 5, false)
	requireBytes(t, f.get(t, readPath("a", "fin", "out", "offset=6"), tokGood), a["fin/out"][6:], 7, true)
	// limit=0 is a valid request for no bytes.
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=4&limit=0"), tokGood), nil, 20, false)
}

// TestReadFetchesOnlyOverlappingSegments: a range read fetches the
// segments that overlap the range and no other.
func TestReadFetchesOnlyOverlappingSegments(t *testing.T) {
	f := newFixture(t)
	// Segments of 4 bytes: [5, 11) overlaps [4,8) and [8,12).
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=5&limit=6"), tokGood), content("a")["src/out"][5:11], 20, false)
	var gets []string
	for _, a := range f.store.accesses() {
		if strings.HasSuffix(a.key, ".seg") {
			gets = append(gets, a.key[strings.LastIndex(a.key, "/")+1:])
		}
	}
	require.Equal(t, []string{"00000000000000000004.seg", "00000000000000000008.seg"}, gets)
}

func TestReadAtReleasedIsEmpty(t *testing.T) {
	f := newFixture(t)
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=20"), tokGood), nil, 20, false)
	requireBytes(t, f.get(t, readPath("a", "agg", "err", ""), tokGood), nil, 0, false)
	requireBytes(t, f.get(t, readPath("a", "agg", "out", "offset=5"), tokGood), nil, 5, false)
}

func TestOffsetBeyondReleasedIs416(t *testing.T) {
	f := newFixture(t)
	w := f.get(t, readPath("a", "src", "out", "offset=21"), tokGood)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, w.Code)
	require.Equal(t, "20", w.Header().Get(names.HeaderReleased))
	// Stored but not released.
	w = f.get(t, readPath("a", "agg", "out", "offset=6"), tokGood)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, w.Code)
}

func TestLimitIsCapped(t *testing.T) {
	f := newFixture(t)
	big := content("a")["big/out"]
	requireBytes(t, f.get(t, readPath("a", "big", "out", "limit=17000000"), tokGood), big[:16<<20], bigLen, false)
	requireBytes(t, f.get(t, readPath("a", "big", "out", "offset=7"), tokGood), big[7:7+1<<20], bigLen, false)
}

func TestBadNumbersAre400(t *testing.T) {
	f := newFixture(t)
	for _, q := range []string{
		"offset=-1", "offset=x", "offset=18446744073709551616", "offset=", "offset=1.5",
		"limit=-1", "limit=x", "limit=18446744073709551616", "limit=",
	} {
		w := f.get(t, readPath("a", "src", "out", q), tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, q)
	}
	for _, seq := range []string{"x", "-1", "18446744073709551616", "1e3"} {
		w := f.get(t, runPath("a", "r")+"/nodes/agg/checkpoints/"+seq, tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, seq)
	}
}

func TestUnsafeNamesAre400(t *testing.T) {
	f := newFixture(t)
	p := names.ReadAPIPrefix + "/namespaces/"
	for _, path := range []string{
		p + "../runs/r/streams",
		p + "a%2fb/runs/r/streams",
		p + "a%5cb/runs/r/streams",
		p + "/runs/r/streams",
		p + "a/runs/../streams",
		p + "a/runs/a%2fb/streams",
		p + "a/runs//streams",
		p + "a/runs/r/streams/../out",
		p + "a/runs/r/streams/src/..",
		p + "a/runs/r/streams/a%2fb/out",
		p + "a/runs/r/streams/src/a%2f..%2fb",
		p + "a/runs/r/streams//out",
		p + "a/runs/r/streams/src/",
		p + "a/runs/r/nodes/../checkpoints",
		p + "a/runs/r/nodes//checkpoints",
		p + "a/runs/r/nodes/%2e%2e/checkpoints/1",
	} {
		w := f.get(t, path, "")
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		w = f.get(t, path, tokGood)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
	}
	require.Zero(t, f.authz.count(), "a bad name is refused before the token is looked at")
	require.Empty(t, f.store.accesses())
}

func TestNoTokenIs401(t *testing.T) {
	f := newFixture(t)
	path := runPath("a", "r") + "/streams"
	for _, auth := range []string{"", "Bearer", "Bearer ", "Basic Zm9vOmJhcg==", "bearer good"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		w := httptest.NewRecorder()
		f.h.ServeHTTP(w, req)
		require.Equal(t, http.StatusUnauthorized, w.Code, auth)
		require.Equal(t, "Bearer", w.Header().Get("WWW-Authenticate"))
	}
	require.Zero(t, f.authz.count())
	// A token the authorizer does not authenticate.
	w := f.get(t, path, tokBad)
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Equal(t, "Bearer", w.Header().Get("WWW-Authenticate"))
	require.Zero(t, f.runs.calls)
	require.Empty(t, f.store.accesses())
}

func TestForbiddenIs403EvenForMissingRun(t *testing.T) {
	f := newFixture(t)
	for _, path := range []string{
		runPath("a", "r") + "/streams",
		runPath("a", "nope") + "/streams",
		readPath("a", "src", "out", ""),
		runPath("a", "nope") + "/streams/src/out",
		runPath("a", "nope") + "/nodes/agg/checkpoints",
		runPath("a", "r") + "/nodes/agg/checkpoints/1",
	} {
		w := f.get(t, path, tokForbidden)
		require.Equal(t, http.StatusForbidden, w.Code, path)
	}
	require.Zero(t, f.runs.calls, "the run is not looked up for a caller without access")
	require.Empty(t, f.store.accesses())
	require.Equal(t, authzCall{tokForbidden, "a", "nope"}, f.authz.calls[1])
}

func TestUnknownRunIs404(t *testing.T) {
	f := newFixture(t)
	for _, path := range []string{
		runPath("a", "nope") + "/streams",
		runPath("a", "nope") + "/streams/src/out",
		runPath("a", "nope") + "/nodes/agg/checkpoints",
		runPath("a", "r") + "/streams/zzz/out",
		runPath("a", "r") + "/streams/src/zzz",
		runPath("a", "r") + "/streams/sink/out",
		runPath("a", "r") + "/nodes/zzz/checkpoints",
		runPath("a", "r") + "/nodes/zzz/checkpoints/1",
		runPath("a", "r") + "/nodes/agg/checkpoints/9",
		runPath("a", "r") + "/other",
		names.ReadAPIPrefix + "/namespaces/a/runs/r",
		names.ReadAPIPrefix + "/other",
	} {
		w := f.get(t, path, tokGood)
		require.Equal(t, http.StatusNotFound, w.Code, path)
	}
}

func TestOnlyGet(t *testing.T) {
	f := newFixture(t)
	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		w := f.do(t, m, runPath("a", "r")+"/streams", tokGood)
		require.Equal(t, http.StatusMethodNotAllowed, w.Code, m)
		require.Equal(t, http.MethodGet, w.Header().Get("Allow"))
	}
	require.Empty(t, f.store.accesses())
}

func TestUnavailableIs503(t *testing.T) {
	f := newFixture(t)
	w := f.get(t, runPath("a", "r")+"/streams", tokDown)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	w = f.get(t, runPath("a", "down")+"/streams", tokGood)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)

	// A failing store is a server error, never a missing object.
	boom := errors.New("boom")
	for _, c := range []struct{ op, path string }{
		{"list", runPath("a", "r") + "/streams"},
		{"list", readPath("a", "src", "out", "")},
		{"get", readPath("a", "src", "out", "")},
		{"get", readPath("a", "fin", "out", "")},
		{"list", runPath("a", "r") + "/nodes/agg/checkpoints"},
		{"get", runPath("a", "r") + "/nodes/agg/checkpoints/1"},
	} {
		f.mem.FailNext(c.op, 1, boom)
		w := f.get(t, c.path, tokGood)
		require.GreaterOrEqual(t, w.Code, 500, "%s %s", c.op, c.path)
		f.mem.FailNext(c.op, 0, nil)
	}
}

func TestNeverReadsOtherNamespace(t *testing.T) {
	f := newFixture(t)
	for _, path := range []string{
		runPath("a", "r") + "/streams",
		readPath("a", "src", "out", ""),
		readPath("a", "agg", "out", "offset=1&limit=2"),
		readPath("a", "fin", "out", ""),
		runPath("a", "r") + "/nodes/agg/checkpoints",
		runPath("a", "r") + "/nodes/agg/checkpoints/2",
		runPath("a", "evil") + "/streams",
		runPath("a", "evil") + "/streams/src/out",
		runPath("a", "evil") + "/nodes/agg/checkpoints",
		runPath("a", "evil") + "/nodes/agg/checkpoints/1",
		runPath("a", "nope") + "/streams",
	} {
		w := f.get(t, path, tokGood)
		require.Less(t, w.Code, 500, path)
	}
	// The evil run's topology names b's run, but nothing of b is read.
	w := f.get(t, runPath("a", "evil")+"/streams", tokGood)
	var got struct{ Streams []streamEntry }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	for _, s := range got.Streams {
		require.Zero(t, s.Length, "%s/%s", s.Node, s.Port)
	}
	w = f.get(t, runPath("a", "evil")+"/nodes/agg/checkpoints/1", tokGood)
	require.Equal(t, http.StatusNotFound, w.Code)

	seen := f.store.accesses()
	require.NotEmpty(t, seen)
	for _, a := range seen {
		require.Equal(t, "a", a.ns)
		require.True(t, strings.HasPrefix(a.key, prefix+"/a/"), a.key)
	}
}

func TestCheckpoints(t *testing.T) {
	f := newFixture(t)
	w := f.get(t, runPath("a", "r")+"/nodes/agg/checkpoints", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	require.JSONEq(t, `{"checkpoints":[1,2]}`, w.Body.String())

	w = f.get(t, runPath("a", "r")+"/nodes/src/checkpoints", tokGood)
	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"checkpoints":[]}`, w.Body.String())

	w = f.get(t, runPath("b", "r")+"/nodes/agg/checkpoints/2", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	stored, _, err := f.mem.Get(context.Background(), stream.CheckpointKey(prefix, "b", "uid-b", "agg", 2))
	require.NoError(t, err)
	require.Equal(t, stored, w.Body.Bytes())
	require.Contains(t, w.Body.String(), `"ns":"b"`)
}

// parallelTopology is the run "par" of namespace a: run r's nodes and a
// parallel node emb reading src.out.
func parallelTopology() coord.RunTopology {
	rt := topology("a")
	rt.Nodes = append(rt.Nodes, coord.NodeSpec{ID: "emb", Outputs: []string{"out", "err"},
		Input:    &coord.EdgeRef{Node: "src", Port: "out"},
		Parallel: &coord.ParallelSpec{MaxReplicas: 4, BatchBytes: 4096, Process: "batch"}})
	return rt
}

// newParallelFixture is newFixture with run a/par, whose parallel node
// emb has released, with batch.Output.Release, "abc", nothing and "de"+"fgh"+"i"
// on out (not sealed) and "xy" and nothing on err (sealed).
func newParallelFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	f.runs.runs["a/par"] = parallelTopology()
	ctx := context.Background()
	k := batch.Key{Prefix: prefix, Namespace: "a", RunUID: "uid-a", Node: "emb"}
	outputs := map[string]*batch.Output{}
	for _, port := range []string{"out", "err"} {
		o, err := batch.OpenOutput(ctx, f.mem, k, port, nil)
		require.NoError(t, err)
		outputs[port] = o
	}
	release := func(port string, in uint64, parts ...string) {
		e := batch.Execution{Slot: int(in % 3), Attempt: 1}
		po := batch.PortOutput{}
		for seq, p := range parts {
			require.NoError(t, batch.PutPart(ctx, f.mem, k, in, e, port, seq, []byte(p)))
			crc := wire.CRC32C([]byte(p))
			po.Parts = append(po.Parts, batch.Part{Len: uint64(len(p)), CRC32C: crc})
			po.CRC32C = wire.CRC32CCombine(po.CRC32C, crc, int64(len(p)))
			po.Bytes += uint64(len(p))
		}
		require.NoError(t, outputs[port].Release(ctx, in, e, po))
	}
	release("out", 0, "abc")
	release("out", 100)
	release("out", 200, "de", "fgh", "i")
	release("err", 0, "xy")
	release("err", 100)
	require.Equal(t, uint64(2), outputs["err"].End())
	require.NoError(t, batch.Seal(ctx, f.mem, k, "err", outputs["err"]))
	return f
}

func parPath(port, query string) string {
	p := runPath("a", "par") + "/streams/emb/" + port
	if query != "" {
		p += "?" + query
	}
	return p
}

func TestParallelPortIsListedAndRead(t *testing.T) {
	f := newParallelFixture(t)
	w := f.get(t, runPath("a", "par")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got struct{ Streams []streamEntry }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Len(t, got.Streams, 7)
	require.Equal(t, []streamEntry{
		{"emb", "out", "parallel", 9, 9, false},
		{"emb", "err", "parallel", 2, 2, true},
	}, got.Streams[5:])

	// A range across two batches, and across parts of the second.
	requireBytes(t, f.get(t, parPath("out", "offset=2&limit=4"), tokGood), []byte("cdef"), 9, false)
	requireBytes(t, f.get(t, parPath("out", ""), tokGood), []byte("abcdefghi"), 9, false)
	requireBytes(t, f.get(t, parPath("err", ""), tokGood), []byte("xy"), 2, true)
	requireBytes(t, f.get(t, parPath("out", "offset=9"), tokGood), nil, 9, false)
	requireBytes(t, f.get(t, parPath("err", "offset=2"), tokGood), nil, 2, true)
	requireBytes(t, f.get(t, parPath("out", "offset=3&limit=0"), tokGood), nil, 9, false)

	// Beyond the released length: as for any stream.
	w = f.get(t, parPath("out", "offset=10"), tokGood)
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, w.Code)
	require.Equal(t, "9", w.Header().Get(names.HeaderReleased))
	require.Equal(t, "false", w.Header().Get(names.HeaderSealed))
	w = f.get(t, runPath("a", "par")+"/streams/emb/nope", tokGood)
	require.Equal(t, http.StatusNotFound, w.Code)

	// Only the parts overlapping the range are fetched.
	before := len(f.store.accesses())
	requireBytes(t, f.get(t, parPath("out", "offset=5&limit=3"), tokGood), []byte("fgh"), 9, false)
	var parts []string
	for _, a := range f.store.accesses()[before:] {
		if strings.HasSuffix(a.key, ".part") {
			parts = append(parts, strings.TrimPrefix(a.key, prefix+"/a/runs/uid-a/nodes/emb/batches/out/"))
		}
	}
	require.Equal(t, []string{"00000000000000000200/s2-a1-0/out/00000000000000000001.part"}, parts)

	// "parallel" is no stream mode: the store-alone reader of streams
	// refuses it.
	_, err := stream.StoredNode(context.Background(), f.mem, prefix, "a", "uid-a", "emb", []string{"out", "err"}, stream.Mode(names.ModeParallel))
	require.Error(t, err)

	// A parallel node has no checkpoints.
	w = f.get(t, runPath("a", "par")+"/nodes/emb/checkpoints", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"checkpoints":[]}`, w.Body.String())
	w = f.get(t, runPath("a", "par")+"/nodes/emb/checkpoints/1", tokGood)
	require.Equal(t, http.StatusNotFound, w.Code)
}

// TestParallelPortCorruptPartIs500: a part that does not match its
// release record is a server error, never bytes.
func TestParallelPortCorruptPartIs500(t *testing.T) {
	f := newParallelFixture(t)
	ctx := context.Background()
	k := batch.Key{Prefix: prefix, Namespace: "a", RunUID: "uid-a", Node: "emb"}
	key := batch.PartKey(k, 0, batch.Execution{Slot: 0, Attempt: 1}, "out", 0)
	require.NoError(t, f.mem.Delete(ctx, key))
	require.NoError(t, f.mem.PutIfAbsent(ctx, key, []byte("ABC"), wire.CRC32C([]byte("ABC"))))
	w := f.get(t, parPath("out", "limit=2"), tokGood)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.NotContains(t, w.Body.String(), "ABC")
}

// TestNonParallelUnchanged: in a run with a parallel node, every other
// node answers exactly as in the same run without it, with the same store
// requests.
func TestNonParallelUnchanged(t *testing.T) {
	f := newParallelFixture(t)
	queries := []string{
		readPath("a", "src", "out", "offset=3&limit=10"),
		readPath("a", "agg", "out", "offset=2&limit=100"),
		readPath("a", "agg", "err", ""),
		readPath("a", "fin", "out", "offset=6"),
		readPath("a", "src", "out", "offset=21"),
		readPath("a", "agg", "out", "offset=6"),
		readPath("a", "big", "out", "offset=7"),
		runPath("a", "r") + "/streams/src/nope",
		runPath("a", "r") + "/nodes/agg/checkpoints",
		runPath("a", "r") + "/nodes/agg/checkpoints/2",
		runPath("a", "r") + "/nodes/src/checkpoints",
	}
	for _, q := range queries {
		before := len(f.store.accesses())
		want := f.get(t, q, tokGood)
		wantAccesses := f.store.accesses()[before:]
		before = len(f.store.accesses())
		par := strings.Replace(q, "/runs/r/", "/runs/par/", 1)
		got := f.get(t, par, tokGood)
		require.Equal(t, want.Code, got.Code, q)
		require.Equal(t, want.Header(), got.Header(), q)
		require.True(t, bytes.Equal(want.Body.Bytes(), got.Body.Bytes()), q)
		require.Equal(t, wantAccesses, f.store.accesses()[before:], q)
	}

	w := f.get(t, runPath("a", "r")+"/streams", tokGood)
	var want, got struct{ Streams []streamEntry }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &want))
	w = f.get(t, runPath("a", "par")+"/streams", tokGood)
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, want.Streams, got.Streams[:len(want.Streams)])
}

// fetched lists the objects with suffix ext the store was asked for, from
// access first on.
func (f *fixture) fetched(first int, ext string) []string {
	var keys []string
	for _, a := range f.store.accesses()[first:] {
		if strings.HasSuffix(a.key, ext) {
			keys = append(keys, a.key)
		}
	}
	return keys
}

// TestReadUsesTheCacheForHitsOnly: a read of an object the coordinator's
// cache holds asks the store nothing for it; a read of one it does not
// hold fetches it from the store and leaves the cache as it was.
func TestReadUsesTheCacheForHitsOnly(t *testing.T) {
	ctx := context.Background()
	f := newParallelFixture(t)
	src := stream.Key{Namespace: "a", RunUID: "uid-a", Node: "src", Port: "out"}
	hot, cold := stream.SegmentKey(prefix, src, 1, 4), stream.SegmentKey(prefix, src, 1, 8)
	data, _, err := f.mem.Get(ctx, hot)
	require.NoError(t, err)
	f.cache.Add(hot, data)
	k := batch.Key{Prefix: prefix, Namespace: "a", RunUID: "uid-a", Node: "emb"}
	part := batch.PartKey(k, 200, batch.Execution{Slot: 2, Attempt: 1}, "out", 1)
	data, _, err = f.mem.Get(ctx, part)
	require.NoError(t, err)
	f.cache.Add(part, data)
	kept := f.cache.Bytes()

	before := len(f.store.accesses())
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=4&limit=4"), tokGood), content("a")["src/out"][4:8], 20, false)
	requireBytes(t, f.get(t, parPath("out", "offset=5&limit=3"), tokGood), []byte("fgh"), 9, false)
	require.Empty(t, f.fetched(before, ".seg"))
	require.Empty(t, f.fetched(before, ".part"))

	before = len(f.store.accesses())
	requireBytes(t, f.get(t, readPath("a", "src", "out", "offset=8&limit=4"), tokGood), content("a")["src/out"][8:12], 20, false)
	requireBytes(t, f.get(t, parPath("out", "offset=8&limit=1"), tokGood), []byte("i"), 9, false)
	require.Equal(t, []string{cold}, f.fetched(before, ".seg"))
	require.Len(t, f.fetched(before, ".part"), 1)
	require.Equal(t, kept, f.cache.Bytes())
	_, ok := f.cache.Peek(cold)
	require.False(t, ok)
}

// After the retention sweep has deleted a run that has ended, the read API
// answers 404 for it, as for an unknown run: a Run that is terminal and
// whose prefix holds no object. Before, it answers as for any run; a run
// that has not ended is answered as before even with nothing stored.
func TestDeletedRunIs404(t *testing.T) {
	f := newFixture(t)
	ended := topology("a")
	ended.Ended = true
	f.runs.mu.Lock()
	f.runs.runs["a/r"] = ended
	f.runs.runs["a/new"] = coord.RunTopology{Namespace: "a", RunUID: "uid-new", Nodes: topology("a").Nodes}
	f.runs.mu.Unlock()
	paths := []string{
		runPath("a", "r") + "/streams",
		readPath("a", "src", "out", ""),
		runPath("a", "r") + "/nodes/agg/checkpoints",
		runPath("a", "r") + "/nodes/agg/checkpoints/1",
	}
	for _, p := range paths {
		w := f.get(t, p, tokGood)
		require.Equal(t, http.StatusOK, w.Code, "%s: %s", p, w.Body.String())
	}

	// The sweep deletes everything under the run's prefix.
	ctx := context.Background()
	runDir := coord.RunPrefix(prefix, "a", "uid-a")
	objs, err := f.mem.List(ctx, runDir)
	require.NoError(t, err)
	require.NotEmpty(t, objs)
	for _, o := range objs {
		require.NoError(t, f.mem.Delete(ctx, o.Key))
	}
	lists := f.mem.Calls(objstore.OpList)
	for _, p := range paths {
		w := f.get(t, p, tokGood)
		require.Equal(t, http.StatusNotFound, w.Code, "%s: %s", p, w.Body.String())
	}
	require.Equal(t, lists+len(paths), f.mem.Calls(objstore.OpList), "one listing per request")

	// A run that has not ended and has stored nothing yet is not gone.
	w := f.get(t, runPath("a", "new")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	// Nor is the other namespace's run.
	w = f.get(t, runPath("b", "r")+"/streams", tokGood)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}
