package query

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeCoordinator serves the read API's history routes from a map of keys
// (relative to the store prefix, history/…) to bytes, pageSize keys a
// page, and counts the object reads of each key.
type fakeCoordinator struct {
	mu       sync.Mutex
	objects  map[string][]byte
	reads    map[string]int
	pageSize int
	token    string
	busy     map[string]int // key → how many reads answer 503 first
	tooLarge map[string]bool
	broken   map[string]bool // keys always answered 500
}

func newFakeCoordinator(t *testing.T) (*fakeCoordinator, *httptest.Server) {
	f := &fakeCoordinator{objects: map[string][]byte{}, reads: map[string]int{}, pageSize: 1000,
		token: "tok", busy: map[string]int{}, tooLarge: map[string]bool{}, broken: map[string]bool{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeCoordinator) put(key string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[key] = data
}

func (f *fakeCoordinator) del(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.objects, key)
}

func (f *fakeCoordinator) readsOf(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads[key]
}

func (f *fakeCoordinator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	switch r.URL.Path {
	case "/read/v1/history/list":
		prefix, after := q.Get("prefix"), q.Get("after")
		var keys []string
		for k := range f.objects {
			if strings.HasPrefix(k, prefix) && k > after {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		next := ""
		if len(keys) > f.pageSize {
			keys = keys[:f.pageSize]
			next = keys[len(keys)-1]
		}
		type obj struct {
			Key  string `json:"key"`
			Size int64  `json:"size"`
		}
		out := struct {
			Objects []obj  `json:"objects"`
			Next    string `json:"next"`
		}{Objects: []obj{}, Next: next}
		for _, k := range keys {
			out.Objects = append(out.Objects, obj{k, int64(len(f.objects[k]))})
		}
		_ = json.NewEncoder(w).Encode(out)
	case "/read/v1/history/object":
		key := q.Get("key")
		if f.busy[key] > 0 {
			f.busy[key]--
			w.Header().Set("Retry-After", "1")
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		if f.broken[key] {
			f.reads[key]++
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		if f.tooLarge[key] {
			http.Error(w, "too large", http.StatusUnprocessableEntity)
			return
		}
		data, ok := f.objects[key]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		f.reads[key]++
		_, _ = w.Write(data)
	default:
		http.NotFound(w, r)
	}
}

// testMirror returns a mirror of srv into a temporary cache, whose
// changes are recorded in the returned slices, at time now.
type recorder struct {
	added, removed []string
}

func testMirror(t *testing.T, srv *httptest.Server, now time.Time) (*Mirror, *recorder) {
	t.Helper()
	dir := t.TempDir()
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := NewClient(srv.URL, tok, "")
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	m := &Mirror{Client: c, Dir: dir, Now: func() time.Time { return now },
		Apply: func(added, removed []string) error {
			rec.added = append(rec.added, added...)
			rec.removed = append(rec.removed, removed...)
			return nil
		}}
	m.retryBase = time.Millisecond
	m.keyRetry = time.Nanosecond
	return m, rec
}

func exists(t *testing.T, m *Mirror, key string) bool {
	t.Helper()
	_, err := os.Stat(m.Path(key))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return err == nil
}

func TestMirrorFetchesNewOnly(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	f.pageSize = 2 // three pages
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	k1 := "history/runs/day=2026-12-10/u1/00000000000000000001.json"
	k2 := "history/runs/day=2026-12-09/u2/00000000000000000002.json"
	pq := "history/runs/compact/day=2026-12-01/hour=03-part-0.parquet"
	mint := "history/mints/day=2026-12-10/c-1.ndjson"
	mpq := "history/mints/compact/day=2026-12-01/hour=03-part-0.parquet"
	f.put(k1, []byte(`{"uid":"u1"}`))
	f.put(k2, []byte(`{"uid":"u2"}`))
	f.put(pq, []byte("PAR1"))
	f.put(mint, []byte(`{}`))
	f.put(mpq, []byte("PAR1"))
	f.put("history/index/uid/u1/00000000000000000001", nil)             // ignored: not runs or mints
	f.put("history/runs/day=2026-12-10/u1/notarecord.txt", []byte("x")) // ignored: no record name
	f.busy[k1] = 2                                                      // 503 twice, then served
	m, rec := testMirror(t, srv, now)
	ctx := context.Background()

	if m.Synced() {
		t.Fatal("synced before the first sync")
	}
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if !m.Synced() {
		t.Fatal("not synced after a clean full sync")
	}
	for _, k := range []string{k1, k2, pq, mint, mpq} {
		if !exists(t, m, k) {
			t.Fatalf("%s not mirrored", k)
		}
		if got := f.readsOf(k); got != 1 {
			t.Fatalf("%s read %d times", k, got)
		}
	}
	if exists(t, m, "history/runs/day=2026-12-10/u1/notarecord.txt") {
		t.Fatal("a key that is no record was mirrored")
	}
	if len(rec.added) != 5 {
		t.Fatalf("added %v", rec.added)
	}
	got, _ := os.ReadFile(m.Path(k1))
	if string(got) != `{"uid":"u1"}` {
		t.Fatalf("k1 holds %q", got)
	}

	// A new record of today, and a new part of yesterday's compaction:
	// only they are read, by a quick sync of today and yesterday.
	k3 := "history/runs/day=2026-12-10/u3/00000000000000000003.json"
	pq2 := "history/runs/compact/day=2026-12-09/hour=05-part-0.parquet"
	f.put(k3, []byte(`{"uid":"u3"}`))
	f.put(pq2, []byte("PAR1"))
	rec.added = nil
	if err := m.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if len(rec.added) != 2 || !exists(t, m, k3) || !exists(t, m, pq2) {
		t.Fatalf("added %v", rec.added)
	}
	for _, k := range []string{k1, k2, pq, mint, mpq, k3, pq2} {
		if got := f.readsOf(k); got != 1 {
			t.Fatalf("%s read %d times", k, got)
		}
	}
	// A quick sync does not look at older days.
	old := "history/runs/day=2026-12-01/u4/00000000000000000004.json"
	f.put(old, []byte(`{"uid":"u4"}`))
	if err := m.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, old) {
		t.Fatal("a quick sync read a day before yesterday")
	}
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if !exists(t, m, old) {
		t.Fatal("a full sync missed a day before yesterday")
	}
}

func TestMirrorSkipsTooLarge(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	big := "history/runs/compact/day=2026-12-10/hour=01-part-0.parquet"
	f.put(big, []byte("PAR1"))
	f.tooLarge[big] = true
	m, rec := testMirror(t, srv, now)
	if err := m.Sync(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if !m.Synced() || exists(t, m, big) || len(rec.added) != 0 {
		t.Fatalf("synced %v, added %v", m.Synced(), rec.added)
	}
	// Not asked again, by a quick or a full sync, however long after.
	f.tooLarge[big] = false
	m.giveUp = time.Nanosecond
	if err := m.Sync(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if err := m.Sync(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, big) {
		t.Fatal("a skipped object was read again")
	}
}

func TestMirrorDropsCompactedJSON(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	k1 := "history/runs/day=2026-12-10/u1/00000000000000000001.json"
	k2 := "history/runs/day=2026-12-10/u2/00000000000000000002.json"
	mint := "history/mints/day=2026-12-10/c-1.ndjson"
	f.put(k1, []byte(`{"uid":"u1"}`))
	f.put(k2, []byte(`{"uid":"u2"}`))
	f.put(mint, []byte(`{}`))
	m, rec := testMirror(t, srv, now)
	ctx := context.Background()
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	// Compaction: the Parquet is written, then the JSON deleted.
	pq := "history/runs/compact/day=2026-12-10/hour=00-part-0.parquet"
	mpq := "history/mints/compact/day=2026-12-10/hour=00-part-0.parquet"
	f.put(pq, []byte("PAR1"))
	f.put(mpq, []byte("PAR1"))
	f.del(k1)
	f.del(mint)
	rec.added, rec.removed = nil, nil
	if err := m.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, k1) || exists(t, m, mint) {
		t.Fatal("compacted JSON kept")
	}
	if !exists(t, m, k2) || !exists(t, m, pq) || !exists(t, m, mpq) {
		t.Fatal("lost a file still there")
	}
	sort.Strings(rec.removed)
	if strings.Join(rec.removed, ",") != mint+","+k1 {
		t.Fatalf("removed %v", rec.removed)
	}
	if len(rec.added) != 2 {
		t.Fatalf("added %v", rec.added)
	}

	// Removed upstream under an older day: gone after the next full sync.
	f.del(k2)
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, k2) {
		t.Fatal("deleted JSON kept after a full sync")
	}
}

// While a Parquet part cannot be fetched, no JSON is dropped: it may be
// what the part replaced.
func TestMirrorKeepsJSONUntilPartFetched(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	k1 := "history/runs/day=2026-12-10/u1/00000000000000000001.json"
	f.put(k1, []byte(`{"uid":"u1"}`))
	m, _ := testMirror(t, srv, now)
	ctx := context.Background()
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	pq := "history/runs/compact/day=2026-12-10/hour=00-part-0.parquet"
	f.put(pq, []byte("PAR1"))
	f.busy[pq] = 1000
	f.del(k1)
	if err := m.Sync(ctx, false); err == nil {
		t.Fatal("no error for a part that could not be read")
	}
	if !exists(t, m, k1) {
		t.Fatal("JSON dropped before its part was fetched")
	}
	f.busy[pq] = 0
	if err := m.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, k1) || !exists(t, m, pq) {
		t.Fatal("not caught up")
	}
}

// An object that always fails blocks nothing: the first full sync still
// marks the mirror synced, queries answer the rest, /healthz names the
// failing key, and the key is retried, then given up.
func TestMirrorFailingKeyDoesNotBlock(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	src, keys := cacheFrom(t, "compact")
	for _, k := range keys {
		data, err := os.ReadFile(filepath.Join(src, k))
		if err != nil {
			t.Fatal(err)
		}
		f.put(k, data)
	}
	bad := "history/runs/day=2026-12-10/u9/00000000000000000009.json"
	f.put(bad, []byte(`{"uid":"u9"}`))
	f.broken[bad] = true

	m, _ := testMirror(t, srv, now)
	db, err := OpenDB(m.Dir, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	m.Apply = db.Apply
	s := &Server{DB: db, Ready: m.Synced, Failing: m.Failing}
	api := httptest.NewServer(s.Handler())
	t.Cleanup(api.Close)

	ctx := context.Background()
	if err := m.Sync(ctx, true); !errors.Is(err, errFetch) {
		t.Fatalf("sync: %v", err)
	}
	if !m.Synced() {
		t.Fatal("not synced after a full sync that tried every key")
	}
	resp, err := http.Get(api.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var health struct {
		Synced      bool `json:"synced"`
		FailingKeys int  `json:"failingKeys"`
		SkippedKeys int  `json:"skippedKeys"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&health); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !health.Synced || health.FailingKeys != 1 || health.SkippedKeys != 0 {
		t.Fatalf("healthz %d %+v", resp.StatusCode, health)
	}
	code, a := post(t, api, "SELECT count(*) AS n FROM runs")
	if code != http.StatusOK || a.Rows[0][0] != float64(2) {
		t.Fatalf("query: %d %+v", code, a)
	}

	// Retried at every sync (the test's wait is 1 ns), given up after
	// maxKeyFailures, then never asked again.
	for i := 1; i < maxKeyFailures; i++ {
		_ = m.Sync(ctx, false)
	}
	if failing, skipped := m.Failing(); failing != 0 || skipped != 1 {
		t.Fatalf("failing %d skipped %d", failing, skipped)
	}
	reads := f.readsOf(bad)
	if reads != maxKeyFailures {
		t.Fatalf("read %d times", reads)
	}
	if err := m.Sync(ctx, true); err != nil {
		t.Fatalf("sync after giving up: %v", err)
	}
	if f.readsOf(bad) != reads {
		t.Fatal("a given-up key was read again")
	}
}

// A failing key waits before it is read again.
func TestMirrorFailingKeyBacksOff(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	bad := "history/runs/day=2026-12-10/u9/00000000000000000009.json"
	f.put(bad, []byte(`{"uid":"u9"}`))
	f.broken[bad] = true
	m, _ := testMirror(t, srv, time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	m.keyRetry = time.Hour
	ctx := context.Background()
	_ = m.Sync(ctx, true)
	_ = m.Sync(ctx, false)
	_ = m.Sync(ctx, true)
	if got := f.readsOf(bad); got != 1 {
		t.Fatalf("read %d times within its wait", got)
	}
	if failing, _ := m.Failing(); failing != 1 {
		t.Fatalf("failing %d", failing)
	}
}

// A Parquet part given up is tried again by a later full sync, after its
// wait; until it is read, the JSON it replaced is kept.
func TestMirrorGivenUpPartRetried(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	k1 := "history/runs/day=2026-12-10/u1/00000000000000000001.json"
	f.put(k1, []byte(`{"uid":"u1"}`))
	m, _ := testMirror(t, srv, now)
	m.giveUp = time.Hour
	ctx := context.Background()
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	// Compacted: the part fails for good, the JSON is gone upstream.
	pq := "history/runs/compact/day=2026-12-10/hour=00-part-0.parquet"
	f.put(pq, []byte("PAR1"))
	f.broken[pq] = true
	f.del(k1)
	for range maxKeyFailures {
		_ = m.Sync(ctx, false)
	}
	if failing, skipped := m.Failing(); failing != 0 || skipped != 1 {
		t.Fatalf("failing %d skipped %d", failing, skipped)
	}
	reads := f.readsOf(pq)
	// Given up: neither a quick nor a full sync within the wait reads it,
	// and its JSON stays.
	_ = m.Sync(ctx, false)
	_ = m.Sync(ctx, true)
	if f.readsOf(pq) != reads || !exists(t, m, k1) {
		t.Fatalf("reads %d (was %d), JSON kept %v", f.readsOf(pq), reads, exists(t, m, k1))
	}
	// Past the wait: a quick sync still leaves it, a full sync tries it.
	m.mu.Lock()
	m.givenUp[pq] = time.Now().Add(-time.Second)
	m.mu.Unlock()
	_ = m.Sync(ctx, false)
	if f.readsOf(pq) != reads {
		t.Fatal("a quick sync tried a given-up key")
	}
	if err := m.Sync(ctx, true); !errors.Is(err, errFetch) {
		t.Fatalf("full sync: %v", err)
	}
	if f.readsOf(pq) != reads+1 || !exists(t, m, k1) {
		t.Fatalf("reads %d (was %d), JSON kept %v", f.readsOf(pq), reads, exists(t, m, k1))
	}
	// Still failing: waits again. Then readable: read, and the JSON goes.
	f.broken[pq] = false
	_ = m.Sync(ctx, true)
	if exists(t, m, pq) {
		t.Fatal("tried again within its new wait")
	}
	m.mu.Lock()
	m.givenUp[pq] = time.Now().Add(-time.Second)
	m.mu.Unlock()
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if !exists(t, m, pq) || exists(t, m, k1) {
		t.Fatalf("part %v, JSON %v", exists(t, m, pq), exists(t, m, k1))
	}
	if failing, skipped := m.Failing(); failing != 0 || skipped != 0 {
		t.Fatalf("failing %d skipped %d", failing, skipped)
	}
}

func TestMirrorKindsCost(t *testing.T) {
	for key, want := range map[string]kind{
		"history/cost/day=2026-12-09/c-1.ndjson":                                      kindCostJSON,
		"history/cost/day=2026-12-09/runnel-coordinator-0-1796936224999095001.ndjson": kindCostJSON,
		"history/cost/compact/day=2026-12-09/hour=07-part-0.parquet":                  kindCostPart,
		"history/cost/compact/day=2026-12-09/hour=23-part-12.parquet":                 kindCostPart,
		"history/cost/day=2026-12-09/c-1.json":                                        kindNone,
		"history/cost/day=2026-12-09/x/c-1.ndjson":                                    kindNone,
		"history/cost/compact/day=2026-12-09/hour=7-part-0.parquet":                   kindNone,
		"history/cost/day=2026-12-09/../c-1.ndjson":                                   kindNone,
	} {
		if got := kindOf(key); got != want {
			t.Errorf("kindOf(%s) = %d, want %d", key, got, want)
		}
	}
	if !kindCostPart.part() || kindCostJSON.part() {
		t.Fatal("part() of the cost kinds")
	}
	m := &Mirror{Now: func() time.Time { return time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) }}
	full := strings.Join(m.scopes(true), ",")
	quick := strings.Join(m.scopes(false), ",")
	if !strings.Contains(full, "history/cost/") {
		t.Fatalf("full scopes %s", full)
	}
	for _, s := range []string{"history/cost/day=2026-12-10/", "history/cost/day=2026-12-09/",
		"history/cost/compact/day=2026-12-10/", "history/cost/compact/day=2026-12-09/"} {
		if !strings.Contains(quick, s) {
			t.Fatalf("no %s in quick scopes %s", s, quick)
		}
	}
}

// TestMirrorFetchesCost: a sync mirrors the cost chunks and parts, and
// drops a chunk once compacted.
func TestMirrorFetchesCost(t *testing.T) {
	f, srv := newFakeCoordinator(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	chunk := "history/cost/day=2026-12-10/c-1.ndjson"
	old := "history/cost/compact/day=2026-12-01/hour=03-part-0.parquet"
	f.put(chunk, []byte(`{}`))
	f.put(old, []byte("PAR1"))
	m, rec := testMirror(t, srv, now)
	ctx := context.Background()
	if err := m.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if !exists(t, m, chunk) || !exists(t, m, old) || len(rec.added) != 2 {
		t.Fatalf("added %v", rec.added)
	}
	part := "history/cost/compact/day=2026-12-10/hour=00-part-0.parquet"
	f.put(part, []byte("PAR1"))
	f.del(chunk)
	rec.added, rec.removed = nil, nil
	if err := m.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if exists(t, m, chunk) || !exists(t, m, part) {
		t.Fatal("compacted cost chunk kept, or its part not mirrored")
	}
	if strings.Join(rec.removed, ",") != chunk || strings.Join(rec.added, ",") != part {
		t.Fatalf("added %v, removed %v", rec.added, rec.removed)
	}
}
