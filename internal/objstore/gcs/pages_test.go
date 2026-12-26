package gcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"runnel.stream/runnel/internal/objstore"
)

func obj(name string) *storage.ObjectAttrs {
	return &storage.ObjectAttrs{Name: name, Size: int64(len(name))}
}

func dir(prefix string) *storage.ObjectAttrs { return &storage.ObjectAttrs{Prefix: prefix} }

func TestPageAfter(t *testing.T) {
	page, last := pageAfter([]*storage.ObjectAttrs{obj("k/a"), obj("k/b"), obj("k/b"), obj("k/c")}, "k/a")
	require.Equal(t, []objstore.ObjectInfo{{Key: "k/b", Size: 3}, {Key: "k/c", Size: 3}}, page,
		"the inclusive start and a repeat are dropped")
	require.Equal(t, "k/c", last)

	page, last = pageAfter([]*storage.ObjectAttrs{obj("k/c")}, "k/c")
	require.Empty(t, page)
	require.Equal(t, "k/c", last)

	page, last = pageAfter([]*storage.ObjectAttrs{obj("k/a")}, "")
	require.Equal(t, []objstore.ObjectInfo{{Key: "k/a", Size: 3}}, page)
	require.Equal(t, "k/a", last)
}

func TestDirsOfPage(t *testing.T) {
	for _, c := range []struct {
		name       string
		startAfter string
		page       []*storage.ObjectAttrs
		size       int
		more       bool
		dirs       []string
		next       string
		err        string
	}{
		{name: "last page", page: []*storage.ObjectAttrs{obj("p/c"), dir("p/a/"), dir("p/b/")}, size: 10,
			dirs: []string{"a", "b"}},
		{name: "ends on a directory", page: []*storage.ObjectAttrs{obj("p/a.obj"), dir("p/b/")}, size: 2, more: true,
			dirs: []string{"b"}, next: "p/b0"},
		{name: "ends on an object", page: []*storage.ObjectAttrs{obj("p/a0"), dir("p/a/")}, size: 2, more: true,
			dirs: []string{"a"}, next: "p/a0"},
		{name: "a directory past the last object", page: []*storage.ObjectAttrs{obj("p/d1.obj"), dir("p/d1-x/")}, size: 2, more: true,
			dirs: []string{"d1-x"}, next: "p/d1.obj"},
		{name: "start dropped", startAfter: "p/a0", page: []*storage.ObjectAttrs{obj("p/a0"), dir("p/b/")}, size: 2, more: true,
			dirs: []string{"b"}, next: "p/b0"},
		{name: "start dropped on the last page", startAfter: "p/a0", page: []*storage.ObjectAttrs{obj("p/a0")}, size: 1},
		{name: "cut to size", startAfter: "p/a0", page: []*storage.ObjectAttrs{obj("p/a0"), obj("p/c"), dir("p/b/"), dir("p/d/")}, size: 2,
			dirs: []string{"b"}, next: "p/c"},
		{name: "cut makes more", page: []*storage.ObjectAttrs{dir("p/a/"), dir("p/b/"), dir("p/c/")}, size: 2,
			dirs: []string{"a", "b"}, next: "p/b0"},
		{name: "only the start", startAfter: "p/a0", page: []*storage.ObjectAttrs{obj("p/a0")}, size: 1, more: true,
			err: `objstore: gcs list dirs p/: truncated page after "p/a0" does not advance`},
		{name: "empty truncated page", startAfter: "p/a0", size: 1, more: true,
			err: `objstore: gcs list dirs p/: truncated page after "p/a0" does not advance`},
	} {
		t.Run(c.name, func(t *testing.T) {
			dirs, next, err := dirsOfPage("p/", c.startAfter, c.page, c.size, c.more)
			if c.err != "" {
				require.EqualError(t, err, c.err)
				return
			}
			require.NoError(t, err)
			if len(c.dirs) == 0 {
				require.Empty(t, dirs)
			} else {
				require.Equal(t, c.dirs, dirs)
			}
			require.Equal(t, c.next, next)
		})
	}
}

func TestDeleteAll(t *testing.T) {
	keys := make([]string, 200)
	for i := range keys {
		keys[i] = fmt.Sprintf("k/%03d", i)
	}

	var running, peak atomic.Int32
	var mu sync.Mutex
	var deleted []string
	n, err := deleteAll(context.Background(), keys, func(_ context.Context, k string) error {
		r := running.Add(1)
		defer running.Add(-1)
		for p := peak.Load(); r > p && !peak.CompareAndSwap(p, r); p = peak.Load() {
		}
		mu.Lock()
		deleted = append(deleted, k)
		mu.Unlock()
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, len(keys), n)
	slices.Sort(deleted)
	require.Equal(t, keys, deleted)
	require.LessOrEqual(t, peak.Load(), int32(deleteParallel))

	boom := errors.New("boom")
	var calls atomic.Int32
	n, err = deleteAll(context.Background(), keys, func(_ context.Context, k string) error {
		calls.Add(1)
		if k == "k/020" {
			return boom
		}
		return nil
	})
	require.ErrorIs(t, err, boom)
	require.Equal(t, int(calls.Load())-1, n, "every key but the failed one is counted")
	require.Less(t, int(calls.Load()), len(keys), "the error stops the deletes not yet started")

	n, err = deleteAll(context.Background(), nil, func(context.Context, string) error {
		t.Fatal("no delete for no keys")
		return nil
	})
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestDeleteManyCountsKeysLeft(t *testing.T) {
	// A store whose bucket is gone: every delete fails, so all keys are
	// left. The stand-in answers every request 404 for the bucket.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error":{"code":404,"message":"The specified bucket does not exist."}}`))
	}))
	defer srv.Close()
	s := standInStore(t, srv)
	err := s.DeleteMany(context.Background(), []string{"a", "b", "c"})
	require.ErrorContains(t, err, "objstore: gcs delete many: 3 of 3 keys left:")
	require.ErrorIs(t, err, storage.ErrBucketNotExist)
	require.NoError(t, s.DeleteMany(context.Background(), nil))
}

// standInStore returns a store whose client talks to srv, a local stand-in
// for the JSON API (no Google Cloud).
func standInStore(t *testing.T, srv *httptest.Server) *Store {
	t.Helper()
	s, err := New(context.Background(), Config{Bucket: "b"},
		option.WithEndpoint(srv.URL+"/storage/v1/"), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}

// listStandIn is a local stand-in for the JSON API's object listing of
// keys, so that the listings can be run without Google Cloud. It honours
// prefix, delimiter "/", startOffset (inclusive), maxResults and
// pageToken, and answers objects and directories in separate arrays, as
// GCS does. requests counts the listings it answered.
func listStandIn(t *testing.T, keys []string) (s *Store, requests *atomic.Int32) {
	t.Helper()
	return quirkyListStandIn(t, keys, nil)
}

// quirkyListStandIn is listStandIn whose responses quirk may cut short:
// quirk, given a request, returns the most entries its response holds
// (negative: no cap of its own). A cut response carries a page token when
// entries remain, as GCS may answer a short or empty page with one.
func quirkyListStandIn(t *testing.T, keys []string, quirk func(r *http.Request) int) (s *Store, requests *atomic.Int32) {
	t.Helper()
	sorted := slices.Sorted(slices.Values(keys))
	requests = &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		q := r.URL.Query()
		prefix, delim, start := q.Get("prefix"), q.Get("delimiter"), q.Get("startOffset")
		if tok := q.Get("pageToken"); tok != "" {
			start = tok // the key the next page starts at
		}
		limit, _ := strconv.Atoi(q.Get("maxResults"))
		if limit <= 0 || limit > maxResults {
			limit = maxResults
		}
		if quirk != nil {
			if c := quirk(r); c >= 0 {
				limit = min(limit, c)
			}
		}
		type item struct {
			Name string `json:"name"`
			Size string `json:"size"`
		}
		resp := struct {
			Items         []item   `json:"items,omitempty"`
			Prefixes      []string `json:"prefixes,omitempty"`
			NextPageToken string   `json:"nextPageToken,omitempty"`
		}{}
		n := 0
		for _, k := range sorted {
			if !strings.HasPrefix(k, prefix) || k < start {
				continue
			}
			d, isDir := "", false
			if delim != "" {
				if i := strings.Index(k[len(prefix):], delim); i >= 0 {
					d, isDir = k[:len(prefix)+i+1], true
				}
			}
			if isDir && len(resp.Prefixes) > 0 && resp.Prefixes[len(resp.Prefixes)-1] == d {
				continue // the keys of a directory are contiguous
			}
			if n == limit {
				resp.NextPageToken = k
				break
			}
			n++
			if isDir {
				resp.Prefixes = append(resp.Prefixes, d)
			} else {
				resp.Items = append(resp.Items, item{Name: k, Size: strconv.Itoa(len(k))})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(resp))
	}))
	t.Cleanup(srv.Close)
	return standInStore(t, srv), requests
}

func TestListDirsPagesAsS3(t *testing.T) {
	// The keys of storetest's ListDirs under "q/": 8 directories and 8
	// objects, which pages of 2 cover in 8 pages when each page starts
	// strictly after the key before, as S3's StartAfter does.
	var keys, want []string
	for i := range 7 {
		d := fmt.Sprintf("d%d", i)
		for j := range 5 {
			keys = append(keys, fmt.Sprintf("q/%s/%d", d, j))
		}
		keys = append(keys, fmt.Sprintf("q/%s.obj", d))
		if i == 1 {
			keys = append(keys, "q/d1-x/deep/key")
			want = append(want, "d1-x")
		}
		want = append(want, d)
	}
	keys = append(keys, "q/d3/sub/a", "q/d30")
	keys = append(keys, "r/a/1", "r/a/2", "r/a0", "r/a00/1", "r/b/1")
	keys = append(keys, "p/a/1", "p/a/2", "p/a0", "p/b/1", "p/c", "p/d/1", "p/e/1")
	s, requests := listStandIn(t, keys)
	ctx := context.Background()

	s.SetPageSize(2)
	pages := 0
	var got []string
	for startAfter := ""; ; pages++ {
		dirs, next, err := s.ListDirsPage(ctx, "q/", startAfter)
		require.NoError(t, err)
		got = append(got, dirs...)
		if next == "" {
			pages++
			break
		}
		startAfter = next
	}
	require.Equal(t, want, got)
	require.Equal(t, 8, pages)
	require.Equal(t, int32(8), requests.Load(), "one request a page")

	dirs, err := s.ListDirs(ctx, "q/")
	require.NoError(t, err)
	require.Equal(t, want, dirs)

	dirs, err = objstore.Bounded(s, 10*time.Second).ListDirs(ctx, "p/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "d", "e"}, dirs)

	s.SetPageSize(1)
	dirs, err = s.ListDirs(ctx, "r/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "a00", "b"}, dirs, "a page of one past an inclusive start advances")

	s.SetPageSize(0)
	dirs, err = s.ListDirs(ctx, "q/d3/")
	require.NoError(t, err)
	require.Equal(t, []string{"sub"}, dirs)
	dirs, err = s.ListDirs(ctx, "nothing/")
	require.NoError(t, err)
	require.Empty(t, dirs)
}

func TestListPagesStandIn(t *testing.T) {
	var keys []string
	for i := range 7 {
		keys = append(keys, fmt.Sprintf("k/%d", i))
	}
	keys = append(keys, "kk", "j")
	s, _ := listStandIn(t, keys)
	ctx := context.Background()
	s.SetPageSize(3)

	var pages [][]string
	collect := func(page []objstore.ObjectInfo) error {
		require.NotEmpty(t, page)
		var p []string
		for _, o := range page {
			require.Equal(t, int64(len(o.Key)), o.Size)
			p = append(p, o.Key)
		}
		pages = append(pages, p)
		return nil
	}
	require.NoError(t, s.ListPages(ctx, "k/", "", collect))
	require.Equal(t, [][]string{{"k/0", "k/1", "k/2"}, {"k/3", "k/4", "k/5"}, {"k/6"}}, pages)

	pages = nil
	require.NoError(t, s.ListPages(ctx, "k/", "k/2", collect))
	require.Equal(t, [][]string{{"k/3", "k/4"}, {"k/5", "k/6"}}, pages, "the inclusive start is dropped")

	pages = nil
	require.NoError(t, s.ListPages(ctx, "k/", "k/6", collect))
	require.Empty(t, pages, "no page after the last key")

	stop := errors.New("stop")
	calls := 0
	err := s.ListPages(ctx, "k/", "", func([]objstore.ObjectInfo) error { calls++; return stop })
	require.ErrorIs(t, err, stop)
	require.Equal(t, 1, calls)

	objs, err := s.List(ctx, "k/")
	require.NoError(t, err)
	require.Len(t, objs, 7)
	objs, err = s.List(ctx, "none/")
	require.NoError(t, err)
	require.Empty(t, objs)
}

// firstOfEachListing cuts to n entries the first response of each listing
// (a request without a page token) that starts at a key.
func firstOfEachListing(n int) func(r *http.Request) int {
	return func(r *http.Request) int {
		q := r.URL.Query()
		if q.Get("pageToken") == "" && q.Get("startOffset") != "" {
			return n
		}
		return -1
	}
}

// countTokens wraps quirk to count the requests that carry a page token.
func countTokens(n *atomic.Int32, quirk func(r *http.Request) int) func(r *http.Request) int {
	return func(r *http.Request) int {
		if r.URL.Query().Get("pageToken") != "" {
			n.Add(1)
		}
		return quirk(r)
	}
}

func TestListDirsFollowsTokenOverShortPages(t *testing.T) {
	// Objects between the directories, so that a resume key is an object
	// the inclusive start answers again.
	keys := []string{"p/a.obj", "p/a/1", "p/b.obj", "p/b/1", "p/b/2", "p/c.obj", "p/c/1", "p/d.obj", "p/d/1", "p/e/1"}
	want := []string{"a", "b", "c", "d", "e"}
	for _, c := range []struct {
		name  string
		quirk func(r *http.Request) int
	}{
		{"empty page with a token", firstOfEachListing(0)},
		{"short page with a token", firstOfEachListing(1)},
		{"every first response empty", func(r *http.Request) int {
			if r.URL.Query().Get("pageToken") == "" {
				return 0
			}
			return -1
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var tokens atomic.Int32
			s, _ := quirkyListStandIn(t, keys, countTokens(&tokens, c.quirk))
			ctx := context.Background()
			for _, size := range []int{1, 2, 3, 0} {
				s.SetPageSize(size)
				dirs, err := s.ListDirs(ctx, "p/")
				require.NoError(t, err, "page size %d", size)
				require.Equal(t, want, dirs, "page size %d", size)
				dirs, err = objstore.Bounded(s, 10*time.Second).ListDirs(ctx, "p/")
				require.NoError(t, err, "page size %d through Bounded", size)
				require.Equal(t, want, dirs, "page size %d through Bounded", size)
			}
			require.Positive(t, tokens.Load(), "a cut page was followed by its token")
		})
	}
}

func TestListDirsPageShortPageAtTheEnd(t *testing.T) {
	// A truncated page that holds only the start key, followed by nothing:
	// the end of the listing, not an error.
	var tokens atomic.Int32
	s, _ := quirkyListStandIn(t, []string{"p/a.obj", "p/b.obj"}, countTokens(&tokens, firstOfEachListing(1)))
	s.SetPageSize(1)
	dirs, next, err := s.ListDirsPage(context.Background(), "p/", "p/a.obj")
	require.NoError(t, err)
	require.Empty(t, dirs)
	require.Empty(t, next)
	require.Equal(t, int32(1), tokens.Load(), "the cut page was followed by its token")
}

func TestListPagesFollowsTokenOverShortPages(t *testing.T) {
	var keys []string
	for i := range 7 {
		keys = append(keys, fmt.Sprintf("k/%d", i))
	}
	for _, c := range []struct {
		name  string
		quirk func(r *http.Request) int
	}{
		{"empty first page with a token", func(r *http.Request) int {
			if r.URL.Query().Get("pageToken") == "" {
				return 0
			}
			return -1
		}},
		{"short first page with a token", func(r *http.Request) int {
			if r.URL.Query().Get("pageToken") == "" {
				return 1
			}
			return -1
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var tokens atomic.Int32
			s, _ := quirkyListStandIn(t, keys, countTokens(&tokens, c.quirk))
			s.SetPageSize(3)
			var got []string
			require.NoError(t, s.ListPages(context.Background(), "k/", "k/1", func(page []objstore.ObjectInfo) error {
				require.NotEmpty(t, page)
				for _, o := range page {
					got = append(got, o.Key)
				}
				return nil
			}))
			require.Equal(t, keys[2:], got)
			require.Positive(t, tokens.Load(), "a cut page was followed by its token")
		})
	}
}
