// Package storetest holds the contract of objstore.Store as tests, so that
// every implementation, in package objstore or an adapter outside it, is
// held to the same cases.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// pager is a Store whose page size a test can set. Such a store is also
// run through the cases that need small pages.
type pager interface {
	SetPageSize(n int)
}

// Run runs every contract case as a subtest of t, each on a fresh store
// from open. open may skip the subtest it is given.
func Run(t *testing.T, open func(t *testing.T) objstore.Store) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.f(t, open(t)) })
	}
}

var cases = []struct {
	name string
	f    func(t *testing.T, s objstore.Store)
}{
	{"PutThenGet", putThenGet},
	{"PutEmpty", putEmpty},
	{"PutIfAbsentTwice", putIfAbsentTwice},
	{"PutRejectsWrongCRC", putRejectsWrongCRC},
	{"GetMissing", getMissing},
	{"HeadMissing", headMissing},
	{"ListSortedAndComplete", listSortedAndComplete},
	{"ListEmpty", listEmpty},
	{"HeadMatchesPut", headMatchesPut},
	{"DeleteRemoves", deleteRemoves},
	{"ProbePasses", probePasses},
	{"ListPagesOrderAndAfter", listPagesOrderAndAfter},
	{"ListPagesStopsOnError", listPagesStopsOnError},
	{"ListDirs", listDirs},
	{"DeleteMany", deleteMany},
}

func put(t *testing.T, s objstore.Store, key string, data []byte) {
	t.Helper()
	require.NoError(t, s.PutIfAbsent(context.Background(), key, data, wire.CRC32C(data)))
}

// putMany writes n keys prefix%05d, out of order and concurrently, and
// returns them sorted.
func putMany(t *testing.T, s objstore.Store, prefix string, n int) []objstore.ObjectInfo {
	t.Helper()
	ctx := context.Background()
	want := make([]objstore.ObjectInfo, n)
	for i := range n {
		key := fmt.Sprintf("%s%05d", prefix, i)
		want[i] = objstore.ObjectInfo{Key: key, Size: int64(len(key))}
	}
	const workers = 16
	errs := make(chan error, workers)
	for w := range workers {
		go func() {
			var err error
			for i := w; i < n && err == nil; i += workers {
				key := want[(i*7919)%n].Key // written out of order
				err = s.PutIfAbsent(ctx, key, []byte(key), wire.CRC32C([]byte(key)))
			}
			errs <- err
		}()
	}
	for range workers {
		require.NoError(t, <-errs)
	}
	return want
}

// setPageSize sets the page size of s to n when s has one.
func setPageSize(s objstore.Store, n int) {
	if p, ok := s.(pager); ok {
		p.SetPageSize(n)
	}
}

type observation struct {
	op  string
	err error
}

type recordingObserver struct {
	mu  sync.Mutex
	got []observation
}

func (r *recordingObserver) ObserveStore(op string, d time.Duration, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if d < 0 {
		panic("negative duration")
	}
	r.got = append(r.got, observation{op, err})
}

func putThenGet(t *testing.T, s objstore.Store) {
	data := []byte("segment bytes")
	put(t, s, "putget/a", data)
	got, crc, err := s.Get(context.Background(), "putget/a")
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.Equal(t, wire.CRC32C(data), crc)
}

func putEmpty(t *testing.T, s objstore.Store) {
	put(t, s, "empty/a", []byte{})
	got, crc, err := s.Get(context.Background(), "empty/a")
	require.NoError(t, err)
	require.Empty(t, got)
	require.Equal(t, wire.CRC32C(nil), crc)
}

func putIfAbsentTwice(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	first, second := []byte("first"), []byte("second")
	put(t, s, "twice/a", first)
	err := s.PutIfAbsent(ctx, "twice/a", second, wire.CRC32C(second))
	require.ErrorIs(t, err, objstore.ErrExists)
	got, _, err := s.Get(ctx, "twice/a")
	require.NoError(t, err)
	require.Equal(t, first, got)
}

func putRejectsWrongCRC(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	data := []byte("data")
	err := s.PutIfAbsent(ctx, "badcrc/a", data, wire.CRC32C(data)+1)
	require.Error(t, err)
	_, _, err = s.Get(ctx, "badcrc/a")
	require.ErrorIs(t, err, objstore.ErrNotFound)
}

func getMissing(t *testing.T, s objstore.Store) {
	_, _, err := s.Get(context.Background(), "missing/a")
	require.ErrorIs(t, err, objstore.ErrNotFound)
}

func headMissing(t *testing.T, s objstore.Store) {
	_, _, err := s.Head(context.Background(), "missing/a")
	require.ErrorIs(t, err, objstore.ErrNotFound)
}

func listSortedAndComplete(t *testing.T, s objstore.Store) {
	const n = 1200
	want := make([]objstore.ObjectInfo, 0, n)
	for i := range n {
		key := fmt.Sprintf("list/in/%05d", (i*7919)%n) // written out of order
		data := []byte(key)
		put(t, s, key, data)
		want = append(want, objstore.ObjectInfo{Key: key, Size: int64(len(data))})
	}
	put(t, s, "list/other/x", []byte("x"))
	put(t, s, "list/i", []byte("x"))
	sort.Slice(want, func(i, j int) bool { return want[i].Key < want[j].Key })

	got, err := s.List(context.Background(), "list/in/")
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func listEmpty(t *testing.T, s objstore.Store) {
	got, err := s.List(context.Background(), "nothing-here/")
	require.NoError(t, err)
	require.Empty(t, got)
}

func headMatchesPut(t *testing.T, s objstore.Store) {
	data := []byte("head me")
	put(t, s, "head/a", data)
	size, crc, err := s.Head(context.Background(), "head/a")
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), size)
	require.Equal(t, wire.CRC32C(data), crc)
}

func deleteRemoves(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	put(t, s, "delete/a", []byte("x"))
	require.NoError(t, s.Delete(ctx, "delete/a"))
	_, _, err := s.Get(ctx, "delete/a")
	require.ErrorIs(t, err, objstore.ErrNotFound)
	put(t, s, "delete/a", []byte("y")) // key is free again
}

func probePasses(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	require.NoError(t, objstore.Probe(ctx, s, "probe/"))
	left, err := s.List(ctx, "probe/")
	require.NoError(t, err)
	require.Empty(t, left)
}

func listPagesOrderAndAfter(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	want := putMany(t, s, "pages/in/", 2500)
	put(t, s, "pages/other", []byte("x"))
	put(t, s, "pages/i", []byte("x"))

	var pages [][]objstore.ObjectInfo
	require.NoError(t, s.ListPages(ctx, "pages/in/", "", func(page []objstore.ObjectInfo) error {
		pages = append(pages, page)
		return nil
	}))
	if _, ok := s.(*objstore.Mem); ok {
		require.Len(t, pages, 3)
		require.Len(t, pages[0], 1000)
	}
	var union []objstore.ObjectInfo
	for _, p := range pages {
		require.NotEmpty(t, p, "a page is never empty")
		union = append(union, p...)
	}
	require.Equal(t, want, union, "pages in key order, nothing missing")
	listed, err := s.List(ctx, "pages/in/")
	require.NoError(t, err)
	require.Equal(t, listed, union)

	var later []objstore.ObjectInfo
	require.NoError(t, s.ListPages(ctx, "pages/in/", want[1199].Key, func(page []objstore.ObjectInfo) error {
		require.NotEmpty(t, page)
		later = append(later, page...)
		return nil
	}))
	require.Equal(t, want[1200:], later)

	require.NoError(t, s.ListPages(ctx, "pages/in/", want[len(want)-1].Key, func([]objstore.ObjectInfo) error {
		t.Fatal("no page after the last key")
		return nil
	}))
	require.NoError(t, s.ListPages(ctx, "nothing-here/", "", func([]objstore.ObjectInfo) error {
		t.Fatal("no page for an empty listing")
		return nil
	}))
}

func listPagesStopsOnError(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	putMany(t, s, "stop/", 1500)
	setPageSize(s, 100)
	stop := errors.New("stop")
	calls := 0
	err := s.ListPages(ctx, "stop/", "", func([]objstore.ObjectInfo) error {
		calls++
		return stop
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, 1, calls, "no page after fn's error")
}

func listDirs(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	_, paged := s.(pager)
	for _, k := range []string{"p/a/1", "p/a/2", "p/b/x/y", "p/c"} {
		put(t, s, k, []byte(k))
	}
	dirs, err := s.ListDirs(ctx, "p/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dirs)

	// Exactly a page of directories: one page, nothing after it.
	put(t, s, "e/a/1", []byte("x"))
	put(t, s, "e/b/1", []byte("x"))
	setPageSize(s, 2)
	rec0 := &recordingObserver{}
	dirs, err = objstore.Observed(s, rec0).ListDirs(ctx, "e/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dirs)
	require.Equal(t, []observation{{objstore.OpList, nil}}, rec0.got)
	setPageSize(s, 1000)

	dirs, err = s.ListDirs(ctx, "nothing-here/")
	require.NoError(t, err)
	require.Empty(t, dirs)
	dirs, err = s.ListDirs(ctx, "p/c/")
	require.NoError(t, err)
	require.Empty(t, dirs, "an object is no directory")

	// More directories than one page, several holding more objects
	// than a page, objects directly under the prefix between them, and
	// a directory ("d1-x") that sorts before its neighbour ("d1") in
	// key order but not as a name.
	var want []string
	for i := range 7 {
		d := fmt.Sprintf("d%d", i)
		for j := range 5 {
			put(t, s, fmt.Sprintf("q/%s/%d", d, j), []byte("x"))
		}
		put(t, s, fmt.Sprintf("q/%s.obj", d), []byte("x"))
		if i == 1 {
			put(t, s, "q/d1-x/deep/key", []byte("x"))
			want = append(want, "d1-x")
		}
		want = append(want, d)
	}
	put(t, s, "q/d3/sub/a", []byte("x"))
	put(t, s, "q/d30", []byte("x")) // the key pastDir("q/d3/") itself
	setPageSize(s, 2)
	dirs, err = s.ListDirs(ctx, "q/")
	require.NoError(t, err)
	require.Equal(t, want, dirs, "each directory once, in key order")

	rec := &recordingObserver{}
	dirs, err = objstore.Bounded(objstore.Observed(s, rec), time.Second).ListDirs(ctx, "q/")
	require.NoError(t, err)
	require.Equal(t, want, dirs, "through the wrappers")
	// 8 directories and 8 objects (q/d30 among them) are 16 entries,
	// 8 pages of 2: one observed listing per page.
	if paged {
		require.Len(t, rec.got, 8)
	}
	for _, o := range rec.got {
		require.Equal(t, observation{objstore.OpList, nil}, o)
	}

	dirs, err = s.ListDirs(ctx, "q/d3/")
	require.NoError(t, err)
	require.Equal(t, []string{"sub"}, dirs)

	// A page that ends on a directory resumes past its keys, at the key
	// "r/a0", which is skipped and is no directory; "r/a00/" after it
	// is not skipped. (No key "r/a0/…" beside the object "r/a0": MinIO
	// cannot hold an object and a directory of one name.)
	for _, k := range []string{"r/a/1", "r/a/2", "r/a0", "r/a00/1", "r/b/1"} {
		put(t, s, k, []byte("x"))
	}
	setPageSize(s, 1)
	dirs, err = s.ListDirs(ctx, "r/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "a00", "b"}, dirs)
}

func deleteMany(t *testing.T, s objstore.Store) {
	ctx := context.Background()
	objs := putMany(t, s, "del/", 2500)
	put(t, s, "keep/x", []byte("x"))
	keys := make([]string, 0, len(objs)+1)
	for i, o := range objs {
		keys = append(keys, o.Key)
		if i == 1200 {
			keys = append(keys, "del/missing")
		}
	}

	rec := &recordingObserver{}
	obs := objstore.Observed(s, rec)
	require.NoError(t, obs.DeleteMany(ctx, nil))
	require.NoError(t, obs.DeleteMany(ctx, []string{}))
	require.Empty(t, rec.got, "an empty list makes no request")
	if m, ok := s.(*objstore.Mem); ok {
		require.Zero(t, m.Calls(objstore.OpDeleteMany))
	}

	require.NoError(t, obs.DeleteMany(ctx, keys), "a missing key is no error")
	require.Equal(t, []observation{{objstore.OpDeleteMany, nil}, {objstore.OpDeleteMany, nil}, {objstore.OpDeleteMany, nil}}, rec.got,
		"2501 keys go in three requests")
	left, err := s.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []objstore.ObjectInfo{{Key: "keep/x", Size: 1}}, left)

	// The store itself groups: S3 refuses a DeleteObjects of more
	// than 1000 keys, so this passes only in groups.
	putMany(t, s, "del/", 2500)
	require.NoError(t, s.DeleteMany(ctx, keys))
	left, err = s.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []objstore.ObjectInfo{{Key: "keep/x", Size: 1}}, left)
}
