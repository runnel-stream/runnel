package objstore

import (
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
)

// A listing of directories counts once on Mem, fails before its first page
// when armed, and is bounded page by page under Bounded.
func TestMemListDirsHooks(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	m.SetPageSize(1)
	for _, k := range []string{"p/a/1", "p/b/1", "p/c/1"} {
		put(t, m, k, []byte("x"))
	}
	boom := errors.New("boom")
	m.FailNext(OpList, 1, boom)
	_, err := m.ListDirs(ctx, "p/")
	require.ErrorIs(t, err, boom)
	dirs, err := m.ListDirs(ctx, "p/")
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "c"}, dirs)
	require.Equal(t, 2, m.Calls(OpList))

	release := m.Stall(OpList)
	defer release()
	began := time.Now()
	_, err = Bounded(m, 20*time.Millisecond).ListDirs(ctx, "p/")
	require.ErrorIs(t, err, ErrTimeout)
	require.Less(t, time.Since(began), 250*time.Millisecond)
}

// fakeS3 answers DeleteObjects (POST ?delete) with deleteObjects and a
// single DeleteObject with 204, counting both.
type fakeS3 struct {
	posts, deletes atomic.Int32
	deleteObjects  func(w http.ResponseWriter, body string)
	// deleteObject, when set, answers a single delete of key.
	deleteObject func(w http.ResponseWriter, r *http.Request, key string)
	mu           sync.Mutex
	deleted      []string // keys of the single deletes, in order
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
		f.posts.Add(1)
		body, _ := io.ReadAll(r.Body)
		f.deleteObjects(w, string(body))
	case r.Method == http.MethodDelete:
		f.deletes.Add(1)
		key := strings.TrimPrefix(r.URL.Path, "/fake/")
		f.mu.Lock()
		f.deleted = append(f.deleted, key)
		f.mu.Unlock()
		if f.deleteObject != nil {
			f.deleteObject(w, r, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "unexpected", http.StatusBadRequest)
	}
}

func s3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, code)
}

func fakeS3Store(t *testing.T, f *fakeS3) *S3 {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	s, err := NewS3(context.Background(), S3Config{
		Endpoint:  srv.URL,
		Region:    "us-east-1",
		Bucket:    "fake",
		AccessKey: "test",
		SecretKey: "test",
		PathStyle: true,
		Timeout:   2 * time.Second,
	})
	require.NoError(t, err)
	return s
}

func TestDeleteManyFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("NotImplemented", func(t *testing.T) {
		f := &fakeS3{deleteObjects: func(w http.ResponseWriter, _ string) {
			s3Error(w, http.StatusNotImplemented, s3CodeNotImplemented)
		}}
		s := fakeS3Store(t, f)
		var logged []string
		s.logf = func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }
		require.NoError(t, s.DeleteMany(ctx, []string{"a", "b", "c"}))
		require.GreaterOrEqual(t, f.posts.Load(), int32(1))
		require.Equal(t, int32(3), f.deletes.Load(), "this call falls back to single deletes")
		require.Len(t, logged, 1, "the switch is logged")
		require.Contains(t, logged[0], "one by one")

		posts := f.posts.Load()
		keys := make([]string, 1500)
		for i := range keys {
			keys[i] = fmt.Sprintf("k%04d", i)
		}
		require.NoError(t, s.DeleteMany(ctx, keys))
		require.Equal(t, posts, f.posts.Load(), "a later call does not try DeleteObjects again")
		require.Equal(t, int32(1503), f.deletes.Load())
		require.Len(t, logged, 1, "logged once")
	})

	t.Run("TransientErrorDoesNotSwitch", func(t *testing.T) {
		fail := atomic.Bool{}
		fail.Store(true)
		f := &fakeS3{}
		f.deleteObjects = func(w http.ResponseWriter, _ string) {
			if fail.Load() {
				s3Error(w, http.StatusServiceUnavailable, "SlowDown")
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><DeleteResult></DeleteResult>`)
		}
		s := fakeS3Store(t, f)
		require.Error(t, s.DeleteMany(ctx, []string{"a"}))
		require.Zero(t, f.deletes.Load())
		fail.Store(false)
		posts := f.posts.Load()
		require.NoError(t, s.DeleteMany(ctx, []string{"a", "b"}))
		require.Equal(t, posts+1, f.posts.Load(), "still by DeleteObjects")
		require.Zero(t, f.deletes.Load())
	})

	t.Run("FailedKeysCollected", func(t *testing.T) {
		f := &fakeS3{deleteObjects: func(w http.ResponseWriter, body string) {
			require.Contains(t, body, "<Quiet>true</Quiet>")
			w.Header().Set("Content-Type", "application/xml")
			var b strings.Builder
			b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult>`)
			for _, k := range []string{"b", "c", "d", "e"} {
				fmt.Fprintf(&b, `<Error><Key>%s</Key><Code>AccessDenied</Code><Message>denied</Message></Error>`, k)
			}
			b.WriteString(`</DeleteResult>`)
			fmt.Fprint(w, b.String())
		}}
		s := fakeS3Store(t, f)
		err := s.DeleteMany(ctx, []string{"a", "b", "c", "d", "e"})
		require.ErrorContains(t, err, "4 of 5 keys failed")
		require.ErrorContains(t, err, "b (AccessDenied: denied), c (AccessDenied: denied), d (AccessDenied: denied)")
		require.NotContains(t, err.Error(), "e (")
		require.Zero(t, f.deletes.Load(), "a per-key error is no reason to fall back")
	})
}

// slowDeletes takes d over every DeleteMany.
type slowDeletes struct {
	*Mem
	d time.Duration
}

func (s slowDeletes) DeleteMany(ctx context.Context, keys []string) error {
	time.Sleep(s.d)
	return s.Mem.DeleteMany(ctx, keys)
}

func TestBoundedDeleteMany(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	put(t, m, "k", []byte("x"))
	release := m.Stall(OpDeleteMany)
	b := Bounded(m, 50*time.Millisecond)
	began := time.Now()
	err := b.DeleteMany(ctx, []string{"k", "j"})
	require.Less(t, time.Since(began), 250*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(began), 100*time.Millisecond, "the bound is twice the attempt")
	require.ErrorIs(t, err, ErrTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	release()
	require.Equal(t, []string{"k"}, m.Keys(""), "the stalled request had no effect")

	// Each request of at most 1000 keys has its own bound: three requests
	// of 60 ms each pass a bound of 80 ms.
	m = NewMem()
	objs := putMany(t, m, "d/", 2500)
	keys := make([]string, len(objs))
	for i, o := range objs {
		keys[i] = o.Key
	}
	require.NoError(t, Bounded(slowDeletes{m, 60 * time.Millisecond}, 40*time.Millisecond).DeleteMany(ctx, keys))
	require.Equal(t, 3, m.Calls(OpDeleteMany))
	require.Empty(t, m.Keys(""))
	require.NoError(t, b.DeleteMany(ctx, nil))
}

func TestMemFailsDelete(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	m := NewMem()
	put(t, m, "k", []byte("x"))
	put(t, m, "j", []byte("yy"))

	m.FailNext("delete", 1, boom)
	require.ErrorIs(t, m.Delete(ctx, "k"), boom)
	require.Equal(t, []string{"j", "k"}, m.Keys(""), "a failed delete has no effect")
	require.NoError(t, m.Delete(ctx, "k"))
	require.NoError(t, m.Delete(ctx, "k"), "a missing key is no error")

	m.FailNext("delete_many", 1, boom)
	require.ErrorIs(t, m.DeleteMany(ctx, []string{"j"}), boom)
	require.Equal(t, int64(2), m.Bytes(""))
	require.NoError(t, m.DeleteMany(ctx, []string{"j", "missing"}))
	require.Empty(t, m.Keys(""))

	release := m.Stall(OpDeleteMany)
	defer release()
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, m.DeleteMany(cctx, []string{"x"}), context.DeadlineExceeded)
}

func TestMemBytesAndKeys(t *testing.T) {
	m := NewMem()
	put(t, m, "a/1", []byte("xyz"))
	put(t, m, "a/2", []byte("xy"))
	put(t, m, "b/1", []byte("x"))
	require.Equal(t, int64(5), m.Bytes("a/"))
	require.Equal(t, int64(6), m.Bytes(""))
	require.Zero(t, m.Bytes("c/"))
	require.Equal(t, []string{"a/1", "a/2"}, m.Keys("a/"))
	require.Empty(t, m.Keys("c/"))
}

func notImplemented(w http.ResponseWriter, _ string) {
	s3Error(w, http.StatusNotImplemented, s3CodeNotImplemented)
}

func numbered(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%04d", i)
	}
	return keys
}

// After the fallback, each single delete has a bound of its own and is
// observed as a "delete": 1000 deletes that together take far longer than
// one bound pass.
func TestDeleteManyFallbackBoundedPerKey(t *testing.T) {
	ctx := context.Background()
	f := &fakeS3{deleteObjects: notImplemented, deleteObject: func(w http.ResponseWriter, _ *http.Request, _ string) {
		time.Sleep(time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	}}
	s := fakeS3Store(t, f)
	rec := &recordingObserver{}
	b := Bounded(Observed(s, rec), 50*time.Millisecond)
	began := time.Now()
	require.NoError(t, b.DeleteMany(ctx, numbered(1000)))
	require.Greater(t, time.Since(began), 100*time.Millisecond, "longer than one bound")
	require.Equal(t, int32(1000), f.deletes.Load())
	require.Len(t, rec.got, 1000, "the request answered NotImplemented is not observed")
	for _, o := range rec.got {
		require.Equal(t, observation{OpDelete, nil}, o)
	}
	require.NoError(t, b.DeleteMany(ctx, numbered(10)))
	require.Equal(t, int32(1), f.posts.Load(), "DeleteObjects tried once")
}

// A stalled single delete times out alone: the keys before it stay
// deleted, the keys after it are not tried, the error says how many
// remain.
func TestDeleteManyFallbackStalledKey(t *testing.T) {
	ctx := context.Background()
	f := &fakeS3{deleteObjects: notImplemented, deleteObject: func(w http.ResponseWriter, r *http.Request, key string) {
		if key == "stall" {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}}
	s := fakeS3Store(t, f)
	b := Bounded(s, 50*time.Millisecond)
	began := time.Now()
	err := b.DeleteMany(ctx, []string{"a", "stall", "b"})
	require.Less(t, time.Since(began), time.Second)
	require.ErrorIs(t, err, ErrTimeout)
	require.ErrorContains(t, err, "2 of 3 keys left")
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, []string{"a", "stall"}, f.deleted)
}

// The fallback stops at the first single delete that fails.
func TestDeleteManyFallbackStopsAtError(t *testing.T) {
	ctx := context.Background()
	f := &fakeS3{deleteObjects: notImplemented, deleteObject: func(w http.ResponseWriter, _ *http.Request, key string) {
		if key == "bad" {
			s3Error(w, http.StatusForbidden, "AccessDenied")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}}
	s := fakeS3Store(t, f)
	err := s.DeleteMany(ctx, []string{"a", "bad", "c"})
	require.ErrorContains(t, err, "2 of 3 keys left")
	require.ErrorContains(t, err, "AccessDenied")
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, []string{"a", "bad"}, f.deleted)
}

func TestMemFailDeleteManyAfter(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	m := NewMem()
	for _, k := range []string{"a", "b", "c", "d"} {
		put(t, m, k, []byte("x"))
	}
	m.FailDeleteManyAfter(2, boom)
	require.ErrorIs(t, m.DeleteMany(ctx, []string{"c", "a", "b"}), boom)
	require.Equal(t, []string{"b", "d"}, m.Keys(""), "the first two keys given are deleted")
	require.NoError(t, m.DeleteMany(ctx, []string{"b"}), "used up")
	require.Equal(t, []string{"d"}, m.Keys(""))

	m.FailNext(OpDeleteMany, 1, boom)
	m.FailDeleteManyAfter(5, boom)
	require.ErrorIs(t, m.DeleteMany(ctx, []string{"d"}), boom)
	require.Equal(t, []string{"d"}, m.Keys(""), "FailNext comes first and deletes nothing")
	require.ErrorIs(t, m.DeleteMany(ctx, []string{"d"}), boom)
	require.Empty(t, m.Keys(""), "more keys armed than given: all deleted, then the error")
}
