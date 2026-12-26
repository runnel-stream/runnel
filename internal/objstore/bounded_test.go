package objstore

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/wire"
)

func TestBoundedTimesOut(t *testing.T) {
	m := NewMem()
	put(t, m, "k", []byte("x"))
	release := m.Stall(OpGet)
	defer release()
	b := Bounded(m, 50*time.Millisecond)

	began := time.Now()
	_, _, err := b.Get(context.Background(), "k")
	require.Less(t, time.Since(began), 250*time.Millisecond)
	require.ErrorIs(t, err, ErrTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.GreaterOrEqual(t, time.Since(began), 100*time.Millisecond, "the bound is twice the attempt")
}

// The caller's own deadline is not reported as the store's.
func TestBoundedCallerDeadline(t *testing.T) {
	m := NewMem()
	release := m.Stall(OpHead)
	defer release()
	b := Bounded(m, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, _, err := b.Head(ctx, "k")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, ErrTimeout)
}

func TestBoundedPassesFastCalls(t *testing.T) {
	ctx := context.Background()
	b := Bounded(NewMem(), 50*time.Millisecond)
	data := []byte("fast")
	require.NoError(t, b.PutIfAbsent(ctx, "a", data, wire.CRC32C(data)))
	require.ErrorIs(t, b.PutIfAbsent(ctx, "a", data, wire.CRC32C(data)), ErrExists)
	got, crc, err := b.Get(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.Equal(t, wire.CRC32C(data), crc)
	size, _, err := b.Head(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, int64(len(data)), size)
	_, _, err = b.Get(ctx, "missing")
	require.ErrorIs(t, err, ErrNotFound)
	require.NotErrorIs(t, err, ErrTimeout)
	objs, err := b.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []ObjectInfo{{Key: "a", Size: int64(len(data))}}, objs)
	require.NoError(t, b.Delete(ctx, "a"))
	objs, err = b.List(ctx, "")
	require.NoError(t, err)
	require.Empty(t, objs)
}

// The bound of a listing is per page: a caller that takes longer than the
// bound over each page still gets every page; a page that stalls times out.
func TestBoundedListPagesPerPage(t *testing.T) {
	ctx := context.Background()
	m := NewMem()
	m.SetPageSize(10)
	want := putMany(t, m, "p/", 35)
	b := Bounded(m, 20*time.Millisecond)

	var got []ObjectInfo
	pages := 0
	require.NoError(t, b.ListPages(ctx, "p/", "", func(page []ObjectInfo) error {
		require.NotEmpty(t, page)
		pages++
		got = append(got, page...)
		time.Sleep(60 * time.Millisecond)
		return nil
	}))
	require.Equal(t, want, got)
	require.Equal(t, 4, pages)

	var later []ObjectInfo
	require.NoError(t, b.ListPages(ctx, "p/", want[11].Key, func(page []ObjectInfo) error {
		later = append(later, page...)
		return nil
	}))
	require.Equal(t, want[12:], later)

	stop := errors.New("stop")
	calls := 0
	require.ErrorIs(t, b.ListPages(ctx, "p/", "", func([]ObjectInfo) error { calls++; return stop }), stop)
	require.Equal(t, 1, calls)

	all, err := b.List(ctx, "p/")
	require.NoError(t, err)
	require.Equal(t, want, all)

	release := m.Stall(OpList)
	defer release()
	began := time.Now()
	err = b.ListPages(ctx, "p/", "", func([]ObjectInfo) error { return nil })
	require.ErrorIs(t, err, ErrTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(began), 250*time.Millisecond)
}

// landsThenHangs stores the object and then answers only when the call's
// context ends, as when the response to a write that landed is lost.
type landsThenHangs struct{ *Mem }

func (s landsThenHangs) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if err := s.Mem.PutIfAbsent(ctx, key, data, crc); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// A write that reached the store but was reported as failed, or timed out,
// is recognised on the caller's retry by ErrExists.
func TestBoundedPutThatLanded(t *testing.T) {
	ctx := context.Background()
	data := []byte("landed")
	crc := wire.CRC32C(data)

	m := NewMem()
	b := Bounded(m, 50*time.Millisecond)
	m.PutSucceedsButReportsError(1)
	err := b.PutIfAbsent(ctx, "k", data, crc)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrExists)
	require.ErrorIs(t, b.PutIfAbsent(ctx, "k", data, crc), ErrExists)
	got, _, err := b.Get(ctx, "k")
	require.NoError(t, err)
	require.Equal(t, data, got)

	h := landsThenHangs{NewMem()}
	b = Bounded(h, 20*time.Millisecond)
	require.ErrorIs(t, b.PutIfAbsent(ctx, "k", data, crc), ErrTimeout)
	require.ErrorIs(t, b.PutIfAbsent(ctx, "k", data, crc), ErrExists)
}

// silentS3 returns an S3 store at addr with a 200 ms bound per attempt.
func silentS3(t *testing.T, addr string) *S3 {
	t.Helper()
	s, err := NewS3(context.Background(), S3Config{
		Endpoint:  addr,
		Region:    "us-east-1",
		Bucket:    "silent",
		AccessKey: "test",
		SecretKey: "test",
		PathStyle: true,
		Timeout:   200 * time.Millisecond,
	})
	require.NoError(t, err)
	return s
}

func TestS3TimesOutOnSilentServer(t *testing.T) {
	t.Run("AcceptsNeverAnswers", func(t *testing.T) {
		var requests atomic.Int32
		stop := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			select {
			case <-r.Context().Done():
			case <-stop:
			}
		}))
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(stop) }); srv.Close() })
		s := silentS3(t, srv.URL)

		began := time.Now()
		_, _, err := s.Head(context.Background(), "k")
		require.Less(t, time.Since(began), 2*time.Second)
		require.ErrorIs(t, err, ErrTimeout)
		require.NotErrorIs(t, err, ErrNotFound)
		require.GreaterOrEqual(t, requests.Load(), int32(1))
		require.LessOrEqual(t, requests.Load(), int32(3), "at most 3 attempts")
	})

	t.Run("NeverAccepts", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		s := silentS3(t, "http://"+ln.Addr().String())

		began := time.Now()
		_, _, err = s.Head(context.Background(), "k")
		require.Less(t, time.Since(began), s3ConnectTimeout)
		require.ErrorIs(t, err, ErrTimeout)
	})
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

func TestObservedReportsEachCall(t *testing.T) {
	ctx := context.Background()
	rec := &recordingObserver{}
	s := Observed(NewMem(), rec)
	data := []byte("x")

	require.NoError(t, s.PutIfAbsent(ctx, "k", data, wire.CRC32C(data)))
	_, _, err := s.Get(ctx, "k")
	require.NoError(t, err)
	_, _, missing := s.Get(ctx, "missing")
	require.ErrorIs(t, missing, ErrNotFound)
	_, _, err = s.Head(ctx, "k")
	require.NoError(t, err)
	_, err = s.List(ctx, "")
	require.NoError(t, err)
	require.NoError(t, s.ListPages(ctx, "", "", func([]ObjectInfo) error { return nil }))
	stop := errors.New("stop")
	require.ErrorIs(t, s.ListPages(ctx, "", "", func([]ObjectInfo) error { return stop }), stop)
	require.NoError(t, s.Delete(ctx, "k"))

	require.Equal(t, []observation{
		{OpPut, nil}, {OpGet, nil}, {OpGet, missing}, {OpHead, nil},
		{OpList, nil}, {OpList, nil}, {OpList, nil}, {OpDelete, nil},
	}, rec.got, "a listing fn stopped is not a store error")

	// Under Bounded, each page is one observed listing, none an error.
	rec.got = nil
	m := NewMem()
	m.SetPageSize(2)
	putMany(t, m, "p/", 5)
	objs, err := Bounded(Observed(m, rec), time.Second).List(ctx, "p/")
	require.NoError(t, err)
	require.Len(t, objs, 5)
	require.Equal(t, []observation{{OpList, nil}, {OpList, nil}, {OpList, nil}, {OpList, nil}}, rec.got)
}
