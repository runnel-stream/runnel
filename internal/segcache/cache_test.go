package segcache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const mib = 1 << 20

// blob is n bytes filled with b.
func blob(n int, b byte) []byte { return bytes.Repeat([]byte{b}, n) }

// fetcher returns a fetch of data counting its calls.
func fetcher(data []byte, calls *atomic.Int64) func(context.Context) ([]byte, error) {
	return func(context.Context) ([]byte, error) {
		calls.Add(1)
		return data, nil
	}
}

// counts is an Observer.
type counts struct {
	hits, misses atomic.Int64
	bytes        atomic.Int64
}

func (c *counts) CacheHit()          { c.hits.Add(1) }
func (c *counts) CacheMiss()         { c.misses.Add(1) }
func (c *counts) CacheBytes(n int64) { c.bytes.Store(n) }

func TestBudgetEvictsLeastRecentlyUsed(t *testing.T) {
	ctx := context.Background()
	o := &counts{}
	c := New(4*mib, o)
	var calls atomic.Int64
	for i := range 4 {
		_, err := c.Get(ctx, fmt.Sprint(i), fetcher(blob(mib, byte(i)), &calls))
		require.NoError(t, err)
	}
	require.EqualValues(t, 4*mib, c.Bytes())
	// 0 becomes the most recently used; 1 is then the least.
	_, err := c.Get(ctx, "0", fetcher(nil, &calls))
	require.NoError(t, err)
	require.EqualValues(t, 4, calls.Load(), "a hit does not fetch")
	_, err = c.Get(ctx, "4", fetcher(blob(mib, 4), &calls))
	require.NoError(t, err)
	require.EqualValues(t, 4*mib, c.Bytes())
	_, ok := c.Peek("1")
	require.False(t, ok, "the least recently used entry left")
	for _, k := range []string{"0", "2", "3", "4"} {
		_, ok := c.Peek(k)
		require.True(t, ok, k)
	}
	require.EqualValues(t, 1, o.hits.Load())
	require.EqualValues(t, 5, o.misses.Load())
	require.EqualValues(t, 4*mib, o.bytes.Load())
}

func TestAddKeepsWithinBudget(t *testing.T) {
	c := New(2*mib, nil)
	c.Add("a", blob(mib, 'a'))
	c.Add("b", blob(mib, 'b'))
	c.Add("c", blob(mib, 'c'))
	_, ok := c.Peek("a")
	require.False(t, ok)
	got, ok := c.Peek("c")
	require.True(t, ok)
	require.Equal(t, blob(mib, 'c'), got)
	require.EqualValues(t, 2*mib, c.Bytes())
	c.Add("c", blob(mib, 'c')) // again: kept once
	require.EqualValues(t, 2*mib, c.Bytes())
}

func TestLargerThanBudgetServedNotKept(t *testing.T) {
	ctx := context.Background()
	c := New(mib, nil)
	c.Add("small", blob(mib/2, 's'))
	var calls atomic.Int64
	big := blob(2*mib, 'b')
	got, err := c.Get(ctx, "big", fetcher(big, &calls))
	require.NoError(t, err)
	require.Equal(t, big, got)
	_, ok := c.Peek("big")
	require.False(t, ok)
	_, ok = c.Peek("small")
	require.True(t, ok, "an object that cannot be kept evicts nothing")
	c.Add("big", big)
	_, ok = c.Peek("big")
	require.False(t, ok)
	require.EqualValues(t, mib/2, c.Bytes())
}

func TestZeroBudgetKeepsNothingButSharesFetches(t *testing.T) {
	ctx := context.Background()
	c := New(0, nil)
	c.Add("a", []byte("a"))
	_, ok := c.Peek("a")
	require.False(t, ok)
	release := make(chan struct{})
	var calls atomic.Int64
	fetch := func(context.Context) ([]byte, error) {
		calls.Add(1)
		<-release
		return []byte("data"), nil
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			got, err := c.Get(ctx, "k", fetch)
			require.NoError(t, err)
			require.Equal(t, []byte("data"), got)
		})
	}
	waitFetching(t, c, "k", 10)
	close(release)
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	require.Zero(t, c.Bytes())
}

// waitFetching waits until n callers wait on the fetch of key.
func waitFetching(t *testing.T, c *Cache, key string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		f := c.flights[key]
		return f != nil && f.waiters == n
	}, 5*time.Second, time.Millisecond)
}

func TestConcurrentGetsShareOneFetch(t *testing.T) {
	ctx := context.Background()
	c := New(64*mib, nil)
	data := blob(mib, 'x')
	release := make(chan struct{})
	var calls atomic.Int64
	fetch := func(context.Context) ([]byte, error) {
		calls.Add(1)
		<-release
		return data, nil
	}
	var wg sync.WaitGroup
	results := make([][]byte, 50)
	for i := range results {
		wg.Go(func() {
			got, err := c.Get(ctx, "cold", fetch)
			require.NoError(t, err)
			results[i] = got
		})
	}
	waitFetching(t, c, "cold", 50)
	close(release)
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	for _, r := range results {
		require.Equal(t, data, r)
	}
}

func TestFetchErrorReachesEveryWaiter(t *testing.T) {
	ctx := context.Background()
	c := New(64*mib, nil)
	boom := errors.New("boom")
	release := make(chan struct{})
	var calls atomic.Int64
	fetch := func(context.Context) ([]byte, error) {
		calls.Add(1)
		<-release
		return nil, boom
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			_, err := c.Get(ctx, "k", fetch)
			require.ErrorIs(t, err, boom)
		})
	}
	waitFetching(t, c, "k", 5)
	close(release)
	wg.Wait()
	require.EqualValues(t, 1, calls.Load())
	_, ok := c.Peek("k")
	require.False(t, ok)
	require.Zero(t, c.Bytes())
	got, err := c.Get(ctx, "k", fetcher([]byte("ok"), &calls))
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), got)
	require.EqualValues(t, 2, calls.Load(), "the next Get fetches again")
}

func TestWaiterWhoseContextEnds(t *testing.T) {
	c := New(64*mib, nil)
	release := make(chan struct{})
	var calls atomic.Int64
	fetchCtx := make(chan context.Context, 1)
	fetch := func(ctx context.Context) ([]byte, error) {
		calls.Add(1)
		fetchCtx <- ctx
		<-release
		return []byte("data"), nil
	}
	short, cancel := context.WithCancel(context.Background())
	shortErr := make(chan error, 1)
	go func() {
		_, err := c.Get(short, "k", fetch)
		shortErr <- err
	}()
	waitFetching(t, c, "k", 1)
	other := make(chan []byte, 1)
	go func() {
		got, err := c.Get(context.Background(), "k", fetch)
		require.NoError(t, err)
		other <- got
	}()
	waitFetching(t, c, "k", 2)
	cancel()
	require.ErrorIs(t, <-shortErr, context.Canceled)
	require.NoError(t, (<-fetchCtx).Err(), "the fetch goes on for the waiter left")
	close(release)
	require.Equal(t, []byte("data"), <-other)
	require.EqualValues(t, 1, calls.Load())
	_, ok := c.Peek("k")
	require.True(t, ok)
}

func TestLastWaiterLeavingCancelsTheFetch(t *testing.T) {
	c := New(64*mib, nil)
	fetchCtx := make(chan context.Context, 1)
	fetch := func(ctx context.Context) ([]byte, error) {
		fetchCtx <- ctx
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := c.Get(ctx, "k", fetch)
		done <- err
	}()
	fctx := <-fetchCtx
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	select {
	case <-fctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the fetch nobody waits for was not cancelled")
	}
	// A later Get starts a fetch of its own rather than joining the
	// cancelled one.
	var calls atomic.Int64
	got, err := c.Get(context.Background(), "k", fetcher([]byte("new"), &calls))
	require.NoError(t, err)
	require.Equal(t, []byte("new"), got)
	require.EqualValues(t, 1, calls.Load())
}

func TestPeekNeitherFetchesNorChangesRecency(t *testing.T) {
	ctx := context.Background()
	c := New(2*mib, nil)
	c.Add("a", blob(mib, 'a'))
	c.Add("b", blob(mib, 'b'))
	_, ok := c.Peek("a") // would make a the most recent if it counted
	require.True(t, ok)
	_, ok = c.Peek("missing")
	require.False(t, ok)
	c.Add("c", blob(mib, 'c'))
	_, ok = c.Peek("a")
	require.False(t, ok, "a stayed the least recently used")
	_, ok = c.Peek("b")
	require.True(t, ok)
	var calls atomic.Int64
	_, err := c.Get(ctx, "b", fetcher(nil, &calls))
	require.NoError(t, err)
	require.Zero(t, calls.Load())
}

func TestForget(t *testing.T) {
	c := New(4*mib, nil)
	c.Add("a", blob(mib, 'a'))
	c.Add("b", blob(mib, 'b'))
	c.Forget("a")
	c.Forget("missing")
	_, ok := c.Peek("a")
	require.False(t, ok)
	require.EqualValues(t, mib, c.Bytes())
}

// The cache never writes to the bytes it returns: what a caller got stays
// as it was, whatever the cache does afterwards (eviction, Forget, Add of
// the same key). The returned slice's capacity ends at its length, so an
// append by a caller copies rather than writing into stored bytes.
func TestReturnedSlicesAreNeverWritten(t *testing.T) {
	ctx := context.Background()
	c := New(2*mib, nil)
	var calls atomic.Int64
	backing := blob(2*mib, 'z')
	got, err := c.Get(ctx, "k", fetcher(backing[:mib], &calls))
	require.NoError(t, err)
	require.Equal(t, len(got), cap(got))
	_ = append(got, 'q')
	require.Equal(t, byte('z'), backing[mib], "an append did not write beyond the object")
	c.Add("other", blob(mib, 'o'))
	c.Add("third", blob(mib, 't')) // evicts k
	c.Forget("other")
	c.Add("k", blob(mib, 'n'))
	require.Equal(t, blob(mib, 'z'), got)
}

// Many goroutines read one object while it is added, evicted and fetched
// again; run with -race.
func TestConcurrentReadersOfOneObject(t *testing.T) {
	ctx := context.Background()
	c := New(3*mib, nil)
	data := blob(mib, 'r')
	var calls atomic.Int64
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 200 {
				got, err := c.Get(ctx, "seg", fetcher(data, &calls))
				require.NoError(t, err)
				if got[i%len(got)] != 'r' {
					t.Errorf("goroutine %d read %q", g, got[i%len(got)])
					return
				}
				switch i % 7 {
				case 0:
					c.Add(fmt.Sprint("other", g, i), blob(mib, 'o'))
				case 3:
					c.Forget("seg")
				case 5:
					_, _ = c.Peek("seg")
				}
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, c.Bytes(), int64(3*mib))
}

// A Forget while the key is being fetched: the waiters get the bytes, and
// they are not kept.
func TestForgetDuringFetch(t *testing.T) {
	c := New(4*mib, nil)
	release := make(chan struct{})
	got := make(chan []byte, 1)
	go func() {
		data, err := c.Get(context.Background(), "k", func(context.Context) ([]byte, error) {
			<-release
			return []byte("data"), nil
		})
		require.NoError(t, err)
		got <- data
	}()
	waitFetching(t, c, "k", 1)
	c.Forget("k")
	close(release)
	require.Equal(t, []byte("data"), <-got)
	_, ok := c.Peek("k")
	require.False(t, ok)
	require.Zero(t, c.Bytes())
}

// TestReaddedKeyOfAnotherLength (final review A, Q2): an object is never
// re-created with other bytes, and the cache checks the part of that it
// can check cheaply: a key added again with another length replaces the
// entry (the new bytes are served, never a slice of the old ones), and the
// event is counted and logged once; the same length keeps the entry.
func TestReaddedKeyOfAnotherLength(t *testing.T) {
	ctx := context.Background()
	o := &counts{}
	c := New(mib, o)
	var logged []string
	c.SetLogf(func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) })
	c.Add("seg", []byte("old"))
	c.Add("seg", []byte("old")) // a retried PUT that had landed: the same bytes
	require.Zero(t, c.Replaced())
	require.Empty(t, logged)

	c.Add("seg", []byte("longer"))
	got, ok := c.Peek("seg")
	require.True(t, ok)
	require.Equal(t, "longer", string(got))
	require.EqualValues(t, 6, c.Bytes())
	require.EqualValues(t, 6, o.bytes.Load())
	require.EqualValues(t, 1, c.Replaced())
	require.Len(t, logged, 1)
	require.Contains(t, logged[0], `"seg"`)
	require.Contains(t, logged[0], "3 bytes")
	require.Contains(t, logged[0], "6")

	// Through a fetch as well.
	var calls atomic.Int64
	c.Forget("seg")
	c.Add("seg", []byte("x"))
	c.Forget("seg")
	data, err := c.Get(ctx, "seg", fetcher([]byte("fetched"), &calls))
	require.NoError(t, err)
	require.Equal(t, "fetched", string(data))
	c.Add("seg", []byte("ab"))
	got, _ = c.Peek("seg")
	require.Equal(t, "ab", string(got))
	require.EqualValues(t, 2, c.Replaced())
	require.Len(t, logged, 2)
}
