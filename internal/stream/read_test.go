package stream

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

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/wire"
)

// countingStore counts Get calls on the wrapped store.
type countingStore struct {
	objstore.Store
	gets atomic.Int64
}

func (s *countingStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.gets.Add(1)
	return s.Store.Get(ctx, key)
}

func (e *logEnv) openOn(t *testing.T, s objstore.Store, mode Mode) *Log {
	t.Helper()
	l, err := Open(context.Background(), s, testPrefix, testKey, mode, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	return l
}

// readRange reads [off, end) with calls of at most max bytes.
func readRange(t *testing.T, l *Log, off, end uint64, max int) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	var out []byte
	for off < end {
		p, err := l.ReadAt(ctx, off, max)
		require.NoError(t, err)
		require.NotEmpty(t, p)
		require.LessOrEqual(t, len(p), max)
		out = append(out, p...)
		off += uint64(len(p))
	}
	require.Equal(t, end, off)
	return out
}

type readResult struct {
	p   []byte
	err error
}

// readAsync starts ReadAt in a goroutine.
func readAsync(ctx context.Context, l *Log, off uint64, max int) <-chan readResult {
	ch := make(chan readResult, 1)
	go func() {
		p, err := l.ReadAt(ctx, off, max)
		ch <- readResult{p, err}
	}()
	return ch
}

func requireBlocked(t *testing.T, ch <-chan readResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("ReadAt returned early: %d bytes, err %v", len(r.p), r.err)
	case <-time.After(50 * time.Millisecond):
	}
}

func awaitRead(t *testing.T, ch <-chan readResult) readResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(waitFor):
		t.Fatal("ReadAt did not return")
		return readResult{}
	}
}

func TestReadReturnsOnlyReleased(t *testing.T) {
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	orig := pattern(1000)
	require.NoError(t, l.Append(0, orig))
	require.NoError(t, l.Flush(context.Background()))
	l.Release(400)
	p, err := l.ReadAt(context.Background(), 0, 1<<20)
	require.NoError(t, err)
	require.Equal(t, orig[:400], p)
}

func TestReadBlocksUntilRelease(t *testing.T) {
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	orig := pattern(1000)
	require.NoError(t, l.Append(0, orig))
	require.NoError(t, l.Flush(context.Background()))
	l.Release(400)

	ch := readAsync(context.Background(), l, 400, 1<<20)
	requireBlocked(t, ch)
	l.Release(500)
	r := awaitRead(t, ch)
	require.NoError(t, r.err)
	require.Equal(t, orig[400:500], r.p)
}

func TestReadEOFAfterSeal(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeAtomic)
	orig := pattern(250)
	require.NoError(t, l.Append(0, orig))

	blocked := readAsync(ctx, l, 250, 1<<20)
	requireBlocked(t, blocked)
	require.NoError(t, l.Seal(ctx))
	require.ErrorIs(t, awaitRead(t, blocked).err, ErrEOF, "seal wakes a reader at the end")

	_, err := l.ReadAt(ctx, 250, 1<<20)
	require.ErrorIs(t, err, ErrEOF)
	_, err = l.ReadAt(ctx, 251, 1<<20)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrEOF)

	p, err := l.ReadAt(ctx, 200, 1<<20)
	require.NoError(t, err)
	require.Equal(t, orig[200:], p)
	require.Equal(t, orig, readRange(t, l, 0, 250, 1<<20))
}

func TestReadAcrossEpochs(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	orig := pattern(1000)
	require.NoError(t, l.Append(0, orig))
	require.NoError(t, l.Flush(ctx))
	l.Release(600)
	require.NoError(t, l.StartEpoch(ctx, 2, 600))
	require.NoError(t, l.Append(600, bytes.Repeat([]byte("X"), 50)))
	require.NoError(t, l.Flush(ctx))
	l.Release(650)

	want := append(append([]byte(nil), orig[:600]...), bytes.Repeat([]byte("X"), 50)...)
	require.Equal(t, want, readRange(t, l, 0, 650, 1<<20))

	// The same from object storage after reopening.
	require.NoError(t, l.Seal(ctx))
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, want, readRange(t, r, 0, 650, 1<<20))
	_, err := r.ReadAt(ctx, 650, 1)
	require.ErrorIs(t, err, ErrEOF)
}

func TestReadNeverBeyondValidLen(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeCheckpoint)
	orig := pattern(300)
	require.NoError(t, l.Append(0, orig))
	require.NoError(t, l.Flush(ctx)) // epoch-1 segments [0,100) [100,200) [200,300), all cached
	l.Release(150)
	require.NoError(t, l.StartEpoch(ctx, 2, 150))
	ys := bytes.Repeat([]byte("Y"), 150)
	require.NoError(t, l.Append(150, ys))
	require.NoError(t, l.Flush(ctx)) // epoch-2 segments [150,250) [250,300)
	l.Release(300)

	// The truncated segment yields only its valid bytes.
	p, err := l.ReadAt(ctx, 100, 1<<20)
	require.NoError(t, err)
	require.Equal(t, orig[100:150], p)
	// Offsets past the cut come from the new epoch, never the cached old bytes.
	p, err = l.ReadAt(ctx, 150, 1<<20)
	require.NoError(t, err)
	require.Equal(t, ys[:100], p)
	p, err = l.ReadAt(ctx, 250, 1<<20)
	require.NoError(t, err)
	require.Equal(t, ys[100:], p)

	want := append(append([]byte(nil), orig[:150]...), ys...)
	require.Equal(t, want, readRange(t, l, 0, 300, 1<<20))
	require.Equal(t, want, readRange(t, l, 0, 300, 7))
}

func TestReadColdFromStore(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	w := e.started(t, ModeReplay)
	orig := pattern(600)
	require.NoError(t, w.Append(0, orig))
	require.NoError(t, w.Flush(ctx))
	require.Len(t, e.objects(t, segmentExt), 6)

	for _, max := range []int{1 << 20, 30} {
		cs := &countingStore{Store: e.mem}
		r := e.openOn(t, cs, ModeReplay)
		require.Equal(t, orig, readRange(t, r, 0, 600, max))
		require.Equal(t, int64(6), cs.gets.Load(), "max %d: one fetch per segment", max)
	}
}

func TestReadColdGetError(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	w := e.started(t, ModeReplay)
	require.NoError(t, w.Append(0, pattern(200)))
	require.NoError(t, w.Flush(ctx))

	r := e.open(t, ModeReplay)
	boom := errors.New("boom")
	e.mem.FailNext("get", 1, boom)
	_, err := r.ReadAt(ctx, 0, 10)
	require.ErrorIs(t, err, boom)
	p, err := r.ReadAt(ctx, 0, 10)
	require.NoError(t, err)
	require.Equal(t, pattern(200)[:10], p)
}

func TestReadHotPathSkipsStore(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	e.opts.Cache = segcache.New(1<<20, nil)
	cs := &countingStore{Store: e.mem}
	l := e.openOn(t, cs, ModeReplay)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	orig := pattern(2000)
	var off uint64
	// Every segment written enters the cache, which holds them all, so the
	// reader is never served from the store.
	for _, n := range []uint64{100, 150, 30, 270, 400, 50, 400, 400, 200} {
		require.NoError(t, l.Append(off, orig[off:off+n]))
		require.NoError(t, l.Flush(ctx))
		require.Equal(t, orig[off:off+n], readRange(t, l, off, off+n, 64))
		off += n
	}
	require.Equal(t, uint64(2000), off)
	require.Zero(t, cs.gets.Load())
}

func TestReadCachedBytesSurviveLaterAppends(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	orig := pattern(400)
	// One Append holding more than a segment: the flushed segment's bytes
	// share the append buffer's backing array with the unflushed rest.
	require.NoError(t, l.Append(0, orig[:150]))
	require.NoError(t, l.Flush(ctx))
	require.NoError(t, l.Append(150, orig[150:]))
	require.NoError(t, l.Flush(ctx))
	require.Equal(t, orig, readRange(t, l, 0, 400, 1<<20))

	// Returned bytes are the caller's own.
	p, err := l.ReadAt(ctx, 0, 10)
	require.NoError(t, err)
	clear(p)
	require.Equal(t, orig[:10], readRange(t, l, 0, 10, 10))
}

func TestReadCancel(t *testing.T) {
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	ctx, cancel := context.WithCancel(context.Background())
	ch := readAsync(ctx, l, 0, 10)
	requireBlocked(t, ch)
	cancel()
	require.ErrorIs(t, awaitRead(t, ch).err, context.Canceled)
}

func TestReadMaxRespected(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	orig := pattern(250)
	require.NoError(t, l.Append(0, orig))
	require.NoError(t, l.Flush(ctx))

	p, err := l.ReadAt(ctx, 10, 7)
	require.NoError(t, err)
	require.Equal(t, orig[10:17], p)
	p, err = l.ReadAt(ctx, 249, 7)
	require.NoError(t, err)
	require.Equal(t, orig[249:], p)
	_, err = l.ReadAt(ctx, 0, 0)
	require.Error(t, err)
	_, err = l.ReadAt(ctx, 0, -1)
	require.Error(t, err)
}

func TestReadFencedWhileWaiting(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	ch := readAsync(ctx, l, 0, 10)
	requireBlocked(t, ch)

	foreign := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(ctx, SegmentKey(testPrefix, testKey, 1, 0), foreign, wire.CRC32C(foreign)))
	require.NoError(t, l.Append(0, []byte("mine")))
	require.ErrorIs(t, l.Flush(ctx), ErrFenced)
	require.ErrorIs(t, awaitRead(t, ch).err, ErrFenced)
}

func TestReadClosedWhileWaiting(t *testing.T) {
	e := newEnv(0)
	l, err := Open(context.Background(), e.mem, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	ch := readAsync(context.Background(), l, 0, 10)
	requireBlocked(t, ch)
	require.NoError(t, l.Close())
	r := awaitRead(t, ch)
	require.Error(t, r.err)
	require.NotErrorIs(t, r.err, ErrEOF)
}

func TestConcurrentReaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	e := newEnv(64)
	l := e.started(t, ModeReplay)
	orig := pattern(5000)

	const readers = 4
	got := make([][]byte, readers)
	errs := make([]error, readers)
	var wg sync.WaitGroup
	for i := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var off uint64
			for {
				p, err := l.ReadAt(ctx, off, 50+i*13)
				if errors.Is(err, ErrEOF) {
					return
				}
				if err != nil {
					errs[i] = err
					return
				}
				got[i] = append(got[i], p...)
				off += uint64(len(p))
			}
		}()
	}

	for off := 0; off < len(orig); off += 37 {
		end := min(off+37, len(orig))
		require.NoError(t, l.Append(uint64(off), orig[off:end]))
		if off%3 == 0 {
			require.NoError(t, l.Flush(ctx))
		}
	}
	require.NoError(t, l.Seal(ctx))
	wg.Wait()
	for i := range readers {
		require.NoError(t, errs[i], "reader %d", i)
		require.Equal(t, orig, got[i], "reader %d", i)
	}
}

// writeSegments writes n segments of e's segment size with a Log of its
// own and returns the bytes.
func (e *logEnv) writeSegments(t *testing.T, n int) []byte {
	t.Helper()
	w := e.started(t, ModeReplay)
	data := pattern(n * e.opts.SegmentBytes)
	require.NoError(t, w.Append(0, data))
	require.NoError(t, w.Flush(context.Background()))
	require.Len(t, e.objects(t, segmentExt), n)
	return data
}

// Two readers of one stream 20 segments apart, each reading forward in
// small steps, interleaved: each segment is fetched once in all.
func TestTwoReadersFetchEachSegmentOnce(t *testing.T) {
	ctx := context.Background()
	const seg, segs, apart, step = 100, 40, 20, 30
	e := newEnv(seg)
	data := e.writeSegments(t, segs)
	e.opts.Cache = segcache.New(1<<20, nil) // the reader's, cold
	r := e.open(t, ModeReplay)
	gets := e.mem.Calls(objstore.OpGet)
	read := func(off uint64) uint64 {
		p, err := r.ReadAt(ctx, off, step)
		require.NoError(t, err)
		require.Equal(t, data[off:off+uint64(len(p))], p)
		return off + uint64(len(p))
	}
	behind, ahead := uint64(0), uint64(apart*seg)
	for behind < segs*seg {
		if ahead < segs*seg {
			ahead = read(ahead)
		}
		behind = read(behind)
	}
	r.Close() // read-ahead finished or cancelled
	require.LessOrEqual(t, e.mem.Calls(objstore.OpGet)-gets, segs)
}

// A consumer that keeps up is served from its stream's newest segment,
// which the Log holds outside the budget, however many other streams fill
// the shared cache in between.
func TestKeepingUpNeedsNoStoreWhenOthersFillTheCache(t *testing.T) {
	ctx := context.Background()
	const seg = 100
	e := newEnv(seg)
	e.opts.Cache = segcache.New(10*seg, nil)
	l := e.started(t, ModeReplay)
	others := make([]*Log, 100)
	for i := range others {
		k := testKey
		k.Node = fmt.Sprintf("other%d", i)
		o, err := Open(ctx, e.mem, testPrefix, k, ModeReplay, e.opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, o.Close()) })
		require.NoError(t, o.StartEpoch(ctx, 1, 0))
		others[i] = o
	}
	gets := e.mem.Calls(objstore.OpGet)
	data := pattern(5 * seg)
	for i := range 5 {
		off := uint64(i * seg)
		require.NoError(t, l.Append(off, data[off:off+seg]))
		require.NoError(t, l.Flush(ctx))
		for _, o := range others { // each evicts what came before it
			require.NoError(t, o.Append(off, pattern(seg)))
			require.NoError(t, o.Flush(ctx))
		}
		require.Equal(t, data[off:off+seg], readRange(t, l, off, off+seg, 30))
	}
	require.Equal(t, gets, e.mem.Calls(objstore.OpGet))
	require.LessOrEqual(t, e.opts.Cache.Bytes(), int64(10*seg))
}

// A read crossing the middle of a segment that had to be fetched starts
// one fetch of the next segment of the view, which a reader arriving then
// finds; no more than that one is fetched ahead. A segment fetched ahead
// counts as fetched, so a reader moving forward keeps one segment ahead.
func TestReadAheadOneSegment(t *testing.T) {
	const seg = 100
	e := newEnv(seg)
	data := e.writeSegments(t, 4)
	c := segcache.New(1<<20, nil)
	e.opts.Cache = c
	r := e.open(t, ModeReplay)
	gets := e.mem.Calls(objstore.OpGet)
	cached := func(i int) bool {
		_, ok := c.Peek(SegmentKey(testPrefix, testKey, 1, uint64(i*seg)))
		return ok
	}
	fetched := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return e.mem.Calls(objstore.OpGet) == gets+n }, waitFor, time.Millisecond)
	}
	require.Equal(t, data[:30], readRange(t, r, 0, 30, 30))
	fetched(1)
	require.False(t, cached(1), "nothing fetched ahead before the middle")
	require.Equal(t, data[30:60], readRange(t, r, 30, 60, 30)) // crosses 50
	require.Eventually(t, func() bool { return cached(1) }, waitFor, time.Millisecond)
	fetched(2)
	require.False(t, cached(2), "one segment ahead, not more")
	require.Equal(t, data[60:seg+30], readRange(t, r, 60, seg+30, 30))
	fetched(2) // segment 1 is found
	require.Equal(t, data[seg+30:3*seg+60], readRange(t, r, seg+30, 3*seg+60, 30))
	require.Eventually(t, func() bool { return cached(3) }, waitFor, time.Millisecond)
	require.Equal(t, data[3*seg+60:], readRange(t, r, 3*seg+60, 4*seg, 30))
	require.NoError(t, r.Close())
	require.Equal(t, gets+4, e.mem.Calls(objstore.OpGet), "each segment once")
}

// blockingStore's Get waits for its context to end and records why.
type blockingStore struct {
	objstore.Store
	block   atomic.Bool
	started chan string
	ended   chan error
}

func (s *blockingStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if !s.block.Load() {
		return s.Store.Get(ctx, key)
	}
	s.started <- key
	<-ctx.Done()
	s.ended <- ctx.Err()
	return nil, 0, ctx.Err()
}

// The fetch ahead ends when the Log is closed.
func TestReadAheadEndsAtClose(t *testing.T) {
	ctx := context.Background()
	const seg = 100
	e := newEnv(seg)
	e.writeSegments(t, 2)
	e.opts.Cache = segcache.New(1<<20, nil)
	bs := &blockingStore{Store: e.mem, started: make(chan string, 1), ended: make(chan error, 1)}
	r, err := Open(ctx, bs, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	_, err = r.ReadAt(ctx, 0, 30)
	require.NoError(t, err)
	bs.block.Store(true)
	_, err = r.ReadAt(ctx, 30, 30)
	require.NoError(t, err)
	require.Equal(t, SegmentKey(testPrefix, testKey, 1, seg), <-bs.started)
	require.NoError(t, r.Close())
	select {
	case err := <-bs.ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(waitFor):
		t.Fatal("the fetch ahead outlived the Log")
	}
}

// Truncation at an epoch start forgets the cached segments at or above it;
// the reader is then served the new epoch's bytes.
func TestTruncationForgetsCachedSegments(t *testing.T) {
	ctx := context.Background()
	const seg = 100
	e := newEnv(seg)
	c := segcache.New(1<<20, nil)
	e.opts.Cache = c
	l := e.open(t, ModeCheckpoint)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	old := pattern(4 * seg)
	require.NoError(t, l.Append(0, old))
	require.NoError(t, l.Flush(ctx))
	l.Release(seg + 50)
	for i := range 4 {
		_, ok := c.Peek(SegmentKey(testPrefix, testKey, 1, uint64(i*seg)))
		require.True(t, ok, "segment %d entered the cache when written", i)
	}
	require.NoError(t, l.StartEpoch(ctx, 2, 2*seg))
	for i, kept := range []bool{true, true, false, false} {
		_, ok := c.Peek(SegmentKey(testPrefix, testKey, 1, uint64(i*seg)))
		require.Equal(t, kept, ok, "segment %d", i)
	}
	fresh := bytes.Repeat([]byte{'n'}, seg)
	require.NoError(t, l.Append(2*seg, fresh))
	require.NoError(t, l.Flush(ctx))
	l.Release(3 * seg)
	require.Equal(t, append(append([]byte(nil), old[:2*seg]...), fresh...), readRange(t, l, 0, 3*seg, 30))
}

// readAll reads [off, end) through r in steps of at most step bytes.
func readAll(t *testing.T, r Reader, data []byte, off, end uint64, step int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	for off < end {
		p, err := r.ReadAt(ctx, off, step)
		require.NoError(t, err)
		require.Equal(t, data[off:off+uint64(len(p))], p)
		off += uint64(len(p))
	}
}

// Without a cache budget a reader still fetches each segment once: it keeps
// the segment it reads until it moves on. Two readers of one stream at
// different places, interleaved, do not take it from each other.
func TestReaderHoldsItsSegmentWithoutABudget(t *testing.T) {
	const seg, segs, step = 100, 20, 30
	e := newEnv(seg)
	data := e.writeSegments(t, segs)
	e.opts.Cache = segcache.New(0, nil)
	l := e.open(t, ModeReplay)
	gets := e.mem.Calls(objstore.OpGet)
	one := l.NewReader()
	readAll(t, one, data, 0, segs*seg, step)
	one.Close()
	require.Equal(t, gets+segs, e.mem.Calls(objstore.OpGet), "one reader: one GET per segment")

	gets = e.mem.Calls(objstore.OpGet)
	a, b := l.NewReader(), l.NewReader()
	defer a.Close()
	defer b.Close()
	ctx := context.Background()
	offA, offB := uint64(0), uint64(segs/2*seg)
	for offA < segs/2*seg {
		for _, x := range []struct {
			r   Reader
			off *uint64
		}{{a, &offA}, {b, &offB}} {
			p, err := x.r.ReadAt(ctx, *x.off, step)
			require.NoError(t, err)
			require.Equal(t, data[*x.off:*x.off+uint64(len(p))], p)
			*x.off += uint64(len(p))
		}
	}
	require.Equal(t, gets+segs, e.mem.Calls(objstore.OpGet), "two readers: one GET per segment each")
}

// 32 readers of 32 streams, all cold, with a budget of 3 segments: each
// still fetches each segment about once (its current segment and the one
// fetched ahead for it are held for it outside the budget).
func TestManyColdReadersOnASmallBudget(t *testing.T) {
	ctx := context.Background()
	const seg, segs, streams, step = 100, 10, 32, 30
	mem := objstore.NewMem()
	opts := Options{SegmentBytes: seg}
	data := pattern(segs * seg)
	keys := make([]Key, streams)
	for i := range keys {
		keys[i] = testKey
		keys[i].Node = fmt.Sprintf("n%d", i)
		w, err := Open(ctx, mem, testPrefix, keys[i], ModeReplay, opts)
		require.NoError(t, err)
		require.NoError(t, w.StartEpoch(ctx, 1, 0))
		require.NoError(t, w.Append(0, data))
		require.NoError(t, w.Flush(ctx))
		require.NoError(t, w.Close())
	}
	opts.Cache = segcache.New(3*seg, nil)
	readers := make([]Reader, streams)
	for i, k := range keys {
		l, err := Open(ctx, mem, testPrefix, k, ModeReplay, opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, l.Close()) })
		readers[i] = l.NewReader()
	}
	gets := mem.Calls(objstore.OpGet)
	offs := make([]uint64, streams)
	for offs[0] < segs*seg {
		for i, r := range readers {
			p, err := r.ReadAt(ctx, offs[i], step)
			require.NoError(t, err)
			require.Equal(t, data[offs[i]:offs[i]+uint64(len(p))], p)
			offs[i] += uint64(len(p))
		}
	}
	for _, r := range readers {
		r.Close()
	}
	got := mem.Calls(objstore.OpGet) - gets
	require.LessOrEqual(t, float64(got)/float64(streams*segs), 1.2, "%d GETs for %d segments", got, streams*segs)
}
