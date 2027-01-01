package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

const waitFor = 2 * time.Second

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// sleepRecorder replaces the backoff sleep: it records each delay, runs
// onSleep if set, and returns at once.
type sleepRecorder struct {
	mu      sync.Mutex
	ds      []time.Duration
	onSleep func()
}

func (s *sleepRecorder) Sleep(ctx context.Context, d time.Duration) error {
	s.mu.Lock()
	s.ds = append(s.ds, d)
	hook := s.onSleep
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return ctx.Err()
}

func (s *sleepRecorder) setOnSleep(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onSleep = f
}

func (s *sleepRecorder) delays() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Duration(nil), s.ds...)
}

type logEnv struct {
	mem    *objstore.Mem
	clock  *fakeClock
	sleeps *sleepRecorder
	opts   Options
}

func newEnv(segmentBytes int) *logEnv {
	e := &logEnv{mem: objstore.NewMem(), clock: &fakeClock{t: time.Unix(1_000_000, 0)}, sleeps: &sleepRecorder{}}
	e.opts = Options{SegmentBytes: segmentBytes, Now: e.clock.Now, Sleep: e.sleeps.Sleep}
	return e
}

func (e *logEnv) open(t *testing.T, mode Mode) *Log {
	t.Helper()
	l, err := Open(context.Background(), e.mem, testPrefix, testKey, mode, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	return l
}

// started opens a log and starts epoch 1 at offset 0.
func (e *logEnv) started(t *testing.T, mode Mode) *Log {
	t.Helper()
	l := e.open(t, mode)
	require.NoError(t, l.StartEpoch(context.Background(), 1, 0))
	return l
}

// content reads the valid view of the stream back from the store.
func (e *logEnv) content(t *testing.T) []byte {
	t.Helper()
	ctx := context.Background()
	objs, err := e.mem.List(ctx, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	ix, err := BuildIndex(objs)
	require.NoError(t, err)
	var out []byte
	for _, s := range ix.Segments {
		data, _, err := e.mem.Get(ctx, s.Key)
		require.NoError(t, err)
		out = append(out, data[:s.ValidLen]...)
	}
	return out
}

// objects lists the stored objects whose key ends in ext.
func (e *logEnv) objects(t *testing.T, ext string) []objstore.ObjectInfo {
	t.Helper()
	objs, err := e.mem.List(context.Background(), PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	var out []objstore.ObjectInfo
	for _, o := range objs {
		if strings.HasSuffix(o.Key, ext) {
			out = append(out, o)
		}
	}
	return out
}

func pattern(n int) []byte {
	p := make([]byte, n)
	for i := range p {
		p[i] = byte(i*7 + i/251)
	}
	return p
}

func TestAppendFlushesAtSize(t *testing.T) {
	e := newEnv(1024)
	e.opts.SegmentAge = 100 * time.Millisecond // flusher polls every 10 ms
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(2500)))
	require.Eventually(t, func() bool { return l.Durable() == 2048 }, waitFor, time.Millisecond)

	// The leftover keeps the age of the bytes it was appended with: many
	// poll ticks pass without the fake clock moving, and it stays buffered.
	time.Sleep(10 * 10 * time.Millisecond)
	require.Equal(t, uint64(2048), l.Durable())
	require.Len(t, e.objects(t, segmentExt), 2)

	e.clock.Advance(e.opts.SegmentAge)
	require.Eventually(t, func() bool { return l.Durable() == 2500 }, waitFor, time.Millisecond)
	require.Len(t, e.objects(t, segmentExt), 3)
}

func TestAppendFlushesAtAge(t *testing.T) {
	e := newEnv(1024)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(10)))
	require.Equal(t, uint64(0), l.Durable())
	e.clock.Advance(time.Second)
	require.Eventually(t, func() bool { return l.Durable() == 10 }, waitFor, time.Millisecond)
}

func TestSegmentsAreRawBytes(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	want := pattern(350)
	for off := 0; off < len(want); off += 70 {
		require.NoError(t, l.Append(uint64(off), want[off:off+70]))
	}
	require.NoError(t, l.Flush(context.Background()))
	var got []byte
	for _, o := range e.objects(t, segmentExt) {
		data, _, err := e.mem.Get(context.Background(), o.Key)
		require.NoError(t, err)
		got = append(got, data...)
	}
	require.Equal(t, want, got)
}

func TestReplayReleasesOnDurable(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(250)))
	require.NoError(t, l.Flush(context.Background()))
	require.Equal(t, uint64(250), l.Durable())
	require.Equal(t, l.Durable(), l.Released())
}

func TestCheckpointHoldsRelease(t *testing.T) {
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	require.NoError(t, l.Append(0, pattern(1000)))
	require.NoError(t, l.Flush(context.Background()))
	require.Equal(t, uint64(0), l.Released())
	l.Release(700)
	require.Equal(t, uint64(700), l.Released())
	l.Release(1 << 40)
	require.Equal(t, uint64(1000), l.Released())
	l.Release(500)
	require.Equal(t, uint64(1000), l.Released(), "release never moves back")
}

func TestAtomicReleasesOnlyOnSeal(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeAtomic)
	require.NoError(t, l.Append(0, pattern(250)))
	require.NoError(t, l.Flush(context.Background()))
	l.Release(250)
	require.Equal(t, uint64(0), l.Released())
	require.NoError(t, l.Seal(context.Background()))
	require.Equal(t, uint64(250), l.Released())
}

func TestAppendIdempotentResend(t *testing.T) {
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, []byte("abcdef")))
	require.NoError(t, l.Append(2, []byte("cdefgh")))
	require.NoError(t, l.Append(1, []byte("bcd")))
	require.Equal(t, uint64(8), l.Next())
	require.ErrorIs(t, l.Append(100, []byte("x")), ErrOffset)
	require.NoError(t, l.Flush(context.Background()))
	require.Equal(t, []byte("abcdefgh"), e.content(t))
}

func TestSealWritesMarkerWithCombinedCRC(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	want := pattern(250)
	require.NoError(t, l.Append(0, want))
	require.NoError(t, l.Seal(context.Background()))
	require.Len(t, e.objects(t, segmentExt), 3)

	data, _, err := e.mem.Get(context.Background(), SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"bytes":250,"crc32c":"%08x"}`, wire.CRC32C(want)), string(data))
	sealed, length := l.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(250), length)
}

func TestReopenRebuilds(t *testing.T) {
	for _, mode := range []Mode{ModeReplay, ModeCheckpoint, ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			e := newEnv(100)
			l, err := Open(ctx, e.mem, testPrefix, testKey, mode, e.opts)
			require.NoError(t, err)
			require.NoError(t, l.StartEpoch(ctx, 1, 0))
			require.NoError(t, l.Append(0, pattern(300)))
			require.NoError(t, l.Flush(ctx))
			l.Release(200)
			require.NoError(t, l.Close())

			r := e.open(t, mode)
			require.Equal(t, uint64(300), r.Durable())
			sealed, _ := r.Sealed()
			require.False(t, sealed)
			wantReleased := map[Mode]uint64{ModeReplay: 300, ModeCheckpoint: 0, ModeAtomic: 0}[mode]
			require.Equal(t, wantReleased, r.Released())

			require.NoError(t, r.Seal(ctx))
			require.NoError(t, r.Close())

			s := e.open(t, mode)
			require.Equal(t, uint64(300), s.Durable())
			sealed, length := s.Sealed()
			require.True(t, sealed)
			require.Equal(t, uint64(300), length)
			require.Equal(t, uint64(300), s.Released())
		})
	}
}

func TestStartEpochTruncatesUnreleasedTail(t *testing.T) {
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

	want := append(append([]byte(nil), orig[:600]...), bytes.Repeat([]byte("X"), 50)...)
	require.Equal(t, want, e.content(t))
	require.Equal(t, uint64(650), l.Durable())

	// Seal must CRC only the valid part of the truncated epoch-1 segment.
	require.NoError(t, l.Seal(ctx))
	data, _, err := e.mem.Get(ctx, SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	require.JSONEq(t, fmt.Sprintf(`{"bytes":650,"crc32c":"%08x"}`, wire.CRC32C(want)), string(data))
}

func TestEmptySeal(t *testing.T) {
	e := newEnv(0)
	l := e.open(t, ModeAtomic)
	require.NoError(t, l.Seal(context.Background()))
	sealed, length := l.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(0), length)
	_, _, err := e.mem.Head(context.Background(), SealedKey(testPrefix, testKey))
	require.NoError(t, err)
}

func TestPutTransientFailureRetried(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	want := pattern(260)
	e.mem.FailNext("put", 3, errors.New("boom"))
	require.NoError(t, l.Append(0, want[:250]))
	require.NoError(t, l.Flush(ctx))
	require.Equal(t, uint64(250), l.Durable())
	require.Len(t, e.objects(t, segmentExt), 3)
	ms := time.Millisecond
	require.Equal(t, []time.Duration{100 * ms, 200 * ms, 400 * ms}, e.sleeps.delays())

	// Backoff doubles up to 5 s and stays there.
	e.mem.FailNext("put", 8, errors.New("boom"))
	require.NoError(t, l.Append(250, want[250:]))
	require.NoError(t, l.Flush(ctx))
	require.Equal(t, []time.Duration{100 * ms, 200 * ms, 400 * ms,
		100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms, 5 * time.Second, 5 * time.Second},
		e.sleeps.delays())
	require.Equal(t, want, e.content(t))
	require.Len(t, e.objects(t, segmentExt), 4)
}

func TestPutRetryStopsWhenContextEnds(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	e.mem.FailNext("put", 1000, errors.New("boom"))
	require.NoError(t, l.Append(0, pattern(10)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, l.Flush(ctx), context.Canceled)
	require.Equal(t, uint64(0), l.Durable())
}

func TestPutLandedButErrored(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	want := pattern(250)
	e.mem.PutSucceedsButReportsError(1)
	require.NoError(t, l.Append(0, want))
	require.NoError(t, l.Flush(context.Background()))
	require.Equal(t, uint64(250), l.Durable())
	require.Len(t, e.objects(t, segmentExt), 3)
	require.Equal(t, want, e.content(t))
}

func TestForeignSegmentFences(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	foreign := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(ctx, SegmentKey(testPrefix, testKey, 1, 0), foreign, wire.CRC32C(foreign)))
	require.NoError(t, l.Append(0, []byte("mine")))
	require.ErrorIs(t, l.Flush(ctx), ErrFenced)
	require.ErrorIs(t, l.Append(4, []byte("more")), ErrFenced)
	require.ErrorIs(t, l.Flush(ctx), ErrFenced)
	require.ErrorIs(t, l.Seal(ctx), ErrFenced)
	require.Equal(t, uint64(0), l.Durable())
}

func TestStartEpochWritesMarkerFirst(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.open(t, ModeReplay)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	size, _, err := e.mem.Head(ctx, EpochKey(testPrefix, testKey, 1, 0))
	require.NoError(t, err)
	require.Equal(t, int64(0), size)

	// Starting the next epoch flushes what the previous one buffered.
	require.NoError(t, l.Append(0, []byte("abc")))
	require.NoError(t, l.StartEpoch(ctx, 2, 3))
	_, _, err = e.mem.Head(ctx, SegmentKey(testPrefix, testKey, 1, 0))
	require.NoError(t, err)
	_, _, err = e.mem.Head(ctx, EpochKey(testPrefix, testKey, 2, 3))
	require.NoError(t, err)
	require.Equal(t, uint64(3), l.Durable())
	require.Equal(t, uint64(3), l.Next())

	require.Error(t, l.StartEpoch(ctx, 2, 3), "epoch must exceed every epoch seen")
	require.Error(t, l.StartEpoch(ctx, 3, 4), "at must not exceed Durable")

	// A marker that already exists (an earlier attempt landed) is success.
	require.NoError(t, e.mem.PutIfAbsent(ctx, EpochKey(testPrefix, testKey, 3, 3), nil, wire.CRC32C(nil)))
	require.NoError(t, l.StartEpoch(ctx, 3, 3))
	require.NoError(t, l.Append(3, []byte("d")))
	require.NoError(t, l.Flush(ctx))
	require.Equal(t, []byte("abcd"), e.content(t))
}

func TestStartEpochRefusesBelowReleased(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	require.NoError(t, l.Append(0, pattern(1000)))
	require.NoError(t, l.Flush(ctx))
	l.Release(600)

	require.Error(t, l.StartEpoch(ctx, 2, 500), "released bytes must never be retracted")
	require.Equal(t, uint64(600), l.Released())
	require.Equal(t, uint64(1000), l.Durable())
	require.NoError(t, l.Append(l.Next(), []byte("more")), "epoch 1 still accepts appends")
	require.NoError(t, l.Flush(ctx))
	require.Len(t, e.objects(t, epochExt), 1, "no marker written")

	require.NoError(t, l.StartEpoch(ctx, 2, 600))
	require.Equal(t, uint64(600), l.Released())
	require.Equal(t, uint64(600), l.Durable())
}

func TestStartEpochTruncatesUnreleased(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeAtomic)
	require.NoError(t, l.Append(0, pattern(100)))
	require.NoError(t, l.StartEpoch(ctx, 2, 40))
	require.Equal(t, uint64(40), l.Durable())
	require.Equal(t, uint64(40), l.Next())
	require.Equal(t, uint64(0), l.Released())
}

func TestResumeEpoch(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	empty := e.open(t, ModeReplay)
	require.Error(t, empty.ResumeEpoch(ctx, 0), "no epoch to resume")

	w := e.started(t, ModeReplay)
	require.NoError(t, w.Append(0, pattern(100)))
	require.NoError(t, w.Flush(ctx))

	r := e.open(t, ModeReplay)
	require.Error(t, r.ResumeEpoch(ctx, 2), "only the highest epoch can be resumed")
	require.NoError(t, r.ResumeEpoch(ctx, 1))
	require.Equal(t, uint64(100), r.Next())
	require.NoError(t, r.Append(100, pattern(10)))
	require.NoError(t, r.Flush(ctx))
	_, _, err := e.mem.Head(ctx, SegmentKey(testPrefix, testKey, 1, 100))
	require.NoError(t, err)
	require.Len(t, e.objects(t, epochExt), 1, "resume writes no marker")
	require.Equal(t, uint64(110), r.Durable())
}

func TestAppendBeforeEpoch(t *testing.T) {
	e := newEnv(0)
	l := e.open(t, ModeReplay)
	require.ErrorIs(t, l.Append(0, []byte("x")), ErrNoEpoch)
}

func TestFlushSplitsIntoSegments(t *testing.T) {
	e := newEnv(1024)
	l := e.started(t, ModeReplay)
	want := pattern(2560)
	require.NoError(t, l.Append(0, want))
	require.NoError(t, l.Flush(context.Background()))
	segs := e.objects(t, segmentExt)
	require.Len(t, segs, 3)
	for _, s := range segs {
		require.LessOrEqual(t, s.Size, int64(1024))
		require.Positive(t, s.Size)
	}
	require.Equal(t, want, e.content(t))
}

func TestSealedRejectsWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeAtomic)
	require.NoError(t, l.Append(0, []byte("abc")))
	require.NoError(t, l.Seal(ctx))
	require.ErrorIs(t, l.Append(3, []byte("d")), ErrSealed)
	require.ErrorIs(t, l.StartEpoch(ctx, 2, 3), ErrSealed)
	require.ErrorIs(t, l.ResumeEpoch(ctx, 1), ErrSealed)
	require.NoError(t, l.Seal(ctx), "Seal is idempotent")

	r := e.open(t, ModeAtomic)
	sealed, length := r.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(3), length)
	require.ErrorIs(t, r.Append(3, []byte("d")), ErrSealed)
}

func TestReleasedSegments(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	want := pattern(250)
	require.NoError(t, l.Append(0, want))
	require.NoError(t, l.Flush(ctx))
	wantRefs := []wire.SegmentRef{
		{Start: 0, Len: 100, CRC: wire.CRC32C(want[:100])},
		{Start: 100, Len: 100, CRC: wire.CRC32C(want[100:200])},
		{Start: 200, Len: 50, CRC: wire.CRC32C(want[200:])},
	}
	refs, err := l.ReleasedSegments(ctx)
	require.NoError(t, err)
	require.Equal(t, wantRefs, refs)

	// After reopening, CRCs come from the store.
	r := e.open(t, ModeReplay)
	refs, err = r.ReleasedSegments(ctx)
	require.NoError(t, err)
	require.Equal(t, wantRefs, refs)

	// Checkpoint mode: only the released prefix is returned.
	c := newEnv(100)
	cl := c.started(t, ModeCheckpoint)
	require.NoError(t, cl.Append(0, want))
	require.NoError(t, cl.Flush(ctx))
	refs, err = cl.ReleasedSegments(ctx)
	require.NoError(t, err)
	require.Empty(t, refs)
	cl.Release(200)
	refs, err = cl.ReleasedSegments(ctx)
	require.NoError(t, err)
	require.Equal(t, wantRefs[:2], refs)
	cl.Release(220)
	_, err = cl.ReleasedSegments(ctx)
	require.Error(t, err, "released offset inside a segment")

	// A released segment truncated by a later epoch is only partially valid.
	p := newEnv(0)
	pl := p.started(t, ModeCheckpoint)
	require.NoError(t, pl.Append(0, want))
	require.NoError(t, pl.Flush(ctx))
	pl.Release(100)
	require.NoError(t, pl.StartEpoch(ctx, 2, 100))
	_, err = pl.ReleasedSegments(ctx)
	require.Error(t, err)
}

func TestSubscribeSignals(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	ch, cancel := l.Subscribe()
	defer cancel()
	select {
	case <-ch:
		t.Fatal("no change yet")
	default:
	}
	require.NoError(t, l.Append(0, pattern(10)))
	require.NoError(t, l.Flush(ctx))
	l.Release(5)
	l.Release(10)
	// Signals coalesce: one is pending, not three.
	<-ch
	select {
	case <-ch:
		t.Fatal("signals should coalesce")
	default:
	}
	require.NoError(t, l.Seal(ctx))
	<-ch
}

func TestSealedMarkerFormat(t *testing.T) {
	body, err := json.Marshal(sealedMarker{Bytes: 7, CRC32C: "0000abcd"})
	require.NoError(t, err)
	require.Equal(t, `{"bytes":7,"crc32c":"0000abcd"}`, string(body))
}

func TestStartEpochAmbiguousMarkerNoRollback(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, []byte("abc")))
	require.NoError(t, l.Flush(bg))

	// The marker lands, the put reports an error, and the retry is cut short.
	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.PutSucceedsButReportsError(1)
	require.Error(t, l.StartEpoch(ctx, 2, 3))
	e.sleeps.setOnSleep(nil)

	require.ErrorIs(t, l.Append(3, []byte("def")), ErrNoEpoch, "old epoch must not reopen")
	require.Error(t, l.ResumeEpoch(bg, 1), "old epoch must not resume")
	require.Error(t, l.StartEpoch(bg, 2, 2), "retry must use the same at")
	require.Error(t, l.StartEpoch(bg, 3, 3), "retry must use the same epoch")
	require.NoError(t, l.StartEpoch(bg, 2, 3))

	require.NoError(t, l.Append(3, []byte("def")))
	require.NoError(t, l.Flush(bg))
	require.Equal(t, []byte("abcdef"), e.content(t))
	objs, err := e.mem.List(bg, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	ix, err := BuildIndex(objs)
	require.NoError(t, err)
	require.Equal(t, ix.End, l.Durable())
	require.Equal(t, uint64(6), l.Released())
}

func TestSealAmbiguousMarkerNoRollback(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, []byte("abc")))
	require.NoError(t, l.Flush(bg))

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.PutSucceedsButReportsError(1)
	require.Error(t, l.Seal(ctx))
	e.sleeps.setOnSleep(nil)

	require.ErrorIs(t, l.Append(3, []byte("def")), ErrSealed)
	require.Error(t, l.StartEpoch(bg, 2, 3))
	require.NoError(t, l.Seal(bg))
	sealed, length := l.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(3), length)

	r := e.open(t, ModeReplay)
	sealed, length = r.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(3), length)
}

func TestFencingWakesSubscribers(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	ch, cancel := l.Subscribe()
	defer cancel()
	foreign := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(ctx, SegmentKey(testPrefix, testKey, 1, 0), foreign, wire.CRC32C(foreign)))
	require.NoError(t, l.Append(0, []byte("mine")))
	require.ErrorIs(t, l.Flush(ctx), ErrFenced)
	select {
	case <-ch:
	default:
		t.Fatal("fencing must signal subscribers")
	}
}

func TestReplayStartEpochRequiresDurable(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(10)))
	require.NoError(t, l.Flush(ctx))
	require.Error(t, l.StartEpoch(ctx, 2, 5), "replay must not truncate released bytes")
	require.Equal(t, uint64(10), l.Released())
	require.NoError(t, l.StartEpoch(ctx, 2, 10))
}

func TestReleaseHeldAtUnconfirmedEpochStart(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeCheckpoint)
	require.NoError(t, l.Append(0, pattern(1000)))
	require.NoError(t, l.Flush(bg))
	l.Release(600)

	// The marker may have landed: nothing above its start may be released.
	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.PutSucceedsButReportsError(1)
	require.Error(t, l.StartEpoch(ctx, 2, 700))
	e.sleeps.setOnSleep(nil)

	l.Release(1000)
	require.Equal(t, uint64(700), l.Released())
	require.NoError(t, l.StartEpoch(bg, 2, 700), "the retry must still succeed")
	require.Equal(t, uint64(700), l.Released())
	require.Equal(t, uint64(700), l.Durable())
}

func TestFencedReported(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.False(t, l.Fenced())
	foreign := []byte("someone else")
	require.NoError(t, e.mem.PutIfAbsent(ctx, SegmentKey(testPrefix, testKey, 1, 0), foreign, wire.CRC32C(foreign)))
	require.NoError(t, l.Append(0, []byte("mine")))
	require.ErrorIs(t, l.Flush(ctx), ErrFenced)
	require.True(t, l.Fenced())
}

func TestMaxEpochAndEpochStart(t *testing.T) {
	ctx := context.Background()
	e := newEnv(0)
	l := e.open(t, ModeCheckpoint)
	require.Equal(t, 0, l.MaxEpoch())
	_, ok := l.EpochStart(1)
	require.False(t, ok)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	require.NoError(t, l.Append(0, pattern(100)))
	require.NoError(t, l.Flush(ctx))
	require.NoError(t, l.StartEpoch(ctx, 3, 40))
	require.Equal(t, 3, l.MaxEpoch())
	at, ok := l.EpochStart(3)
	require.True(t, ok)
	require.Equal(t, uint64(40), at)

	// A reopened log reports the stored markers.
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, 3, r.MaxEpoch())
	at, ok = r.EpochStart(1)
	require.True(t, ok)
	require.Equal(t, uint64(0), at)
	at, ok = r.EpochStart(3)
	require.True(t, ok)
	require.Equal(t, uint64(40), at)
	_, ok = r.EpochStart(2)
	require.False(t, ok)
}

func TestEpochStartsAbove(t *testing.T) {
	e := newEnv(1024)
	l := e.started(t, ModeCheckpoint)
	ctx := context.Background()
	require.NoError(t, l.Append(0, pattern(3000)))
	require.NoError(t, l.Flush(ctx))
	require.NoError(t, l.StartEpoch(ctx, 3, 1000))
	require.ElementsMatch(t, []uint64{0, 1000}, l.EpochStartsAbove(0))
	require.Equal(t, []uint64{1000}, l.EpochStartsAbove(1))
	require.Equal(t, []uint64{1000}, l.EpochStartsAbove(2))
	require.Empty(t, l.EpochStartsAbove(3))

	// A fresh Log over the same store knows the same starts.
	l2 := e.open(t, ModeCheckpoint)
	require.Equal(t, []uint64{1000}, l2.EpochStartsAbove(1))
}

// An interrupted Seal stays pending until retried; a running one is not
// reported pending.
func TestSealPending(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(150)))
	require.NoError(t, l.Flush(context.Background()))
	require.False(t, l.SealPending())

	ctx, cancel := context.WithCancel(context.Background())
	e.sleeps.setOnSleep(func() {
		require.False(t, l.SealPending(), "pending while the Seal runs")
		cancel()
	})
	e.mem.FailNext("put", 1, errors.New("lost"))
	require.Error(t, l.Seal(ctx))
	require.True(t, l.SealPending())
	sealed, _ := l.Sealed()
	require.False(t, sealed)

	e.sleeps.setOnSleep(nil)
	require.NoError(t, l.Seal(context.Background()))
	require.False(t, l.SealPending())
	sealed, n := l.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(150), n)
}

// TestOnRelease: OnRelease is told every advance of the released offset by
// the Log's own writes, in each mode, and nothing when a Log opened on an
// existing stream starts further on.
func TestOnRelease(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []Mode{ModeReplay, ModeCheckpoint, ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(100)
			var told atomic.Uint64
			e.opts.OnRelease = func(n uint64) { told.Add(n) }
			l := e.started(t, mode)
			require.NoError(t, l.Append(0, pattern(250)))
			require.NoError(t, l.Flush(ctx))
			l.Release(120)
			l.Release(80) // lower: nothing
			require.Equal(t, l.Released(), told.Load())
			require.NoError(t, l.Seal(ctx))
			require.Equal(t, uint64(250), told.Load())

			told.Store(0)
			r := e.open(t, mode)
			require.Equal(t, uint64(250), r.Released())
			require.NoError(t, r.Seal(ctx))
			require.Zero(t, told.Load(), "released when opened, not by this Log")
		})
	}
}

// slowPuts blocks every PUT until it is let go.
type slowPuts struct {
	*objstore.Mem
	began chan []byte
	let   chan struct{}
}

func (s *slowPuts) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if s.began != nil {
		s.began <- data
		<-s.let
	}
	return s.Mem.PutIfAbsent(ctx, key, data, crc)
}

// A PUT holds a copy of its segment, never the append buffer's array: while it
// runs, appends may move the buffer to another array, and the old one is free.
func TestSlowPutDoesNotHoldTheBuffer(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	s := &slowPuts{Mem: e.mem}
	l, err := Open(ctx, s, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	require.NoError(t, l.acquire(ctx)) // the background flusher stays out
	data := pattern(400)
	require.NoError(t, l.Append(0, data[:250]))
	s.began, s.let = make(chan []byte), make(chan struct{})
	flushed := make(chan error, 1)
	go func() { flushed <- l.flushHeld(ctx, true) }()
	for i := range 3 {
		put := <-s.began
		l.mu.Lock()
		require.NotSame(t, &l.buf[:1][0], &put[0])
		require.LessOrEqual(t, cap(put), 128, "a segment, not the window")
		l.mu.Unlock()
		require.NoError(t, l.Append(uint64(250+50*i), data[250+50*i:300+50*i]))
		s.let <- struct{}{}
	}
	require.NoError(t, <-flushed)
	s.began = nil
	require.NoError(t, l.flushHeld(ctx, true))
	l.releaseToken()
	require.Equal(t, data, e.content(t))
}

// After a flush that leaves bytes unflushed, they move to the front of the
// buffer's array, which keeps its capacity: appends fill it again rather
// than growing a second array.
func TestFlushKeepsTheBuffersArray(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	data := pattern(400)
	require.NoError(t, l.Append(0, data[:150]))
	l.mu.Lock()
	front, capacity := &l.buf[:1][0], cap(l.buf)
	l.mu.Unlock()
	require.NoError(t, l.acquire(ctx))
	require.NoError(t, l.flushHeld(ctx, false)) // one segment; 50 bytes stay
	l.releaseToken()
	l.mu.Lock()
	require.Len(t, l.buf, 50)
	require.Same(t, front, &l.buf[:1][0])
	require.Equal(t, capacity, cap(l.buf))
	require.Equal(t, data[100:150], l.buf)
	l.mu.Unlock()
	require.NoError(t, l.Append(150, data[150:]))
	require.NoError(t, l.Flush(ctx))
	require.Equal(t, data, e.content(t))
}
