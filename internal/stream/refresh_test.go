package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
)

// notified reports whether ch has a signal waiting.
func notified(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// TestRefreshAdoptsForeignAppends: a Log opened as a reader, while another
// Log on the same stream (another coordinator) appends and seals, takes
// the stored segments, epoch and seal on Refresh, growing only, and wakes
// its subscribers.
func TestRefreshAdoptsForeignAppends(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	reader := e.open(t, ModeReplay)
	writer := e.started(t, ModeReplay)
	data := pattern(3000)
	require.NoError(t, writer.Append(0, data[:1500]))
	require.NoError(t, writer.Flush(ctx))

	sub, cancel := reader.Subscribe()
	defer cancel()
	require.NoError(t, reader.Refresh(ctx))
	require.True(t, notified(sub), "subscribers were not woken")
	require.EqualValues(t, 1500, reader.Durable())
	require.EqualValues(t, 1500, reader.Released())
	require.Equal(t, 1, reader.MaxEpoch())
	got, err := reader.ReadAt(ctx, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, data[:len(got)], got)

	require.NoError(t, reader.Refresh(ctx))
	require.False(t, notified(sub), "a refresh that found nothing new woke subscribers")

	require.NoError(t, writer.Append(1500, data[1500:]))
	require.NoError(t, writer.Seal(ctx))
	require.NoError(t, reader.Refresh(ctx))
	require.True(t, notified(sub))
	sealed, length := reader.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 3000, length)
	require.EqualValues(t, 3000, reader.Released())
	var all []byte
	for off := uint64(0); ; {
		b, err := reader.ReadAt(ctx, off, 4096)
		if errors.Is(err, ErrEOF) {
			break
		}
		require.NoError(t, err)
		all = append(all, b...)
		off += uint64(len(b))
	}
	require.Equal(t, data, all)
	require.ErrorIs(t, reader.Append(3000, []byte("x")), ErrSealed)
}

// TestRefreshDoesNotDisturbLiveWriter: a Log with bytes of its own in
// flight is left alone by Refresh; its writes go on at the right offsets.
func TestRefreshDoesNotDisturbLiveWriter(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	e.opts.SegmentAge = time.Hour
	w := e.started(t, ModeReplay)
	data := pattern(2500)
	require.NoError(t, w.Append(0, data[:1024]))
	require.Eventually(t, func() bool { return w.Durable() == 1024 }, waitFor, time.Millisecond)
	require.NoError(t, w.Append(1024, data[1024:1500])) // buffered

	require.NoError(t, w.Refresh(ctx))
	require.EqualValues(t, 1024, w.Durable())
	require.EqualValues(t, 1500, w.Next())
	require.NoError(t, w.Append(1500, data[1500:]))
	require.NoError(t, w.Seal(ctx))
	require.Equal(t, data, e.content(t))

	// An idle writer whose stream nobody else wrote: nothing changes.
	e2 := newEnv(1024)
	w2 := e2.started(t, ModeReplay)
	require.NoError(t, w2.Append(0, data[:700]))
	require.NoError(t, w2.Flush(ctx))
	require.NoError(t, w2.Refresh(ctx))
	require.EqualValues(t, 700, w2.Durable())
	require.NoError(t, w2.Append(700, data[700:900]))
	require.NoError(t, w2.Flush(ctx))
	require.Equal(t, data[:900], e2.content(t))
}

// TestRefreshFencesOnContradiction: stored segments that contradict bytes
// this Log has already released fence it, as a conflicting write does.
func TestRefreshFencesOnContradiction(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	first := e.started(t, ModeReplay)
	require.NoError(t, first.Append(0, pattern(2048)))
	require.NoError(t, first.Flush(ctx))
	reader := e.open(t, ModeReplay)
	require.EqualValues(t, 2048, reader.Released())

	// A newer epoch that starts below what reader has released.
	other := e.open(t, ModeCheckpoint)
	require.NoError(t, other.StartEpoch(ctx, 2, 1000))
	require.ErrorIs(t, reader.Refresh(ctx), ErrFenced)
	require.True(t, reader.Fenced())
}

// TestFollowRefreshesWhileReadersWait: a Log told to follow refreshes on its
// own, at RefreshInterval, while a reader waits and follow says no writer
// is live here; a waiting ReadAt then returns the foreign bytes.
func TestFollowRefreshesWhileReadersWait(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	e.opts.RefreshInterval = 20 * time.Millisecond
	e.opts.Now = time.Now
	reader := e.open(t, ModeReplay)
	live := make(chan bool, 1)
	live <- false
	reader.Follow(func() bool { v := <-live; live <- v; return !v })

	writer := e.started(t, ModeReplay)
	require.NoError(t, writer.Append(0, pattern(100)))
	require.NoError(t, writer.Flush(ctx))
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	got, err := reader.ReadAt(rctx, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, pattern(100), got)
}

// refreshHistory is a stream history for TestRefreshEqualsOpen: what the
// Log under test (A) wrote, then what another writer (B, another
// coordinator) did to the same stream.
type refreshHistory struct {
	name     string
	mode     Mode
	a        func(t *testing.T, a *Log) // nil: A only reads
	b        func(t *testing.T, b *Log)
	sealed   bool
	aEpoch   int // A's epoch, for the ResumeEpoch answers
	newStart uint64
}

// TestRefreshEqualsOpen: after Refresh, the Log equals a freshly opened one
// on the same store (Durable, MaxEpoch, epoch starts, the seal, the bytes
// it serves), except that Released never moves back; a new attempt on a
// sealed stream is refused and writes nothing; the old epoch cannot be
// resumed once superseded.
func TestRefreshEqualsOpen(t *testing.T) {
	ctx := context.Background()
	write := func(t *testing.T, l *Log, at uint64, n int, seed int) {
		t.Helper()
		p := pattern(n + seed)[seed:]
		require.NoError(t, l.Append(at, p))
		require.NoError(t, l.Flush(ctx))
	}
	aWrites := func(epoch int, n int, release uint64) func(*testing.T, *Log) {
		return func(t *testing.T, a *Log) {
			require.NoError(t, a.StartEpoch(ctx, epoch, 0))
			write(t, a, 0, n, 1)
			a.Release(release)
		}
	}
	bEpoch := func(epoch int, at uint64, n int, seal bool) func(*testing.T, *Log) {
		return func(t *testing.T, b *Log) {
			require.NoError(t, b.StartEpoch(ctx, epoch, at))
			write(t, b, at, n, 7)
			if seal {
				require.NoError(t, b.Seal(ctx))
			}
		}
	}
	var hs []refreshHistory
	for _, seal := range []bool{false, true} {
		sfx := map[bool]string{false: "/unsealed", true: "/sealed"}[seal]
		hs = append(hs,
			refreshHistory{name: "atomic: a higher epoch cuts below durable" + sfx, mode: ModeAtomic,
				a: aWrites(1, 2000, 0), b: bEpoch(2, 0, 500, seal), sealed: seal, aEpoch: 1},
			refreshHistory{name: "checkpoint: a higher epoch starts above released, below durable" + sfx, mode: ModeCheckpoint,
				a: aWrites(1, 2000, 1000), b: bEpoch(2, 1200, 300, seal), sealed: seal, aEpoch: 1},
			// The boundary: the divergence is exactly at Released, which
			// contradicts no released byte, so it adopts and does not fence.
			refreshHistory{name: "checkpoint: a higher epoch starts exactly at released" + sfx, mode: ModeCheckpoint,
				a: aWrites(1, 2000, 1200), b: bEpoch(2, 1200, 300, seal), sealed: seal, aEpoch: 1},
			refreshHistory{name: "replay: a higher epoch continues at durable" + sfx, mode: ModeReplay,
				a: aWrites(1, 1000, 0), b: bEpoch(2, 1000, 700, seal), sealed: seal, aEpoch: 1},
			refreshHistory{name: "replay: the same epoch goes on elsewhere" + sfx, mode: ModeReplay,
				a: aWrites(1, 1000, 0), b: func(t *testing.T, b *Log) {
					require.NoError(t, b.ResumeEpoch(ctx, 1))
					write(t, b, 1000, 600, 3)
					if seal {
						require.NoError(t, b.Seal(ctx))
					}
				}, sealed: seal, aEpoch: 1},
			refreshHistory{name: "atomic: a reader only" + sfx, mode: ModeAtomic, b: bEpoch(1, 0, 900, seal), sealed: seal},
			refreshHistory{name: "checkpoint: a reader only" + sfx, mode: ModeCheckpoint, b: bEpoch(3, 0, 900, seal), sealed: seal},
		)
	}
	for _, h := range hs {
		t.Run(h.name, func(t *testing.T) {
			e := newEnv(1024)
			a := e.open(t, h.mode)
			if h.a != nil {
				h.a(t, a)
			}
			releasedBefore := a.Released()
			b := e.open(t, h.mode)
			h.b(t, b)

			// A's background flusher may still hold the write token for a
			// moment after A's last Flush (it saw the buffer full before the
			// Flush emptied it, and takes the token only to find nothing
			// left to write); Refresh would skip then, by design, as for any
			// write of A in flight. A's writes are over, so the refresh that
			// waits for that write is the one this test means.
			require.NoError(t, a.RefreshAfterWrites(ctx))
			fresh := e.open(t, h.mode)
			require.Equal(t, fresh.Durable(), a.Durable(), "Durable")
			require.Equal(t, fresh.MaxEpoch(), a.MaxEpoch(), "MaxEpoch")
			for ep := 1; ep <= 4; ep++ {
				fa, fok := fresh.EpochStart(ep)
				aa, aok := a.EpochStart(ep)
				require.Equal(t, fok, aok, "epoch %d start known", ep)
				require.Equal(t, fa, aa, "epoch %d start", ep)
			}
			fs, fl := fresh.Sealed()
			as, al := a.Sealed()
			require.Equal(t, h.sealed, fs)
			require.Equal(t, fs, as, "sealed")
			require.Equal(t, fl, al, "sealed length")
			require.Equal(t, max(releasedBefore, fresh.Released()), a.Released(), "Released")
			require.LessOrEqual(t, a.Released(), a.Durable())

			stored := e.content(t)
			var got []byte
			for off := uint64(0); off < a.Released(); {
				p, err := a.ReadAt(ctx, off, 4096)
				require.NoError(t, err)
				got = append(got, p...)
				off += uint64(len(p))
			}
			require.Equal(t, string(stored[:a.Released()]), string(got), "bytes served")

			if h.aEpoch > 0 {
				ferr, aerr := fresh.ResumeEpoch(ctx, h.aEpoch), a.ResumeEpoch(ctx, h.aEpoch)
				require.Equal(t, ferr == nil, aerr == nil, "ResumeEpoch(%d): fresh %v, refreshed %v", h.aEpoch, ferr, aerr)
			}
			if h.sealed {
				before := e.objects(t, "")
				err := a.StartEpoch(ctx, a.MaxEpoch()+1, 0)
				require.ErrorIs(t, err, ErrSealed, "a new attempt on a sealed stream")
				require.Equal(t, before, e.objects(t, ""), "the refused attempt wrote something")
				_, err = Open(ctx, e.mem, testPrefix, testKey, h.mode, e.opts)
				require.NoError(t, err, "the stream still opens")
			}
		})
	}
}

// TestRefreshSupersedesAnIdleEpoch: an idle epoch of this Log that the store
// shows superseded refuses appends with ErrSuperseded.
func TestRefreshSupersedesAnIdleEpoch(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	a := e.started(t, ModeReplay)
	require.NoError(t, a.Append(0, pattern(500)))
	require.NoError(t, a.Flush(ctx))
	b := e.open(t, ModeReplay)
	require.NoError(t, b.StartEpoch(ctx, 2, 500))
	require.NoError(t, b.Append(500, pattern(300)))
	require.NoError(t, b.Flush(ctx))
	require.NoError(t, a.Refresh(ctx))
	require.Equal(t, 2, a.MaxEpoch())
	require.ErrorIs(t, a.Append(800, []byte("x")), ErrSuperseded)
}

// gatedList wraps a store so that a LIST can be held: while armed, the next
// List takes its listing at once (a LIST that started then), signals
// entered and returns only when release is closed or its context ends.
// Later Lists pass through.
type gatedList struct {
	objstore.Store
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func newGatedList(s objstore.Store) *gatedList {
	return &gatedList{Store: s, entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *gatedList) arm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.armed = true
}

func (g *gatedList) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	g.mu.Lock()
	held := g.armed
	g.armed = false
	g.mu.Unlock()
	objs, err := g.Store.List(ctx, prefix)
	if !held {
		return objs, err
	}
	close(g.entered)
	select {
	case <-g.release:
		return objs, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestRefreshWaitsForRefreshInFlight: a Refresh (a HELLO's or a reader's)
// that arrives while Follow's refresh of the same Log is in its LIST, which
// began before a foreign writer appended and sealed, does not return on the
// older refresh's view: it waits, then lists itself and reflects the seal.
// The held LIST is released only once the second call has started waiting
// (RefreshWaitHook), so the order is deterministic.
func TestRefreshWaitsForRefreshInFlight(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	waiting := make(chan struct{})
	var once sync.Once
	e.opts.RefreshWaitHook = func() { once.Do(func() { close(waiting) }) }
	writer := e.started(t, ModeReplay)
	data := pattern(1000)
	require.NoError(t, writer.Append(0, data[:500]))
	require.NoError(t, writer.Flush(ctx))

	g := newGatedList(e.mem)
	reader, err := Open(ctx, g, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	require.EqualValues(t, 500, reader.Durable())

	g.arm()
	firstDone := make(chan error, 1)
	go func() { firstDone <- reader.refreshView(ctx, false, false) }() // as Follow does
	<-g.entered

	require.NoError(t, writer.Append(500, data[500:]))
	require.NoError(t, writer.Seal(ctx))

	type view struct {
		err     error
		sealed  bool
		durable uint64
	}
	secondDone := make(chan view, 1)
	go func() {
		err := reader.Refresh(ctx)
		sealed, _ := reader.Sealed()
		secondDone <- view{err, sealed, reader.Durable()}
	}()
	select {
	case v := <-secondDone:
		t.Fatalf("the second Refresh returned (%+v) while the first was still in its LIST", v)
	case <-waiting:
	}
	close(g.release)
	require.NoError(t, <-firstDone)
	v := <-secondDone
	require.NoError(t, v.err)
	require.True(t, v.sealed, "the second Refresh returned without adopting the seal")
	require.EqualValues(t, 1000, v.durable)
}

// TestRefreshIsBoundedByTimeout: a LIST that never answers holds Refresh no
// longer than RefreshTimeout; the Log stays usable and a later Refresh
// adopts what the store holds.
func TestRefreshIsBoundedByTimeout(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	e.opts.RefreshTimeout = 50 * time.Millisecond
	g := newGatedList(e.mem)
	t.Cleanup(func() { close(g.release) })
	reader, err := Open(ctx, g, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })

	g.arm()
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- reader.Refresh(ctx) }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(start), 2*time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("Refresh was not bounded by RefreshTimeout")
	}
	require.False(t, reader.Fenced())

	writer := e.started(t, ModeReplay)
	require.NoError(t, writer.Append(0, pattern(300)))
	require.NoError(t, writer.Flush(ctx))
	require.NoError(t, reader.Refresh(ctx))
	require.EqualValues(t, 300, reader.Durable())
	got, err := reader.ReadAt(ctx, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, pattern(300), got)
}

// TestFollowDoesNotWaitForRefreshInFlight: Follow's turn finds a refresh in
// flight and skips instead of queueing a second LIST behind it.
func TestFollowDoesNotWaitForRefreshInFlight(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	e.opts.RefreshWaitHook = func() { t.Error("Follow's refresh waited for the refresh in flight") }
	g := newGatedList(e.mem)
	reader, err := Open(ctx, g, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	g.arm()
	first := make(chan error, 1)
	go func() { first <- reader.Refresh(ctx) }()
	<-g.entered
	require.NoError(t, reader.refreshView(ctx, false, false))
	close(g.release)
	require.NoError(t, <-first)
}

// TestRefreshAfterWritesWaitsForTheWrite: while a Flush holds the write
// token, Refresh skips (nil, view unchanged), RefreshAfterWrites waits for
// the flush and then lists, so it reflects what another writer stored;
// with the flush never ending it fails with a context error once
// RefreshTimeout passes.
func TestRefreshAfterWritesWaitsForTheWrite(t *testing.T) {
	ctx := context.Background()
	e := newEnv(1024)
	e.opts.RefreshTimeout = 100 * time.Millisecond
	var armed atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	opts := e.opts
	opts.FlushHook = func() {
		if armed.CompareAndSwap(true, false) {
			close(held)
			<-release
		}
	}
	opts.TokenBusyHook = func() {}
	reader, err := Open(ctx, e.mem, testPrefix, testKey, ModeReplay, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })

	writer := e.started(t, ModeReplay)
	require.NoError(t, writer.Append(0, pattern(300)))
	require.NoError(t, writer.Flush(ctx))

	armed.Store(true)
	flushed := make(chan error, 1)
	go func() { flushed <- reader.Flush(ctx) }()
	<-held
	require.NoError(t, reader.Refresh(ctx))
	require.Zero(t, reader.Durable(), "Refresh did not skip with a write in flight")
	require.ErrorIs(t, reader.RefreshAfterWrites(ctx), context.DeadlineExceeded)

	done := make(chan error, 1)
	busy := make(chan struct{})
	reader.opts.TokenBusyHook = func() { close(busy) }
	go func() { done <- reader.RefreshAfterWrites(ctx) }()
	<-busy
	close(release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-done)
	require.EqualValues(t, 300, reader.Durable())
}
