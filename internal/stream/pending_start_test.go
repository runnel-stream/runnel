package stream

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// pendingStart leaves an unconfirmed start of epoch 2 at 700 on a
// checkpoint log holding 1000 bytes of epoch 1, released to 400. landed
// says whether its successor key (epoch 1's) reached the store before its
// put reported an error; its marker never does.
func pendingStart(t *testing.T, e *logEnv, landed bool) *Log {
	t.Helper()
	bg := context.Background()
	l := e.started(t, ModeCheckpoint)
	require.NoError(t, l.Append(0, pattern(1000)))
	require.NoError(t, l.Flush(bg))
	l.Release(400)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	if landed {
		e.mem.PutSucceedsButReportsError(1)
	} else {
		e.mem.FailNext("put", 1, errors.New("disk full"))
	}
	require.Error(t, l.StartEpoch(ctx, 2, 700))
	e.sleeps.setOnSleep(nil)
	require.Equal(t, landed, e.exists(t, SuccessorKey(testPrefix, testKey, 1)), "epoch 1's successor key landed")
	require.Len(t, e.objects(t, ".epoch"), 1, "epoch 2's marker never lands")
	return l
}

// SettleStart for a later epoch settles an earlier unconfirmed start (the
// attempt that owned it is gone and nothing else would ever retry it), and
// the later epoch then starts: after the earlier one when its successor key
// landed (the settle writes its marker), in its place when it did not (the
// settle drops it).
func TestStartEpochConfirmsLowerPendingStart(t *testing.T) {
	for _, landed := range []bool{true, false} {
		name := "key never landed"
		if landed {
			name = "key landed then timed out"
		}
		t.Run(name, func(t *testing.T) {
			bg := context.Background()
			e := newEnv(0)
			l := pendingStart(t, e, landed)

			require.Error(t, l.StartEpoch(bg, 3, 500), "not before the pending start is settled")
			require.NoError(t, l.SettleStart(bg, 3))
			require.NoError(t, l.StartEpoch(bg, 3, 500))
			at, ok := l.EpochStart(2)
			if landed {
				require.Len(t, e.objects(t, ".epoch"), 3, "epochs 1, 2 and 3 have markers")
				require.True(t, ok, "epoch 2's start is confirmed")
				require.Equal(t, uint64(700), at)
				require.Equal(t, "start 3 500\n", e.successorBody(t, 2))
			} else {
				require.Len(t, e.objects(t, ".epoch"), 2, "epochs 1 and 3 have markers")
				require.False(t, ok, "epoch 2's start is dropped")
				require.Equal(t, "start 3 500\n", e.successorBody(t, 1))
			}
			at, ok = l.EpochStart(3)
			require.True(t, ok)
			require.Equal(t, uint64(500), at)
			require.Equal(t, 3, l.MaxEpoch())
			require.Equal(t, uint64(500), l.Durable())
			require.Empty(t, l.EpochStartsAbove(3))

			require.NoError(t, l.Append(500, []byte("tail")))
			require.NoError(t, l.Flush(bg))
			want := append(pattern(1000)[:500], "tail"...)
			require.Equal(t, want, e.content(t))

			r := e.open(t, ModeCheckpoint)
			require.Equal(t, 3, r.MaxEpoch())
			require.Equal(t, uint64(504), r.Durable())
		})
	}
}

// A failed write of the pending marker (its successor key landed) leaves
// the pending start as it was and returns a retryable error; the next
// SettleStart goes on.
func TestStartEpochPendingRetryFails(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, true)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("still full"))
	err := l.SettleStart(ctx, 3)
	require.ErrorIs(t, err, context.Canceled)
	e.sleeps.setOnSleep(nil)

	require.Len(t, e.objects(t, ".epoch"), 1, "neither epoch 2's nor epoch 3's marker written")
	require.ErrorIs(t, l.Append(1000, []byte("x")), ErrNoEpoch)
	require.Equal(t, 1, l.MaxEpoch())
	require.Equal(t, []uint64{700}, l.EpochStartsAbove(1), "epoch 2's start still pending")
	l.Release(1000)
	require.Equal(t, uint64(700), l.Released(), "still held at the pending start")

	require.NoError(t, l.SettleStart(bg, 3))
	require.NoError(t, l.StartEpoch(bg, 3, 700))
	require.Equal(t, 3, l.MaxEpoch())
	_, ok := l.EpochStart(2)
	require.True(t, ok)
}

// A start of an epoch not above the pending one is still refused.
func TestStartEpochPendingNotAbove(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, true)
	require.Error(t, l.StartEpoch(bg, 2, 500), "the same epoch must use the same at")
	require.Error(t, l.StartEpoch(bg, 1, 500), "a lower epoch")
	require.Equal(t, []uint64{700}, l.EpochStartsAbove(1), "still pending")
	require.NoError(t, l.StartEpoch(bg, 2, 700))
}

// TestSettleStartThenRefreshSeesAnotherWriter: log A holds an unconfirmed
// start of epoch 2 at 1000 (replay). Log B over the same store starts
// epoch 3 at 1000 and writes and releases up to 1500; when A's successor
// key landed, B's first start loses to it (and completes epoch 2's start)
// and its retry starts epoch 3 after epoch 2. A refuses to start a higher
// epoch while the start is pending (its view is stale: Refresh skips a log
// with a pending start); SettleStart settles it, after which Refresh sees
// B's bytes and A starts at 1500. B's bytes are never cut and B is
// superseded, not fenced.
func TestSettleStartThenRefreshSeesAnotherWriter(t *testing.T) {
	for _, landed := range []bool{true, false} {
		t.Run(map[bool]string{true: "key landed", false: "key never landed"}[landed], func(t *testing.T) {
			bg := context.Background()
			e := newEnv(0)
			a := e.started(t, ModeReplay)
			require.NoError(t, a.Append(0, pattern(1000)))
			require.NoError(t, a.Flush(bg))
			ctx, cancel := context.WithCancel(bg)
			e.sleeps.setOnSleep(cancel)
			if landed {
				e.mem.PutSucceedsButReportsError(1)
			} else {
				e.mem.FailNext("put", 1, errors.New("disk full"))
			}
			require.Error(t, a.StartEpoch(ctx, 2, 1000))
			e.sleeps.setOnSleep(nil)

			b := e.open(t, ModeReplay)
			if landed {
				require.ErrorIs(t, b.StartEpoch(bg, 3, 1000), ErrStartLost)
			}
			require.NoError(t, b.StartEpoch(bg, 3, 1000))
			require.NoError(t, b.Append(1000, pattern(1500)[1000:]))
			require.NoError(t, b.Flush(bg))
			require.Equal(t, uint64(1500), b.Released())

			require.NoError(t, a.Refresh(bg))
			require.Equal(t, uint64(1000), a.Durable(), "a log with a pending start is not refreshed")
			require.Error(t, a.StartEpoch(bg, 4, 1000), "no epoch starts from the stale view")

			require.NoError(t, a.SettleStart(bg, 4))
			require.NoError(t, a.Refresh(bg))
			require.Equal(t, uint64(1500), a.Durable())
			require.Equal(t, 3, a.MaxEpoch())
			require.NoError(t, a.StartEpoch(bg, 4, 1500))

			require.Equal(t, pattern(1500), e.content(t))
			err := b.Refresh(bg)
			require.NotErrorIs(t, err, ErrFenced)
			require.False(t, b.Fenced())
			require.ErrorIs(t, b.Append(1500, []byte("x")), ErrSuperseded)
		})
	}
}

// SettleStart leaves a pending start of a higher epoch alone (its own
// attempt retries it), settles one of the epoch it names, and does nothing
// without one.
func TestSettleStartOnlyAtOrBelow(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, true)
	require.NoError(t, l.SettleStart(bg, 1))
	require.Equal(t, []uint64{700}, l.EpochStartsAbove(1), "still pending")
	require.Len(t, e.objects(t, ".epoch"), 1)
	require.NoError(t, l.SettleStart(bg, 2))
	require.Empty(t, l.EpochStartsAbove(2))
	at, ok := l.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(700), at)
	require.NoError(t, l.SettleStart(bg, 5), "nothing pending")
}

// SettleStart on a sealed log without a pending start does nothing.
func TestSettleStartSealed(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Seal(bg))
	require.NoError(t, l.SettleStart(bg, 5))
}

// TestLateSettleWritesNothingTheStoreContradicts (the re-review's
// scenario, checkpoint mode): A holds a pending start of epoch 2 at 700
// whose marker never landed; B, over the same store, starts epoch 3 at 900
// and writes and releases up to 1500. A's settle finds the store moved on:
// it writes no marker and drops the pending start. The stream stays
// readable by both and by a fresh Open; A's refreshed view is B's, and A's
// next epoch starts from it.
func TestLateSettleWritesNothingTheStoreContradicts(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a := pendingStart(t, e, false)

	b := e.open(t, ModeCheckpoint)
	b.Release(900)
	require.NoError(t, b.StartEpoch(bg, 3, 900))
	require.NoError(t, b.Append(900, pattern(1500)[900:]))
	require.NoError(t, b.Flush(bg))
	b.Release(1500)
	require.Equal(t, uint64(1500), b.Released())

	require.NoError(t, a.SettleStart(bg, 4))
	require.False(t, e.exists(t, EpochKey(testPrefix, testKey, 2, 700)), "no marker the store contradicts")
	require.Equal(t, []uint64{900}, a.EpochStartsAbove(1), "the pending start is dropped (the settle adopts the store's view: epoch 3's start)")
	require.NoError(t, a.Refresh(bg))
	require.Equal(t, uint64(1500), a.Durable())
	require.Equal(t, 3, a.MaxEpoch())

	require.NoError(t, b.Refresh(bg))
	require.False(t, b.Fenced())
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, uint64(1500), r.Durable())
	require.Equal(t, pattern(1500), e.content(t))

	require.NoError(t, a.StartEpoch(bg, 4, 1500))
	require.Equal(t, pattern(1500), e.content(t))
}

// TestSettleOfALandedMarkerWritesNothing: the pending marker is in the
// store (its put landed and reported an error): the settle confirms it
// without writing.
func TestSettleOfALandedMarkerWritesNothing(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	writeClosed(t, e, 1000)
	a, h := hookedLog(t, e, ModeCheckpoint)
	a.Release(400)
	ctx, cancel := context.WithCancel(bg)
	h.set(hookAt(PointStartMarker, func() {
		e.mem.PutSucceedsButReportsError(1)
		e.sleeps.setOnSleep(cancel)
	}))
	require.Error(t, a.StartEpoch(ctx, 2, 700))
	e.sleeps.setOnSleep(nil)
	require.True(t, a.StartPending())
	require.True(t, e.exists(t, EpochKey(testPrefix, testKey, 2, 700)), "the marker landed")
	puts := e.mem.Calls("put")
	require.NoError(t, a.SettleStart(bg, 3))
	require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
	at, ok := a.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(700), at)
}

// TestSettleReadFails: a failed listing leaves the start pending and is
// returned (retryable); nothing is written.
func TestSettleReadFails(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a := pendingStart(t, e, true)
	puts := e.mem.Calls("put")
	e.mem.FailNext("list", 1, errors.New("store down"))
	require.Error(t, a.SettleStart(bg, 3))
	require.Equal(t, puts, e.mem.Calls("put"))
	require.Equal(t, []uint64{700}, a.EpochStartsAbove(1), "still pending")
	require.NoError(t, a.SettleStart(bg, 3))
	_, ok := a.EpochStart(2)
	require.True(t, ok, "the successor key says the start happened: its marker is written")
}

// exists reports whether key is in the store.
func (e *logEnv) exists(t *testing.T, key string) bool {
	t.Helper()
	_, _, err := e.mem.Head(context.Background(), key)
	if errors.Is(err, objstore.ErrNotFound) {
		return false
	}
	require.NoError(t, err)
	return true
}

// TestDroppedStartAdoptsTheStoresView (plan 5's last re-review): A holds a
// pending start of epoch 2 at 700 that never landed; B starts epoch 3 at
// 900 and writes and releases up to 1500. A's settle drops the pending
// start and adopts the view it has just listed, at once: before any
// Refresh, A's view is B's and a Release (a reader opening on another
// session in that gap) is clamped to it, so it cannot push Released past
// the offset where the store differs from A's old view (900, below A's old
// durable 1000), and the Refresh that follows finds nothing to fence.
func TestDroppedStartAdoptsTheStoresView(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a := pendingStart(t, e, false)

	b := e.open(t, ModeCheckpoint)
	b.Release(900)
	require.NoError(t, b.StartEpoch(bg, 3, 900))
	require.NoError(t, b.Append(900, pattern(1500)[900:]))
	require.NoError(t, b.Flush(bg))
	b.Release(1500)

	a.Release(1500)
	require.Equal(t, uint64(700), a.Released(), "while pending, held at the pending start")

	require.NoError(t, a.SettleStart(bg, 4))
	require.Equal(t, uint64(1500), a.Durable(), "the store's view, adopted by the settle")
	require.Equal(t, 3, a.MaxEpoch())
	at, ok := a.EpochStart(3)
	require.True(t, ok)
	require.Equal(t, uint64(900), at)
	_, ok = a.EpochStart(2)
	require.False(t, ok, "the dropped start is not applied")

	a.Release(2000)
	require.Equal(t, uint64(1500), a.Released(), "clamped to the adopted view")
	var got []byte
	for off := uint64(0); off < a.Released(); {
		p, err := a.ReadAt(bg, off, 4096)
		require.NoError(t, err)
		got = append(got, p...)
		off += uint64(len(p))
	}
	require.Equal(t, pattern(1500), got, "the bytes served are the store's")

	require.NoError(t, a.Refresh(bg))
	require.False(t, a.Fenced())
	require.NoError(t, b.Refresh(bg))
	require.False(t, b.Fenced())
	require.NoError(t, a.StartEpoch(bg, 4, 1500))
	require.Equal(t, pattern(1500), e.content(t))
}

// TestDroppedStartSeesTheSeal: the store moved on to a sealed stream; the
// settle that drops the pending start adopts the seal too.
func TestDroppedStartSeesTheSeal(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a := pendingStart(t, e, false)

	b := e.open(t, ModeCheckpoint)
	b.Release(900)
	require.NoError(t, b.StartEpoch(bg, 3, 900))
	require.NoError(t, b.Append(900, pattern(1200)[900:]))
	require.NoError(t, b.Seal(bg))

	require.NoError(t, a.SettleStart(bg, 4))
	sealed, length := a.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(1200), length)
	require.Equal(t, uint64(1200), a.Released())
	require.ErrorIs(t, a.StartEpoch(bg, 4, 1200), ErrSealed)
}

// TestDeadSegmentsFromAFreshListing: DeadSegments lists the store itself
// (another writer's epoch counts at once, whatever this Log's view says),
// and reports nothing while a start of this Log is pending or the Log is
// fenced or superseded.
func TestDeadSegmentsFromAFreshListing(t *testing.T) {
	bg := context.Background()
	e := newEnv(300)
	a := e.started(t, ModeCheckpoint)
	require.NoError(t, a.Append(0, pattern(1000)))
	require.NoError(t, a.Flush(bg)) // epoch 1: 0, 300, 600, 900
	a.Release(400)
	dead, err := a.DeadSegments(bg)
	require.NoError(t, err)
	require.Empty(t, dead)

	// Another writer starts epoch 2 at 500: epoch 1's segments at 600 and
	// 900 are dead in the store, though a's view still holds them.
	b := e.open(t, ModeCheckpoint)
	b.Release(400)
	require.NoError(t, b.StartEpoch(bg, 2, 500))
	require.Equal(t, uint64(1000), a.Durable(), "a's view is old")
	dead, err = a.DeadSegments(bg)
	require.NoError(t, err)
	require.Equal(t, []string{SegmentKey(testPrefix, testKey, 1, 600), SegmentKey(testPrefix, testKey, 1, 900)}, keysOf(dead))
	dead, err = b.DeadSegments(bg)
	require.NoError(t, err)
	require.Len(t, dead, 2, "the same answer from the same store")

	// Once a's refresh finds itself superseded it reports nothing.
	require.NoError(t, a.ResumeEpoch(bg, 1))
	require.NoError(t, a.Refresh(bg))
	require.ErrorIs(t, a.Append(a.Next(), []byte("x")), ErrSuperseded)
	dead, err = a.DeadSegments(bg)
	require.NoError(t, err)
	require.Nil(t, dead, "superseded")

	t.Run("pending", func(t *testing.T) {
		e := newEnv(300)
		l := pendingStart(t, e, false)
		dead, err := l.DeadSegments(bg)
		require.NoError(t, err)
		require.Nil(t, dead)
	})
	t.Run("fenced", func(t *testing.T) {
		e := newEnv(300)
		l := e.started(t, ModeReplay)
		require.NoError(t, e.mem.PutIfAbsent(bg, SegmentKey(testPrefix, testKey, 1, 0), []byte("other"), wire.CRC32C([]byte("other"))))
		require.NoError(t, l.Append(0, []byte("mine")))
		require.ErrorIs(t, l.Flush(bg), ErrFenced)
		dead, err := l.DeadSegments(bg)
		require.NoError(t, err)
		require.Nil(t, dead)
	})
	t.Run("a listing that fails", func(t *testing.T) {
		e := newEnv(300)
		l := e.started(t, ModeReplay)
		e.mem.FailNext("list", 1, errors.New("store down"))
		_, err := l.DeadSegments(bg)
		require.Error(t, err)
	})
}

// TestReadOfAMissingSegment: a read whose segment the store no longer has
// lists the stream to tell why. When an epoch start the reader has not seen
// cuts it off (it was deleted as dead) the store differs from the Log below
// Released and the Log is fenced, as a Refresh would fence it; when nothing
// in the store explains its absence (a gap, a lost tail with no newer
// epoch cutting it) it is lost (ErrSegmentLost). Neither is retried as a
// passing failure.
func TestReadOfAMissingSegment(t *testing.T) {
	bg := context.Background()
	write := func(t *testing.T, e *logEnv) {
		w := e.started(t, ModeReplay)
		require.NoError(t, w.Append(0, pattern(900)))
		require.NoError(t, w.Flush(bg)) // 0, 300, 600
	}
	readAll := func(l *Log) error {
		for off := uint64(0); off < l.Released(); {
			p, err := l.ReadAt(bg, off, 4096)
			if err != nil {
				return err
			}
			off += uint64(len(p))
		}
		return nil
	}
	t.Run("dead in the store's view: fenced", func(t *testing.T) {
		e := newEnv(300)
		write(t, e)
		r := e.open(t, ModeReplay) // released 900
		// An epoch start at 300 r has not seen (another writer's, or a late
		// marker): epoch 1's segments at 300 and 600 are dead, and deleted.
		require.NoError(t, e.mem.PutIfAbsent(bg, EpochKey(testPrefix, testKey, 2, 300), nil, wire.CRC32C(nil)))
		require.NoError(t, e.mem.DeleteMany(bg, []string{SegmentKey(testPrefix, testKey, 1, 300), SegmentKey(testPrefix, testKey, 1, 600)}))
		require.ErrorIs(t, readAll(r), ErrFenced)
		require.True(t, r.Fenced())
	})
	t.Run("a lost tail, no newer epoch: lost", func(t *testing.T) {
		e := newEnv(300)
		write(t, e)
		r := e.open(t, ModeReplay)
		require.NoError(t, e.mem.Delete(bg, SegmentKey(testPrefix, testKey, 1, 600)))
		err := readAll(r)
		require.ErrorIs(t, err, ErrSegmentLost)
		require.Contains(t, err.Error(), "no newer epoch")
		require.False(t, r.Fenced())
	})
	t.Run("a newer epoch that does not cut it: lost", func(t *testing.T) {
		e := newEnv(300)
		write(t, e)
		r := e.open(t, ModeReplay)
		require.NoError(t, e.mem.PutIfAbsent(bg, EpochKey(testPrefix, testKey, 2, 900), nil, wire.CRC32C(nil)))
		require.NoError(t, e.mem.Delete(bg, SegmentKey(testPrefix, testKey, 1, 600)))
		require.ErrorIs(t, readAll(r), ErrSegmentLost)
		require.False(t, r.Fenced())
	})
	t.Run("a gap: lost", func(t *testing.T) {
		e := newEnv(300)
		write(t, e)
		r := e.open(t, ModeReplay)
		require.NoError(t, e.mem.Delete(bg, SegmentKey(testPrefix, testKey, 1, 300)))
		err := readAll(r)
		require.ErrorIs(t, err, ErrSegmentLost)
		require.Contains(t, err.Error(), "does not build")
		require.False(t, r.Fenced())
	})
}
