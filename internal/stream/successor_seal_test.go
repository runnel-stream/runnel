package stream

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/wire"
)

// writtenLog starts epoch 1 on a new Log of mode, writes the first n bytes
// of pattern and flushes them.
func writtenLog(t *testing.T, e *logEnv, mode Mode, n int) (*Log, *hookSlot, []byte) {
	t.Helper()
	bg := context.Background()
	l, h := hookedLog(t, e, mode)
	require.NoError(t, l.StartEpoch(bg, 1, 0))
	data := pattern(n)
	require.NoError(t, l.Append(0, data))
	require.NoError(t, l.Flush(bg))
	return l, h, data
}

// sealedBodyOf returns the content of sealed.json for length bytes of crc.
func sealedBodyOf(t *testing.T, length uint64, crc uint32) []byte {
	t.Helper()
	body, err := SealedMarker(length, crc)
	require.NoError(t, err)
	return body
}

// TestSealWritesKeyThenSealedJSON: a seal creates the successor key of the
// epoch it seals before sealed.json, both saying the same seal.
func TestSealWritesKeyThenSealedJSON(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	rec := &putRecorder{Store: e.mem}
	l, err := Open(bg, rec, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	require.NoError(t, l.StartEpoch(bg, 1, 0))
	data := pattern(1000)
	require.NoError(t, l.Append(0, data))
	require.NoError(t, l.Flush(bg))
	rec.keys = nil

	require.NoError(t, l.Seal(bg))
	require.Equal(t, []string{SuccessorKey(testPrefix, testKey, 1), SealedKey(testPrefix, testKey)}, rec.keys)
	crc := wire.CRC32C(data)
	require.Equal(t, string(SealSuccessor(1000, crc).Encode()), e.successorBody(t, 1))
	got, _, err := e.mem.Get(bg, SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	require.Equal(t, sealedBodyOf(t, 1000, crc), got)
}

// TestSealLosesToAStartAfterItsListing: a newer epoch that starts between
// a seal's listing and its key write wins; the seal is refused, nothing is
// released, and the newer epoch's writer ends the stream.
func TestSealLosesToAStartAfterItsListing(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, ha, _ := writtenLog(t, e, ModeAtomic, 2000)
	b, _ := hookedLog(t, e, ModeAtomic)
	bData := pattern(500)
	ha.set(hookAt(PointSealKey, func() {
		require.NoError(t, b.StartEpoch(bg, 2, 0))
		require.NoError(t, b.Append(0, bData))
		require.NoError(t, b.Flush(bg))
	}))

	err := a.Seal(bg)
	require.ErrorIs(t, err, ErrSealRefused)
	require.ErrorIs(t, err, ErrFenced)
	require.True(t, a.Fenced())
	require.EqualValues(t, 0, a.Released())
	require.False(t, a.SealPending())
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))

	require.NoError(t, b.Seal(bg))
	require.Equal(t, bData, e.content(t))
	r := e.open(t, ModeAtomic)
	sealed, length := r.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 500, length)
}

// TestStartLosesToASealAfterItsLook: a seal that lands between a start's
// look at the store and its key write wins; the start is lost and the Log
// finds the stream sealed.
func TestStartLosesToASealAfterItsLook(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, _, _ := writtenLog(t, e, ModeAtomic, 2000)
	b, hb := hookedLog(t, e, ModeAtomic)
	hb.set(hookAt(PointStartKey, func() { require.NoError(t, a.Seal(bg)) }))

	require.ErrorIs(t, b.StartEpoch(bg, 2, 0), ErrStartLost)
	sealed, length := b.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 2000, length)
	require.Empty(t, e.markersOf(t, 2))
	r := e.open(t, ModeAtomic)
	sealed, length = r.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 2000, length)
}

// supersededPair leaves A, a checkpoint Log that wrote 1000 bytes of epoch
// 1 and released 400, superseded by B's epoch 2 at 400 holding 300 bytes,
// which A has adopted by a refresh.
func supersededPair(t *testing.T, e *logEnv) (a, b *Log) {
	t.Helper()
	bg := context.Background()
	a, _, _ = writtenLog(t, e, ModeCheckpoint, 1000)
	a.Release(400)
	b, _ = hookedLog(t, e, ModeCheckpoint)
	b.Release(400)
	require.NoError(t, b.StartEpoch(bg, 2, 400))
	require.NoError(t, b.Append(400, pattern(300)))
	require.NoError(t, b.Flush(bg))
	require.NoError(t, a.Refresh(bg))
	require.True(t, a.Superseded())
	return a, b
}

// TestSupersededLogDoesNotSeal: a Log that knows a newer epoch than the one
// it writes is refused before anything is written; the newer epoch's
// writer goes on.
func TestSupersededLogDoesNotSeal(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b := supersededPair(t, e)
	puts := e.mem.Calls("put")

	err := a.Seal(bg)
	require.ErrorIs(t, err, ErrSealRefused)
	require.ErrorIs(t, err, ErrFenced)
	require.ErrorContains(t, err, "this Log knows epoch 2")
	require.True(t, a.Fenced())
	require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 2)))
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))

	require.NoError(t, b.Append(700, pattern(50)))
	require.NoError(t, b.Seal(bg))
	sealed, length := b.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 750, length)
}

// TestSealNewestOfAnIdleLog: SealNewest seals at the newest epoch the Log
// knows, whatever epoch it wrote.
func TestSealNewestOfAnIdleLog(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b := supersededPair(t, e)
	require.NoError(t, b.Close())

	require.NoError(t, a.SealNewest(bg))
	sealed, length := a.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 700, length)
	crc := wire.CRC32C(e.content(t))
	require.Equal(t, string(SealSuccessor(700, crc).Encode()), e.successorBody(t, 2))
	require.Equal(t, "start 2 400\n", e.successorBody(t, 1), "epoch 1's key says the start, not a seal")
	r := e.open(t, ModeCheckpoint)
	sealed, length = r.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 700, length)
}

// TestSealCompletesAStartThenRefuses: a seal that finds its epoch's key
// announcing a start whose writer died before the marker completes that
// start, and is refused.
func TestSealCompletesAStartThenRefuses(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, _, _ := writtenLog(t, e, ModeCheckpoint, 1000)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), StartSuccessor(2, 700).Encode())

	err := a.Seal(bg)
	require.ErrorIs(t, err, ErrSealRefused)
	require.ErrorIs(t, err, ErrFenced)
	require.ErrorContains(t, err, "epoch 2 started in the store")
	require.True(t, a.Fenced())
	require.False(t, a.SealPending())
	require.EqualValues(t, 0, a.Released())
	require.Equal(t, []string{EpochKey(testPrefix, testKey, 2, 700)}, e.markersOf(t, 2))
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, 2, r.MaxEpoch())
	require.EqualValues(t, 700, r.Durable())
}

// TestSealKeyWithoutAnswerIsPending: a key write that got no answer leaves
// the seal pending; only the seal may run, and its retry succeeds.
func TestSealKeyWithoutAnswerIsPending(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l, _, _ := writtenLog(t, e, ModeReplay, 1000)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("timeout"))
	require.Error(t, l.Seal(ctx))
	e.sleeps.setOnSleep(nil)
	require.True(t, l.SealPending())
	require.ErrorIs(t, l.Append(1000, []byte("x")), ErrSealed)

	require.NoError(t, l.Seal(bg))
	sealed, length := l.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 1000, length)
	require.False(t, l.SealPending())
}

// TestDeadWriterBetweenKeyAndSealedJSON: a seal whose writer died after its
// key reads as sealed everywhere; nobody writes the missing sealed.json.
func TestDeadWriterBetweenKeyAndSealedJSON(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l, h, data := writtenLog(t, e, ModeReplay, 1000)
	follower := e.open(t, ModeAtomic)

	ctx, cancel := context.WithCancel(bg)
	h.set(hookAt(PointSealMarker, func() {
		cancel()
		e.mem.FailNext("put", 1, errors.New("gone"))
	}))
	require.Error(t, l.Seal(ctx))
	require.NoError(t, l.Close())
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
	puts := e.mem.Calls("put")

	r := e.open(t, ModeAtomic)
	sealed, length := r.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 1000, length)
	require.Equal(t, data, readRange(t, r, 0, 1000, 4096))
	_, err := r.ReadAt(bg, 1000, 10)
	require.ErrorIs(t, err, ErrEOF)

	got, err := storedNode(e, ModeAtomic)
	require.NoError(t, err)
	require.True(t, got[testKey.Port].Sealed)
	require.EqualValues(t, 1000, got[testKey.Port].Released)

	require.NoError(t, follower.Refresh(bg))
	sealed, length = follower.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 1000, length)

	require.Equal(t, puts, e.mem.Calls("put"), "readers write nothing")
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
}

// TestRetriedSealUsesItsEpoch: a seal pending after its key landed is
// retried at the epoch it remembers and completes with one key and one
// sealed.json.
func TestRetriedSealUsesItsEpoch(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l, h, data := writtenLog(t, e, ModeReplay, 1000)

	ctx, cancel := context.WithCancel(bg)
	h.set(hookAt(PointSealMarker, func() {
		e.sleeps.setOnSleep(cancel)
		e.mem.FailNext("put", 1, errors.New("timeout"))
	}))
	require.Error(t, l.Seal(ctx))
	e.sleeps.setOnSleep(nil)
	require.True(t, l.SealPending())
	require.True(t, e.exists(t, SuccessorKey(testPrefix, testKey, 1)))
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))

	require.NoError(t, l.Seal(bg))
	crc := wire.CRC32C(data)
	require.Equal(t, string(SealSuccessor(1000, crc).Encode()), e.successorBody(t, 1))
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 2)))
	require.Len(t, e.mem.Keys(PortPrefix(testPrefix, testKey)+"next/"), 2, "epoch 0's key (the start of epoch 1) and epoch 1's")
	require.Len(t, e.objects(t, "sealed.json"), 1)
	require.EqualValues(t, 1000, l.Released())
}

// TestSealAgainstOtherSealValues: a key that holds a seal with other values
// fences the Log; it is not a refusal.
func TestSealAgainstOtherSealValues(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l, _, _ := writtenLog(t, e, ModeReplay, 1000)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), SealSuccessor(900, 0).Encode())

	err := l.Seal(bg)
	require.ErrorIs(t, err, ErrFenced)
	require.NotErrorIs(t, err, ErrSealRefused)
	require.True(t, l.Fenced())
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
}

// TestSealOfAStreamWithoutEpoch: a stream that never started an epoch is
// sealed by the key of epoch 0, which a start from the same view then
// loses; in the other order the seal is refused.
func TestSealOfAStreamWithoutEpoch(t *testing.T) {
	bg := context.Background()
	t.Run("seal first", func(t *testing.T) {
		e := newEnv(0)
		a := e.open(t, ModeAtomic)
		b := e.open(t, ModeAtomic)
		require.NoError(t, a.Seal(bg))
		require.Equal(t, "sealed 0 00000000\n", e.successorBody(t, 0))

		require.ErrorIs(t, b.StartEpoch(bg, 1, 0), ErrStartLost)
		sealed, length := b.Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 0, length)
		require.Empty(t, e.markersOf(t, 1))
	})
	t.Run("start first", func(t *testing.T) {
		e := newEnv(0)
		a := e.open(t, ModeAtomic)
		b := e.open(t, ModeAtomic)
		require.NoError(t, b.StartEpoch(bg, 1, 0))

		err := a.Seal(bg)
		require.ErrorIs(t, err, ErrSealRefused)
		require.ErrorIs(t, err, ErrFenced)
		require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
		require.Equal(t, "start 1 0\n", e.successorBody(t, 0))
	})
	t.Run("start after the seal's listing", func(t *testing.T) {
		// The seal's listing shows no epoch; the start lands before the
		// seal's key write, which then meets epoch 0's key saying the start.
		e := newEnv(0)
		a, ha := hookedLog(t, e, ModeAtomic)
		b := e.open(t, ModeAtomic)
		ha.set(hookAt(PointSealKey, func() { require.NoError(t, b.StartEpoch(bg, 1, 0)) }))

		err := a.Seal(bg)
		require.ErrorIs(t, err, ErrSealRefused)
		require.ErrorIs(t, err, ErrFenced)
		require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
		require.Equal(t, "start 1 0\n", e.successorBody(t, 0))

		data := pattern(300)
		require.NoError(t, b.Append(0, data))
		require.NoError(t, b.Seal(bg))
		require.Equal(t, data, e.content(t))
		sealed, length := e.open(t, ModeAtomic).Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 300, length)
	})
}

// TestRetriedSealRefusedByItsListing: a pending seal whose retry is
// refused by the seal's listing (a newer epoch started meanwhile) is no
// longer pending: the Log is fenced, and nothing of the seal is tried
// again.
func TestRetriedSealRefusedByItsListing(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, _, _ := writtenLog(t, e, ModeCheckpoint, 1000)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("timeout"))
	require.Error(t, a.Seal(ctx))
	e.sleeps.setOnSleep(nil)
	require.True(t, a.SealPending())
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 1)), "the seal's key never landed")

	b := e.open(t, ModeCheckpoint)
	require.NoError(t, b.StartEpoch(bg, 2, 500))

	err := a.Seal(bg)
	require.ErrorIs(t, err, ErrSealRefused)
	require.ErrorIs(t, err, ErrFenced)
	require.True(t, a.Fenced())
	require.False(t, a.SealPending())
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
}

// requireRefusedRetryably checks that err is the retryable failure of a
// seal whose listing differs from the Log's view, and that nothing of the
// seal was written since puts.
func requireRefusedRetryably(t *testing.T, e *logEnv, l *Log, err error, puts int, facts string) {
	t.Helper()
	require.ErrorContains(t, err, "the store's view of the stream differs from this Log's ("+facts+")")
	require.NotErrorIs(t, err, ErrFenced)
	require.NotErrorIs(t, err, ErrSealRefused)
	require.NotErrorIs(t, err, ErrSealed)
	require.False(t, l.Fenced())
	require.False(t, l.SealPending())
	require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 1)))
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))
}

// TestSealFromAViewBehindTheStore: a seal whose listing is not the Log's
// view fails retryably before anything is written (it would record a
// length the store does not hold); after a refresh the same call seals at
// the full length.
func TestSealFromAViewBehindTheStore(t *testing.T) {
	bg := context.Background()
	t.Run("SealNewest of a Log that writes no epoch", func(t *testing.T) {
		e := newEnv(0)
		a := e.started(t, ModeAtomic)
		c := e.open(t, ModeAtomic) // its view ends at 0
		require.NoError(t, a.Append(0, pattern(12)))
		require.NoError(t, a.Flush(bg))
		puts := e.mem.Calls("put")

		requireRefusedRetryably(t, e, c, c.SealNewest(bg), puts, "store ends at 12, Log at 0")

		require.NoError(t, c.Refresh(bg))
		require.NoError(t, c.SealNewest(bg))
		sealed, length := e.open(t, ModeAtomic).Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 12, length)
	})
	t.Run("Seal of a co-owner of the epoch", func(t *testing.T) {
		// Both start epoch 1 at 0 before either produced; the other one
		// writes. The first holds nothing of what the store holds.
		e := newEnv(0)
		a := e.open(t, ModeAtomic)
		b := e.open(t, ModeAtomic)
		require.NoError(t, a.StartEpoch(bg, 1, 0))
		require.NoError(t, b.StartEpoch(bg, 1, 0))
		data := pattern(12)
		require.NoError(t, b.Append(0, data))
		require.NoError(t, b.Flush(bg))
		puts := e.mem.Calls("put")

		requireRefusedRetryably(t, e, a, a.Seal(bg), puts, "store ends at 12, Log at 0")

		require.NoError(t, a.Refresh(bg))
		require.EqualValues(t, 12, a.Next(), "the refreshed co-owner holds the store's end")
		require.NoError(t, a.Seal(bg))
		require.Equal(t, data, e.content(t))
		sealed, length := e.open(t, ModeAtomic).Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 12, length)
	})
	t.Run("a segment of the Log's view missing", func(t *testing.T) {
		e := newEnv(100)
		l := e.started(t, ModeAtomic)
		require.NoError(t, l.Append(0, pattern(250)))
		require.NoError(t, l.Flush(bg))
		require.NoError(t, e.mem.Delete(bg, SegmentKey(testPrefix, testKey, 1, 200)))
		puts := e.mem.Calls("put")

		requireRefusedRetryably(t, e, l, l.Seal(bg), puts, "store ends at 200, Log at 250")
	})
}

// TestPendingSealFromAViewBehindTheStore: a pending seal whose retry meets
// a listing that differs from its view fences the Log: it is never
// refreshed while pending, so no retry could ever get past the check.
func TestPendingSealFromAViewBehindTheStore(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a := e.started(t, ModeAtomic)
	c := e.open(t, ModeAtomic)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("timeout"))
	require.Error(t, c.SealNewest(ctx))
	e.sleeps.setOnSleep(nil)
	require.True(t, c.SealPending())
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 1)), "the seal's key never landed")

	require.NoError(t, a.Append(0, pattern(12)))
	require.NoError(t, a.Flush(bg))
	err := c.SealNewest(bg)
	require.ErrorIs(t, err, ErrFenced)
	require.NotErrorIs(t, err, ErrSealRefused)
	require.ErrorContains(t, err, "store ends at 12, Log at 0")
	require.True(t, c.Fenced())
	require.False(t, c.SealPending())
	require.False(t, e.exists(t, SealedKey(testPrefix, testKey)))

	puts := e.mem.Calls("put")
	require.ErrorIs(t, c.SealNewest(bg), ErrFenced)
	require.Equal(t, puts, e.mem.Calls("put"), "nothing further written")
	require.False(t, e.exists(t, SuccessorKey(testPrefix, testKey, 1)))
}
