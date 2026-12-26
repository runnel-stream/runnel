package stream

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// hookSlot holds a Log's successor hook, settable after the Log is open.
type hookSlot struct {
	mu sync.Mutex
	f  func(Key, string)
}

func (h *hookSlot) set(f func(Key, string)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.f = f
}

func (h *hookSlot) call(k Key, point string) {
	h.mu.Lock()
	f := h.f
	h.mu.Unlock()
	if f != nil {
		f(k, point)
	}
}

// hookAt returns a successor hook that runs f once, the first time it is
// called at point.
func hookAt(point string, f func()) func(Key, string) {
	var once sync.Once
	return func(_ Key, p string) {
		if p == point {
			once.Do(f)
		}
	}
}

// hookedLog opens a Log on e.mem with its own Options copy, whose
// successor hook is the returned slot.
func hookedLog(t *testing.T, e *logEnv, mode Mode) (*Log, *hookSlot) {
	t.Helper()
	h := &hookSlot{}
	o := e.opts
	o.SuccessorHook = h.call
	l, err := Open(context.Background(), e.mem, testPrefix, testKey, mode, o)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	return l, h
}

// twoLogs opens two Logs on e.mem, each with its own successor hook.
func twoLogs(t *testing.T, e *logEnv, mode Mode) (a, b *Log, ha, hb *hookSlot) {
	t.Helper()
	a, ha = hookedLog(t, e, mode)
	b, hb = hookedLog(t, e, mode)
	return a, b, ha, hb
}

// atEpochOne leaves 1000 bytes of epoch 1 in the store and opens two
// checkpoint Logs on it, each released to 400.
func atEpochOne(t *testing.T, e *logEnv) (a, b *Log, ha, hb *hookSlot, data []byte) {
	t.Helper()
	data = writeClosed(t, e, 1000)
	a, b, ha, hb = twoLogs(t, e, ModeCheckpoint)
	a.Release(400)
	b.Release(400)
	return a, b, ha, hb, data
}

// successorBody reads the successor key of pred from the store.
func (e *logEnv) successorBody(t *testing.T, pred int) string {
	t.Helper()
	data, _, err := e.mem.Get(context.Background(), SuccessorKey(testPrefix, testKey, pred))
	require.NoError(t, err)
	return string(data)
}

// markersOf returns the keys of the stored epoch markers of epoch.
func (e *logEnv) markersOf(t *testing.T, epoch int) []string {
	t.Helper()
	var out []string
	for _, o := range e.objects(t, ".epoch") {
		if ep, _, ok := ParseEpochKey(o.Key); ok && ep == epoch {
			out = append(out, o.Key)
		}
	}
	return out
}

// putRecorder records the keys of the objects it creates, in order.
type putRecorder struct {
	objstore.Store
	mu   sync.Mutex
	keys []string
}

func (s *putRecorder) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	err := s.Store.PutIfAbsent(ctx, key, data, crc)
	if err == nil {
		s.mu.Lock()
		s.keys = append(s.keys, key)
		s.mu.Unlock()
	}
	return err
}

// TestStartWritesKeyThenMarker: every epoch start creates its
// predecessor's successor key before its marker.
func TestStartWritesKeyThenMarker(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	rec := &putRecorder{Store: e.mem}
	l, err := Open(bg, rec, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	require.NoError(t, l.StartEpoch(bg, 1, 0))
	require.NoError(t, l.Append(0, pattern(1000)))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.StartEpoch(bg, 2, 1000))

	require.Equal(t, []string{
		SuccessorKey(testPrefix, testKey, 0),
		EpochKey(testPrefix, testKey, 1, 0),
		SegmentKey(testPrefix, testKey, 1, 0),
		SuccessorKey(testPrefix, testKey, 1),
		EpochKey(testPrefix, testKey, 2, 1000),
	}, rec.keys)
	require.Equal(t, "start 1 0\n", e.successorBody(t, 0))
	require.Equal(t, "start 2 1000\n", e.successorBody(t, 1))
}

// TestTwoStartsFromOneView: two writers that both follow epoch 1 cannot
// both start; the loser adopts the store's view and starts from it.
func TestTwoStartsFromOneView(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b, _, _, _ := atEpochOne(t, e)

	require.NoError(t, a.StartEpoch(bg, 2, 700))
	err := b.StartEpoch(bg, 3, 400)
	require.ErrorIs(t, err, ErrStartLost)
	require.NotErrorIs(t, err, ErrFenced)
	require.NotErrorIs(t, err, ErrSealed)
	require.False(t, b.StartPending())
	require.False(t, b.Fenced())
	require.Equal(t, 2, b.MaxEpoch())
	require.Empty(t, e.markersOf(t, 3), "no marker of epoch 3")

	require.NoError(t, b.StartEpoch(bg, 3, 400), "from the new view, after epoch 2")
	require.Equal(t, "start 3 400\n", e.successorBody(t, 2))
	require.Equal(t, 3, e.open(t, ModeCheckpoint).MaxEpoch())
}

// TestSameEpochAtAnotherOffset: the same epoch at another offset loses;
// the stream keeps one marker of the epoch.
func TestSameEpochAtAnotherOffset(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b, _, _, _ := atEpochOne(t, e)

	require.NoError(t, a.StartEpoch(bg, 2, 700))
	require.ErrorIs(t, b.StartEpoch(bg, 2, 400), ErrStartLost)
	require.Equal(t, []string{EpochKey(testPrefix, testKey, 2, 700)}, e.markersOf(t, 2))
	at, ok := b.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(700), at)
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, uint64(700), r.Durable())
}

// TestSameStartAfterTheOtherProduced: the same start, after the other
// writer produced in the epoch, is lost and the Log takes no epoch.
func TestSameStartAfterTheOtherProduced(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b, _, _, _ := atEpochOne(t, e)

	require.NoError(t, a.StartEpoch(bg, 2, 700))
	require.NoError(t, a.Append(700, pattern(100)))
	require.NoError(t, a.Flush(bg))

	err := b.StartEpoch(bg, 2, 700)
	require.ErrorIs(t, err, ErrStartLost)
	require.ErrorContains(t, err, "already produced by another writer")
	require.False(t, b.StartPending())
	require.Equal(t, 2, b.MaxEpoch())
	require.Equal(t, uint64(800), b.Durable())
	require.ErrorIs(t, b.Append(800, []byte("x")), ErrNoEpoch, "b did not start the epoch")
}

// TestSameStartAfterTheOtherWentOn: the same start, after the other writer
// sealed the epoch or started the next one without producing in it, is
// lost: the epoch's own successor key is in the start's listing. Applied,
// it would write into a sealed stream, or into an epoch already followed.
func TestSameStartAfterTheOtherWentOn(t *testing.T) {
	bg := context.Background()
	t.Run("sealed", func(t *testing.T) {
		e := newEnv(0)
		a, b, _, _, _ := atEpochOne(t, e)
		require.NoError(t, a.StartEpoch(bg, 2, 700))
		require.NoError(t, a.Seal(bg))

		err := b.StartEpoch(bg, 2, 700)
		require.ErrorIs(t, err, ErrStartLost)
		require.False(t, b.StartPending())
		sealed, length := b.Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 700, length)
		require.ErrorIs(t, b.Append(700, []byte("x")), ErrSealed)
		r := e.open(t, ModeCheckpoint)
		sealed, length = r.Sealed()
		require.True(t, sealed)
		require.EqualValues(t, 700, length)
	})
	t.Run("followed", func(t *testing.T) {
		e := newEnv(0)
		a, b, _, _, _ := atEpochOne(t, e)
		require.NoError(t, a.StartEpoch(bg, 2, 700))
		require.NoError(t, a.StartEpoch(bg, 3, 700))

		err := b.StartEpoch(bg, 2, 700)
		require.ErrorIs(t, err, ErrStartLost)
		require.False(t, b.StartPending())
		require.Equal(t, 3, b.MaxEpoch())
		require.ErrorIs(t, b.Append(700, []byte("x")), ErrNoEpoch, "b did not start the epoch")
	})
}

// TestSameStartBeforeTheOtherProduced: the same start before anything was
// produced in the epoch succeeds (it is the same content).
func TestSameStartBeforeTheOtherProduced(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b, _, _, _ := atEpochOne(t, e)

	require.NoError(t, a.StartEpoch(bg, 2, 700))
	require.NoError(t, b.StartEpoch(bg, 2, 700))
	require.NoError(t, b.Append(700, []byte("x")))
}

// TestStartLosesToASeal: a start that finds its predecessor sealed is
// lost; the Log adopts the seal.
func TestStartLosesToASeal(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	_, b, _, hb, data := atEpochOne(t, e)
	hb.set(hookAt(PointStartKey, func() {
		putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), SealSuccessor(1000, wire.CRC32C(data)).Encode())
	}))

	err := b.StartEpoch(bg, 2, 700)
	require.ErrorIs(t, err, ErrStartLost)
	require.NotErrorIs(t, err, ErrSealed)
	sealed, length := b.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(1000), length)
	require.Empty(t, e.markersOf(t, 2))
}

// TestKeyWriteWithoutAnswerIsPending: a key write that got no answer
// leaves the start pending; only the same start may be retried.
func TestKeyWriteWithoutAnswerIsPending(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	_, b, _, _, _ := atEpochOne(t, e)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("timeout"))
	require.Error(t, b.StartEpoch(ctx, 2, 700))
	e.sleeps.setOnSleep(nil)
	require.True(t, b.StartPending())

	require.ErrorContains(t, b.StartEpoch(bg, 3, 400), "must be retried first")
	require.NoError(t, b.StartEpoch(bg, 2, 700))
	require.Equal(t, "start 2 700\n", e.successorBody(t, 1))
}

// TestKeyLandedButErrored: a key write that landed and reported an error
// succeeds on the retry inside the call.
func TestKeyLandedButErrored(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	_, b, _, _, _ := atEpochOne(t, e)

	e.mem.PutSucceedsButReportsError(1)
	require.NoError(t, b.StartEpoch(bg, 2, 700))
	at, ok := b.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(700), at)
}

// TestGarbledKeyKeepsTheStartPending: a key that exists and cannot be read
// keeps the start pending; it neither fences the Log nor writes a marker.
func TestGarbledKeyKeepsTheStartPending(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	_, b, _, _, _ := atEpochOne(t, e)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), []byte("garbage"))

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	err := b.StartEpoch(ctx, 2, 700)
	e.sleeps.setOnSleep(nil)
	require.ErrorContains(t, err, SuccessorKey(testPrefix, testKey, 1))
	require.True(t, b.StartPending())
	require.False(t, b.Fenced())
	require.Empty(t, e.markersOf(t, 2))
}

// TestSettleMeetsAnUnreadableKey: a settle that finds the predecessor's key
// and cannot read it keeps the start pending and names the key; it writes
// nothing. (An object is never replaced, so the start stays pending for as
// long as the key holds what it holds.)
func TestSettleMeetsAnUnreadableKey(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, false)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), []byte("garbage"))
	puts := e.mem.Calls("put")

	err := l.SettleStart(bg, 2)
	require.ErrorContains(t, err, SuccessorKey(testPrefix, testKey, 1))
	require.True(t, l.StartPending())
	require.False(t, l.Fenced())
	require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
	require.Empty(t, e.markersOf(t, 2))
}

// TestDeadWriterBetweenKeyAndMarker: a writer that dies between its key
// and its marker leaves a start the next writer completes.
func TestDeadWriterBetweenKeyAndMarker(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	a, b, ha, _, _ := atEpochOne(t, e)

	ctx, cancel := context.WithCancel(bg)
	ha.set(hookAt(PointStartMarker, func() {
		cancel()
		e.mem.FailNext("put", 1, errors.New("gone"))
	}))
	require.Error(t, a.StartEpoch(ctx, 2, 700))
	require.Empty(t, e.markersOf(t, 2), "a died before its marker")
	require.NoError(t, a.Close())

	require.ErrorIs(t, b.StartEpoch(bg, 3, 400), ErrStartLost)
	require.Equal(t, []string{EpochKey(testPrefix, testKey, 2, 700)}, e.markersOf(t, 2), "b completed epoch 2's start")
	require.Equal(t, 2, b.MaxEpoch())
	require.NoError(t, b.StartEpoch(bg, 3, 700))
	require.Equal(t, "start 3 700\n", e.successorBody(t, 2))
}

// TestCompletionNeedsAnUnchangedNewestEpoch: a key whose predecessor is no
// longer the newest epoch in a fresh listing is not completed.
func TestCompletionNeedsAnUnchangedNewestEpoch(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	_, b, _, _, _ := atEpochOne(t, e)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), StartSuccessor(2, 700).Encode())
	putRaw(t, e.mem, EpochKey(testPrefix, testKey, 3, 400), nil)

	require.ErrorIs(t, b.StartEpoch(bg, 5, 400), ErrStartLost)
	require.Empty(t, e.markersOf(t, 2), "the listing's newest epoch is 3, not 1")
	require.Equal(t, 3, b.MaxEpoch())
}

// TestCompletionNeverWritesIntoASealedStream: a settle that finds a start
// announced in a stream holding sealed.json writes nothing.
func TestCompletionNeverWritesIntoASealedStream(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	data := writeClosed(t, e, 1000)
	b, _ := hookedLog(t, e, ModeCheckpoint)

	ctx, cancel := context.WithCancel(bg)
	e.sleeps.setOnSleep(cancel)
	e.mem.FailNext("put", 1, errors.New("timeout"))
	require.Error(t, b.StartEpoch(ctx, 3, 1000))
	e.sleeps.setOnSleep(nil)
	require.True(t, b.StartPending())

	body, err := SealedMarker(1000, wire.CRC32C(data))
	require.NoError(t, err)
	putRaw(t, e.mem, SealedKey(testPrefix, testKey), body)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), StartSuccessor(2, 700).Encode())

	require.NoError(t, b.SettleStart(bg, 3))
	require.Empty(t, e.markersOf(t, 2))
	sealed, length := b.Sealed()
	require.True(t, sealed)
	require.Equal(t, uint64(1000), length)
	require.False(t, b.StartPending())
}

// TestSettleAppliesWhatTheKeySays: a pending start whose key landed and
// whose marker did not is applied, its marker written.
func TestSettleAppliesWhatTheKeySays(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, true)

	require.NoError(t, l.SettleStart(bg, 2))
	require.Equal(t, []string{EpochKey(testPrefix, testKey, 2, 700)}, e.markersOf(t, 2))
	require.Equal(t, 2, l.MaxEpoch())
	at, ok := l.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(700), at)
	require.Equal(t, uint64(700), l.Durable())
	require.False(t, l.StartPending())
}

// TestSettleDropsAStartWithoutKey: a pending start whose key never landed
// is dropped, nothing written; the view is the store's.
func TestSettleDropsAStartWithoutKey(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, false)
	puts := e.mem.Calls("put")

	require.NoError(t, l.SettleStart(bg, 2))
	require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
	require.False(t, l.StartPending())
	require.Equal(t, 1, l.MaxEpoch())
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, r.Durable(), l.Durable())
	require.Equal(t, r.MaxEpoch(), l.MaxEpoch())
	require.Equal(t, r.EpochStartsAbove(0), l.EpochStartsAbove(0))
	require.Equal(t, r.TrimPoint(), l.TrimPoint())
}

// TestSettleDropsAStartThatLost: a pending start whose key another writer
// won is dropped, and that writer's epoch adopted.
func TestSettleDropsAStartThatLost(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, false)

	o := e.open(t, ModeCheckpoint)
	o.Release(400)
	require.NoError(t, o.StartEpoch(bg, 2, 400))
	require.NoError(t, o.Append(400, pattern(50)))
	require.NoError(t, o.Flush(bg))

	require.NoError(t, l.SettleStart(bg, 2))
	require.False(t, l.StartPending())
	at, ok := l.EpochStart(2)
	require.True(t, ok)
	require.Equal(t, uint64(400), at)
	require.Equal(t, uint64(450), l.Durable())
}

// TestSettleOwnEpoch: SettleStart settles a pending start of the epoch it
// names, and leaves one above it alone.
func TestSettleOwnEpoch(t *testing.T) {
	bg := context.Background()
	t.Run("at", func(t *testing.T) {
		e := newEnv(0)
		l := pendingStart(t, e, true)
		require.NoError(t, l.SettleStart(bg, 2))
		require.False(t, l.StartPending())
		_, ok := l.EpochStart(2)
		require.True(t, ok)
	})
	t.Run("below", func(t *testing.T) {
		e := newEnv(0)
		l := pendingStart(t, e, true)
		puts := e.mem.Calls("put")
		require.NoError(t, l.SettleStart(bg, 1))
		require.True(t, l.StartPending())
		require.Equal(t, puts, e.mem.Calls("put"))
	})
}

// TestSettleReadFailsStaysPending: a failed listing leaves the start
// pending; the next settle goes on.
func TestSettleReadFailsStaysPending(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, true)

	e.mem.FailNext("list", 1, errors.New("store down"))
	require.Error(t, l.SettleStart(bg, 2))
	require.True(t, l.StartPending())
	require.NoError(t, l.SettleStart(bg, 2))
	require.False(t, l.StartPending())
	_, ok := l.EpochStart(2)
	require.True(t, ok)
}

// TestLateKeyIsHarmless: a key that lands after its start was dropped is
// completed by whoever next follows its predecessor.
func TestLateKeyIsHarmless(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	l := pendingStart(t, e, false)
	require.NoError(t, l.SettleStart(bg, 2))
	require.False(t, l.StartPending())
	require.Equal(t, 1, l.MaxEpoch())

	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), StartSuccessor(2, 700).Encode())

	n := e.open(t, ModeCheckpoint)
	n.Release(400)
	require.ErrorIs(t, n.StartEpoch(bg, 3, 400), ErrStartLost)
	require.Equal(t, []string{EpochKey(testPrefix, testKey, 2, 700)}, e.markersOf(t, 2), "completed")
	require.Equal(t, 2, n.MaxEpoch())
	require.NoError(t, n.StartEpoch(bg, 3, 400))
	require.Equal(t, "start 3 400\n", e.successorBody(t, 2))

	r := e.open(t, ModeCheckpoint)
	require.Equal(t, 3, r.MaxEpoch())
	require.Equal(t, uint64(400), r.Durable())
}
