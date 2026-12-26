package bucket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/wire"
)

// fakeQueues is a Queues whose answers the test sets.
type fakeQueues struct {
	mu       sync.Mutex
	known    map[string]bool  // ns/uid -> exists
	knownErr error            // Known fails with it when set
	confirm  map[string]bool  // ns/uid -> absent, for ConfirmAbsent
	confirms int              // calls of ConfirmAbsent
	onKnown  func(key string) // called at each Known, when set
}

func newFakeQueues() *fakeQueues {
	return &fakeQueues{known: map[string]bool{}, confirm: map[string]bool{}}
}

func (q *fakeQueues) Known(ctx context.Context, ns, uid string) (bool, error) {
	q.mu.Lock()
	on := q.onKnown
	q.mu.Unlock()
	if on != nil {
		on(ns + "/" + uid)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.knownErr != nil {
		return false, q.knownErr
	}
	return q.known[ns+"/"+uid], nil
}

func (q *fakeQueues) ConfirmAbsent(ctx context.Context, ns, uid string) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.confirms++
	return q.confirm[ns+"/"+uid], nil
}

func (q *fakeQueues) set(ns, uid string, exists bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.known[ns+"/"+uid] = exists
}

// memDeleter deletes through s, one object at a time, checking guard
// before each.
func memDeleter(s objstore.Store) Deleter {
	return func(ctx context.Context, objs []objstore.ObjectInfo, guard func() bool) error {
		for _, o := range objs {
			if !guard() {
				return errors.New("guard no longer holds")
			}
			if err := s.Delete(ctx, o.Key); err != nil {
				return err
			}
		}
		return nil
	}
}

const testGap = 2 * time.Minute

func (f *fixture) sweeper(t *testing.T, qs Queues, o SweepOptions) *Sweeper {
	t.Helper()
	if qs == nil {
		qs = newFakeQueues()
	}
	if o.ClockTolerance == 0 {
		o.ClockTolerance = time.Millisecond // the tests set the clock exactly
	}
	return NewSweeper(f.s, qs, memDeleter(f.store), o)
}

// all is every key of the test queue.
func (f *fixture) all() []string { return f.mem.Keys(testKeys().Root()) }

// keysOf is every key of the test queue that names item id.
func (f *fixture) keysOf(id string) []string {
	var out []string
	for _, k := range f.all() {
		if strings.Contains(k, id) {
			out = append(out, k)
		}
	}
	return out
}

// done pushes item key, leases it and finishes it succeeded, kept keep.
func (f *fixture) done(t *testing.T, key string, keep time.Duration) string {
	t.Helper()
	id := f.leased(t, key)
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: keep,
	}))
	return id
}

func TestExpireDeletesRememberedItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	done := f.done(t, "k1", time.Hour)
	failed := f.failed(t, "k2")
	dropped := f.push(t, item("k3"))[0].ID
	require.NoError(t, f.s.Drop(ctx, testRef, dropped, time.Hour))
	w := f.sweeper(t, nil, SweepOptions{})

	f.clock.t = f.clock.t.Add(time.Hour + time.Second)
	require.NoError(t, w.Expire(ctx))
	for _, id := range []string{done, failed, dropped} {
		require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))
		_, err := f.s.Get(ctx, testRef, id)
		require.ErrorIs(t, err, queue.ErrNoItem)
	}
	require.Equal(t, 3, w.Counts().Expired)
}

// TestExpireWaitsTheClockTolerance: an item is expired only once its
// delete time is ClockTolerance (default 5 s) past by the sweeper's clock.
func TestExpireWaitsTheClockTolerance(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.done(t, "k1", time.Hour)
	w := NewSweeper(f.s, newFakeQueues(), memDeleter(f.store), SweepOptions{})
	f.clock.t = f.clock.t.Add(time.Hour + 4*time.Second)
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, queue.StateDone, f.state(t, id))
	f.clock.t = f.clock.t.Add(2 * time.Second)
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, 1, w.Counts().Expired)
}

func TestExpireLeavesNotYetDue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.done(t, "k1", time.Hour)
	before := f.all()
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(time.Hour - time.Second)
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, before, f.all())
	require.Equal(t, queue.StateDone, f.state(t, id))
}

// TestExpireLeavesRequeuedItem: a failed/ entry left stale by a requeue
// (its delete failed) is removed; the item stays.
func TestExpireLeavesRequeuedItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.failed(t, "k1")
	f.mem.FailNext(objstore.OpDelete, 1, errors.New("boom"))
	require.Error(t, f.s.Requeue(ctx, testRef, id))
	require.Len(t, f.keys("failed/"), 1)

	f.clock.t = f.clock.t.Add(2 * time.Hour)
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Expire(ctx))
	require.Empty(t, f.keys("failed/"))
	require.Empty(t, f.keys("expiring/"))
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Len(t, f.keys("ready/"), 1)
	_, _, err := f.mem.Head(ctx, k.Item(id))
	require.NoError(t, err)
}

// passGaps runs n passes of Expire, each one gap and a second after the
// last: a marker goes in the first round that starts a gap after its
// item was found absent (or of another life).
func (f *fixture) passGaps(t *testing.T, w *Sweeper, n int) {
	t.Helper()
	for range n {
		f.clock.t = f.clock.t.Add(testGap + time.Second)
		require.NoError(t, w.Expire(context.Background()))
	}
}

// TestMarkerOutlivesTheGap: the item is found absent at a (the clock
// after the look); the marker goes in a round that starts at a + gap or
// later, never before.
func TestMarkerOutlivesTheGap(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	require.NoError(t, w.Expire(ctx)) // a
	require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))

	f.clock.t = f.clock.t.Add(testGap - time.Millisecond)
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id), "kept before a + gap")

	f.clock.t = f.clock.t.Add(time.Millisecond)
	require.NoError(t, w.Expire(ctx))
	require.Empty(t, f.keysOf(id), "removed at a + gap")
	require.Equal(t, 1, w.Counts().MarkersRemoved)
}

func TestPushDuringExpiryIsBusyThenCreates(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	var during []queue.PushResult
	h.before = func(key string) {
		if key == k.Expiring(id) && during == nil {
			during, _ = f.s.Push(ctx, testRef, []queue.PushItem{item("k1")})
		}
	}
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, resultBusy, during[0].Result, "the expired event is written: busy")
	require.Equal(t, resultBusy, f.push(t, item("k1"))[0].Result, "the marker holds pushes back")

	life := k.Life(id)
	f.passGaps(t, w, 1)
	require.Empty(t, f.keysOf(id))

	require.Equal(t, resultCreated, f.push(t, item("k1"))[0].Result)
	require.NotEqual(t, life, k.Life(id), "a new life")
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, 1, got[0].Attempt, "a new life's first attempt")
	require.Equal(t, k.Life(id), got[0].Life)
}

// TestExpireDiedMidway: the deletes of an expiry fail; the item is
// expired (dead to every verb) and its marker stands while items/<id>
// exists; a later pass finishes.
func TestExpireDiedMidway(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	for range 2 {
		f.mem.FailNext(objstore.OpDelete, 100, errors.New("boom"))
		require.NoError(t, w.Expire(ctx), "one item's failure is not the walk's")
		f.mem.FailNext(objstore.OpDelete, 0, nil)
		require.Contains(t, f.keysOf(id), k.Expiring(id), "the marker stays while the item exists")
		require.Contains(t, f.keysOf(id), k.Item(id))
		_, err := f.s.Get(ctx, testRef, id)
		require.ErrorIs(t, err, queue.ErrNoItem, "expired: reported as no item")
		require.Equal(t, resultBusy, f.push(t, item("k1"))[0].Result)
		f.clock.t = f.clock.t.Add(2 * testGap)
	}
	require.Positive(t, w.Counts().Errors)

	require.NoError(t, w.Expire(ctx))
	require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))
	f.passGaps(t, w, 1)
	require.Empty(t, f.keysOf(id))
}

// TestExpireResumedFromTheMarker: a sweep died after deleting the final
// entry (the walk no longer finds the item): the marker pass finishes.
func TestExpireResumedFromTheMarker(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	v, err := f.s.Get(ctx, testRef, id)
	require.NoError(t, err)
	f.put(t, k.History(id, len(v.Events)+1), queue.Event{Kind: queue.EventExpired, At: f.clock.t})
	f.put(t, k.Expiring(id), f.clock.t.Add(-2*testGap).Format(time.RFC3339Nano))
	for _, e := range f.keys("done/") {
		require.NoError(t, f.mem.Delete(ctx, e))
	}
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Expire(ctx))
	require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))
}

// TestExpireVersusRequeue: a requeue and a sweep race for the item's next
// sequence number; whichever wins, an acknowledged requeue keeps the item.
func TestExpireVersusRequeue(t *testing.T) {
	ctx := context.Background()
	k := testKeys()

	t.Run("requeue between the sweep's load and its event", func(t *testing.T) {
		f, h := newHookedFixture(t)
		id := f.failed(t, "k1")
		var reqErr error
		armed := true
		h.before = func(key string) {
			if armed && key == k.History(id, 3) {
				armed = false
				reqErr = f.s.Requeue(ctx, testRef, id)
			}
		}
		w := f.sweeper(t, nil, SweepOptions{})
		f.clock.t = f.clock.t.Add(2 * time.Hour)
		require.NoError(t, w.Expire(ctx))
		require.False(t, armed)
		require.NoError(t, reqErr)
		require.Equal(t, queue.StateWaiting, f.state(t, id))
		require.Empty(t, f.keys("expiring/"))
		require.Equal(t, 1, w.Counts().Abandoned)
		require.Zero(t, w.Counts().Expired)
	})

	t.Run("sweep between the requeue's load and its event", func(t *testing.T) {
		f, h := newHookedFixture(t)
		id := f.failed(t, "k1")
		w := f.sweeper(t, nil, SweepOptions{})
		f.clock.t = f.clock.t.Add(2 * time.Hour)
		armed := true
		h.before = func(key string) {
			if armed && key == k.History(id, 3) {
				armed = false
				require.NoError(t, w.Expire(ctx))
			}
		}
		err := f.s.Requeue(ctx, testRef, id)
		require.False(t, armed)
		require.ErrorIs(t, err, queue.ErrNoItem, "the item was deleted under the requeue: not acknowledged")
		_, err = f.s.Get(ctx, testRef, id)
		require.ErrorIs(t, err, queue.ErrNoItem)
		require.Equal(t, 1, w.Counts().Expired)

		// The requeue's stray event (and entry) are cleaned up; then the
		// marker goes.
		require.NoError(t, w.Expire(ctx))
		require.NoError(t, w.Orphans(ctx))
		require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))
		for range 2 {
			f.clock.t = f.clock.t.Add(testGap + time.Second)
			require.NoError(t, w.Expire(ctx))
		}
		require.Empty(t, f.keysOf(id))
	})

	t.Run("sweep event lands first, then the requeue judges again", func(t *testing.T) {
		f, h := newHookedFixture(t)
		id := f.failed(t, "k1")
		w := f.sweeper(t, nil, SweepOptions{})
		f.clock.t = f.clock.t.Add(2 * time.Hour)
		armed := true
		h.before = func(key string) {
			if armed && key == k.History(id, 3) {
				armed = false
				// Only the sweep's event: it writes and then dies.
				f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventExpired, At: f.clock.t})
			}
		}
		err := f.s.Requeue(ctx, testRef, id)
		require.ErrorIs(t, err, queue.ErrNoItem)
		require.NoError(t, w.Expire(ctx))
		require.Equal(t, []string{k.Expiring(id)}, f.keysOf(id))
	})
}

func TestDropOfExpiredItemIsNoItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventExpired, At: f.clock.t})
	require.ErrorIs(t, f.s.Drop(ctx, testRef, id, time.Hour), queue.ErrNoItem)
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, id), queue.ErrNoItem)
	require.ErrorIs(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}), queue.ErrConflict)
	got, _ := f.lease(t, 10, 10)
	require.Empty(t, got)
}

// oldLife is a life no test item has.
const oldLife = "fedcba9876543210"

// TestItemMadeUnderAMarkerWaits: an item a push created while the marker
// of an old life of its key stood. While the marker stands it survives the
// marker pass and Orphans, gets no entry (not even from a lease that meets
// the old life's stale ready/ entry), cannot be leased, and is not
// acknowledged: push busy, requeue and drop busy. Once the marker is gone
// a repeated push answers exists and the item is leased once.
func TestItemMadeUnderAMarkerWaits(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.oldItem(t, "k1", 0)
	life := testLife(id)
	f.put(t, k.Keys.Expiring(id, oldLife), f.clock.t.Format(time.RFC3339Nano))
	f.put(t, k.Keys.Ready(f.clock.t.Add(-time.Hour), false, id, oldLife, 0), struct{}{})
	w := f.sweeper(t, nil, SweepOptions{})
	waits := func(when string) {
		t.Helper()
		require.Equal(t, resultBusy, f.push(t, item("k1"))[0].Result, when)
		require.ErrorIs(t, f.s.Drop(ctx, testRef, id, time.Hour), queue.ErrBusy, when)
		require.ErrorIs(t, f.s.Requeue(ctx, testRef, id), queue.ErrBusy, when)
		got, _ := f.lease(t, 10, 10)
		require.Empty(t, got, when)
		require.Empty(t, f.keys("ready/"), when)
		require.Equal(t, life, k.Life(id), when)
		require.Empty(t, f.mem.Keys(k.Keys.HistoryRoot(id)), when)
		require.Equal(t, []string{k.Keys.Expiring(id, oldLife)}, f.keys("expiring/"), when)
	}
	waits("at the start")
	require.NoError(t, w.Expire(ctx))
	waits("after a marker pass")
	f.clock.t = f.clock.t.Add(testGap / 2)
	require.NoError(t, w.Orphans(ctx))
	require.NoError(t, w.Expire(ctx))
	waits("after Orphans and another marker pass")

	f.passGaps(t, w, 1)
	require.Empty(t, f.keys("expiring/"), "the marker went a gap after a")
	require.Equal(t, life, k.Life(id))
	res := f.push(t, item("k1"))[0]
	require.Equal(t, resultExists, res.Result)
	require.Equal(t, queue.StateWaiting, res.State)
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, life, got[0].Life)
	again, _ := f.lease(t, 10, 10)
	require.Empty(t, again)
}

// TestItemMadeUnderAMarkerGetsItsEntryFromOrphans: the same item, never
// pushed again: Orphans gives it its entry once it is OrphanAge old and
// the marker is gone, and not before.
func TestItemMadeUnderAMarkerGetsItsEntryFromOrphans(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.oldItem(t, "k1", 11*time.Minute)
	f.put(t, k.Keys.Expiring(id, oldLife), f.clock.t.Format(time.RFC3339Nano))
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Empty(t, f.keys("ready/"), "old enough, but under a marker")
	require.NoError(t, w.Expire(ctx))
	f.clock.t = f.clock.t.Add(testGap / 2)
	require.NoError(t, w.Expire(ctx))
	require.NoError(t, w.Orphans(ctx))
	require.Empty(t, f.keys("ready/"))
	f.passGaps(t, w, 1)
	require.Empty(t, f.keys("expiring/"))
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, []string{k.Keys.Ready(f.clock.t.Add(-testGap/2-testGap-time.Second-11*time.Minute), false, id, testLife(id), 0)}, f.keys("ready/"))
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
}

// TestOrphansRelistMarkers: a marker put after the Orphans pass listed
// expiring/ still holds the item back: orphanItem lists the markers of
// the item again before it adds an entry.
func TestOrphansRelistMarkers(t *testing.T) {
	f, h := newListHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.oldItem(t, "k1", 11*time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	h.onList = func(prefix string) error {
		if prefix == k.ReadyDir() {
			h.onList = nil
			f.put(t, k.Keys.Expiring(id, oldLife), f.clock.t.Format(time.RFC3339Nano))
		}
		return nil
	}
	require.NoError(t, w.Orphans(ctx))
	require.Empty(t, f.keys("ready/"))
}

// TestOrphanAgeIsRaisedToTheRoundBound: an OrphanAge that does not exceed
// ExpireGap/2 + CallBound is raised to ExpireGap.
func TestOrphanAgeIsRaisedToTheRoundBound(t *testing.T) {
	f := newFixture(t)
	s := mustNew(t, f.mem, testPrefix, Options{Now: f.clock.now, Logf: t.Logf, CallBound: 10 * time.Second})
	for _, age := range []time.Duration{time.Second, testGap/2 + 10*time.Second} {
		w := NewSweeper(s, newFakeQueues(), memDeleter(f.mem), SweepOptions{OrphanAge: age})
		require.Equal(t, testGap, w.o.OrphanAge, "OrphanAge %v", age)
	}
	w := NewSweeper(s, newFakeQueues(), memDeleter(f.mem), SweepOptions{OrphanAge: testGap/2 + 11*time.Second})
	require.Equal(t, testGap/2+11*time.Second, w.o.OrphanAge)
	w = NewSweeper(s, newFakeQueues(), memDeleter(f.mem), SweepOptions{})
	require.Equal(t, defaultOrphanAge, w.o.OrphanAge)

	// An item younger than ExpireGap gets no entry from a sweeper asked
	// for less.
	id := f.oldItem(t, "k1", testGap-time.Second)
	f.s = s
	w = NewSweeper(s, newFakeQueues(), memDeleter(f.mem), SweepOptions{OrphanAge: time.Second})
	require.NoError(t, w.Orphans(context.Background()))
	require.Empty(t, f.keys("ready/"))
	f.clock.t = f.clock.t.Add(2 * time.Second)
	require.NoError(t, w.Orphans(context.Background()))
	require.Equal(t, []string{readyOf(f, id)}, f.keys("ready/"))
}

func readyOf(f *fixture, id string) string {
	it, err := f.s.getItem(context.Background(), testQKeys(), id)
	if err != nil {
		return ""
	}
	return testQKeys().Ready(it.PushedAt, false, id, it.Life, 0)
}

// TestMarkerBodyIsNotRead: a marker's body is for people; one that does
// not parse goes like any other.
func TestMarkerBodyIsNotRead(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	require.NoError(t, f.mem.PutIfAbsent(ctx, k.Keys.Expiring(id, oldLife), []byte("?"), wire.CRC32C([]byte("?"))))
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Expire(ctx))
	require.Len(t, f.keys("expiring/"), 1)
	f.passGaps(t, w, 1)
	require.Empty(t, f.keys("expiring/"))
}

// oldItem stores an item pushed age ago, with nothing else.
func (f *fixture) oldItem(t *testing.T, key string, age time.Duration) string {
	t.Helper()
	id := queue.ItemID(key)
	f.put(t, testKeys().Item(id), queue.Item{ID: id, Key: key, Params: json.RawMessage(`{"a":1}`), PushedAt: f.clock.t.Add(-age)})
	return id
}

func TestOrphanGetsReadyEntry(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.oldItem(t, "k1", 11*time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, []string{k.Ready(f.clock.t.Add(-11*time.Minute), false, id, 0)}, f.keys("ready/"))
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
}

func TestOrphanSweepLeavesYoungItem(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.oldItem(t, "k1", 9*time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Empty(t, f.keys("ready/"))
}

// TestOrphanWithHistoryGetsItsEntry: a drop that died after its event left
// the item with history and no entry; the sweep adds its dropped/ entry.
func TestOrphanWithHistoryGetsItsEntry(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.push(t, item("k1"))[0].ID
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	want := f.keys("dropped/")
	require.Len(t, want, 1)
	require.NoError(t, f.mem.Delete(ctx, want[0]))
	f.clock.t = f.clock.t.Add(11 * time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, want, f.keys("dropped/"))
}

// TestOrphanRunningEntryOfGoneItemIsDeleted: the entries of a gone item,
// and those of a dead life of an item that lives again, are deleted
// (their names are their lives'); those of the current life stay.
func TestOrphanRunningEntryOfGoneItemIsDeleted(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	live := f.leased(t, "k1")
	gone := queue.ItemID("k2")
	f.put(t, k.Running(gone, 1), struct{}{})
	f.put(t, k.Ready(f.clock.t, false, gone, 0), struct{}{})
	f.put(t, k.Keys.Running(live, oldLife, 1), struct{}{})
	f.put(t, k.Keys.Final(queue.StateDone, f.clock.t, live, oldLife, 2), struct{}{})
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, []string{k.Running(live, 1)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
	require.Empty(t, f.keys("done/"))
}
func TestOrphansSkipExpiringItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.oldItem(t, "k1", time.Hour)
	f.put(t, k.Expiring(id), f.clock.t.Format(time.RFC3339Nano))
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Empty(t, f.keys("ready/"))
}

// otherQueue stores one object in queue uid of namespace ns.
func (f *fixture) otherQueue(t *testing.T, ns, uid string) queue.Keys {
	t.Helper()
	k := queue.Keys{Prefix: testPrefix, Namespace: ns, QueueUID: uid}
	f.put(t, k.Item(queue.ItemID("x")), queue.Item{ID: queue.ItemID("x"), Key: "x", Params: json.RawMessage(`{}`), PushedAt: f.clock.t})
	f.put(t, k.History(queue.ItemID("x"), testLife(queue.ItemID("x")), 1), queue.Event{Kind: queue.EventDropped, At: f.clock.t})
	return k
}

func TestDeletedQueueNeedsTwoPassesAndConfirmation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	gone := f.otherQueue(t, "ns2", "uid-gone")
	f.otherQueue(t, "ns2", "uid-live")
	qs := newFakeQueues()
	qs.set("ns2", "uid-live", true)
	qs.set(testRef.Namespace, testRef.UID, true)
	w := f.sweeper(t, qs, SweepOptions{})

	require.NoError(t, w.Deleted(ctx))
	require.Len(t, f.mem.Keys(gone.Root()), 2, "the first sight deletes nothing")
	require.Zero(t, qs.confirms)

	f.clock.t = f.clock.t.Add(30 * time.Second)
	require.NoError(t, w.Deleted(ctx))
	require.Len(t, f.mem.Keys(gone.Root()), 2, "not before AbsentGap")
	require.Zero(t, qs.confirms)

	f.clock.t = f.clock.t.Add(31 * time.Second)
	require.NoError(t, w.Deleted(ctx))
	require.Len(t, f.mem.Keys(gone.Root()), 2, "ConfirmAbsent false deletes nothing")
	require.Equal(t, 1, qs.confirms)

	f.clock.t = f.clock.t.Add(time.Hour)
	qs.confirm["ns2/uid-gone"] = true
	require.NoError(t, w.Deleted(ctx))
	require.Len(t, f.mem.Keys(gone.Root()), 2, "the false answer was forgotten: a first sight again")
	require.Equal(t, 1, qs.confirms)

	f.clock.t = f.clock.t.Add(time.Minute)
	require.NoError(t, w.Deleted(ctx))
	require.Empty(t, f.mem.Keys(gone.Root()))
	require.Len(t, f.mem.Keys(queue.QueuesDir(testPrefix, "ns2")+"uid-live/"), 2)
	require.Equal(t, 1, w.Counts().QueuesDeleted)
}

func TestDeletedQueueKnownAgainBeforeDelete(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	gone := f.otherQueue(t, "ns2", "uid-gone")
	qs := newFakeQueues()
	qs.set(testRef.Namespace, testRef.UID, true)
	qs.confirm["ns2/uid-gone"] = true
	w := f.sweeper(t, qs, SweepOptions{})
	require.NoError(t, w.Deleted(ctx))
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	confirmed := false
	qs.onKnown = func(key string) {
		if key == "ns2/uid-gone" && qs.confirms > 0 && !confirmed {
			confirmed = true
			qs.set("ns2", "uid-gone", true) // the Queue is back before the deleter's request
		}
	}
	require.NoError(t, w.Deleted(ctx))
	require.True(t, confirmed)
	require.Len(t, f.mem.Keys(gone.Root()), 2, "the guard stopped the deletion")
	require.Zero(t, w.Counts().QueuesDeleted)
}

func TestDeletedQueueKnownFailsForgetsNothing(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	gone := f.otherQueue(t, "ns2", "uid-gone")
	qs := newFakeQueues()
	qs.set(testRef.Namespace, testRef.UID, true)
	qs.confirm["ns2/uid-gone"] = true
	w := f.sweeper(t, qs, SweepOptions{})
	require.NoError(t, w.Deleted(ctx))
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	qs.knownErr = errors.New("no view")
	require.NoError(t, w.Deleted(ctx))
	require.Len(t, f.mem.Keys(gone.Root()), 2)
	qs.knownErr = nil
	require.NoError(t, w.Deleted(ctx))
	require.Empty(t, f.mem.Keys(gone.Root()), "still remembered from the first sight")
}

func TestSweepOnlyOwnedNamespaces(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	other := f.otherQueue(t, "ns2", "uid-2")
	ok := f.done(t, "k1", time.Minute)
	qs := newFakeQueues()
	qs.confirm["ns2/uid-2"] = true
	qs.confirm[testRef.Namespace+"/"+testRef.UID] = true
	qs.set(testRef.Namespace, testRef.UID, true)
	w := f.sweeper(t, qs, SweepOptions{Owns: func(ns string) bool { return ns == testRef.Namespace }})
	f.clock.t = f.clock.t.Add(time.Hour)
	for range 3 {
		require.NoError(t, w.Deleted(ctx))
		require.NoError(t, w.Orphans(ctx))
		require.NoError(t, w.Expire(ctx))
		f.clock.t = f.clock.t.Add(time.Hour)
	}
	require.Len(t, f.mem.Keys(other.Root()), 2, "ns2 is not ours")
	require.Empty(t, f.keysOf(ok), "ns is ours: its done item expired")
	require.Zero(t, qs.confirms)
}

func TestSweepWalkFailureIsReturned(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.done(t, "k1", time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	f.mem.FailNext(objstore.OpList, 1, errors.New("boom"))
	require.Error(t, w.Expire(ctx))
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, w.Orphans(cctx), context.Canceled)
}

// delHooked is a hooked Mem whose deletes first call beforeDelete with
// the key.
type delHooked struct {
	*hooked
	beforeDelete func(key string)
}

func (d *delHooked) Delete(ctx context.Context, key string) error {
	if d.beforeDelete != nil {
		d.beforeDelete(key)
	}
	return d.hooked.Delete(ctx, key)
}

// newDelHookedFixture is newFixture over a Mem with put and delete hooks.
func newDelHookedFixture(t *testing.T) (*fixture, *delHooked) {
	t.Helper()
	f, h := newHookedFixture(t)
	d := &delHooked{hooked: h}
	f.store = d
	f.s = mustNew(t, d, testPrefix, Options{Now: f.clock.now, Logf: t.Logf})
	return f, d
}

// TestLateDeleteOfAnOldLifeSparesTheNewOne (B1): a sweep of life 1 lists
// its history and is slow to delete it; meanwhile (its marker gone too
// early: by hand here) the key is pushed again and leased. The late
// deletes touch only life 1's names: life 2's attempt 1 stays in flight,
// and a lease hands it out exactly once.
func TestLateDeleteOfAnOldLifeSparesTheNewOne(t *testing.T) {
	f, d := newDelHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	life1 := k.Life(id)
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	var life2 string
	var leased []queue.Attempt
	d.beforeDelete = func(key string) {
		if key != k.Keys.History(id, life1, 1) || life2 != "" {
			return
		}
		require.NoError(t, f.mem.Delete(ctx, k.Keys.Expiring(id, life1)))
		require.Equal(t, resultCreated, f.push(t, item("k1"))[0].Result)
		life2 = k.Life(id)
		leased, _ = f.lease(t, 10, 10)
	}
	require.NoError(t, w.Expire(ctx))
	require.NotEmpty(t, life2)
	require.NotEqual(t, life1, life2)
	require.Len(t, leased, 1)
	require.Equal(t, queue.Attempt{ID: id, Life: life2, Attempt: 1}, queue.Attempt{ID: leased[0].ID, Life: leased[0].Life, Attempt: leased[0].Attempt})
	require.Equal(t, queue.StateRunning, f.state(t, id))
	again, running := f.lease(t, 10, 10)
	require.Empty(t, again, "attempt 1 of life 2 is handed out once")
	require.Equal(t, 1, running)
	require.Empty(t, f.mem.Keys(k.Keys.HistoryDir(id, life1)))
	require.Len(t, f.mem.Keys(k.Keys.HistoryDir(id, life2)), 1)
}

// TestStaleMarkerDoesNotExpireANewLife: sweeper A lists the page of
// expiring/ holding the marker of life 1 and is held; sweeper B removes
// the marker (a gap after it found the item absent); a push creates life
// 2 (created). A, released, comes to its stale key: life 2 is left
// alone, waiting with its ready/ entry and no history.
func TestStaleMarkerDoesNotExpireANewLife(t *testing.T) {
	f, h := newListHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	life1 := k.Life(id)
	a, b := f.sweeper(t, nil, SweepOptions{}), f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	require.NoError(t, b.Expire(ctx)) // expires life 1, then finds items/<id> absent: a
	require.Equal(t, []string{k.Keys.Expiring(id, life1)}, f.keys("expiring/"))
	f.clock.t = f.clock.t.Add(testGap + time.Second)

	var res []queue.PushResult
	h.onPage = func(prefix string) {
		if prefix != k.ExpiringRoot() {
			return
		}
		h.onPage = nil
		require.NoError(t, b.Expire(ctx)) // removes the marker
		require.Empty(t, f.keys("expiring/"))
		res = f.push(t, item("k1"))
	}
	require.NoError(t, a.Expire(ctx))
	require.NotNil(t, res, "A was held at its page")
	require.Equal(t, resultCreated, res[0].Result)
	require.Contains(t, f.keys("items/"), k.Item(id), "the acknowledged life 2 survives A's stale key")
	life2 := k.Life(id)
	require.NotEqual(t, life1, life2)
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Empty(t, f.mem.Keys(k.Keys.HistoryDir(id, life2)), "A wrote no expired event")
	require.Empty(t, f.keys("expiring/"))
	require.Len(t, f.keys("ready/"), 1)
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, life2, got[0].Life)
}

// TestLateOldDeleteOfAnItemMadeUnderAMarker: life 1 is expired and its
// marker stands; a push whose first listing came before the marker made
// life 2 (nobody's). Sweeper A meets life 2 under the marker of life 1.
// A late delete of life 1's items/<id> then takes life 2, B removes the
// marker a gap later, and a push creates life 3. Nothing deletes life 3:
// no round that loaded life 2 deletes items/<id> (before R17 one that
// expired life 2 did, after the marker had gone).
func TestLateOldDeleteOfAnItemMadeUnderAMarker(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	life1 := k.Life(id)
	a, b := f.sweeper(t, nil, SweepOptions{}), f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	require.NoError(t, b.Expire(ctx)) // expires life 1; a
	require.Empty(t, f.keys("items/"))
	f.put(t, k.Item(id), queue.Item{ID: id, Key: "k1", Params: json.RawMessage(`{"a":1}`), PushedAt: f.clock.t}) // life 2, nobody's
	life2 := testLife(id)

	var res []queue.PushResult
	later := func() {
		require.NoError(t, f.mem.Delete(ctx, k.Item(id))) // life 1's late delete lands
		f.clock.t = f.clock.t.Add(testGap + time.Second)
		require.NoError(t, b.Expire(ctx)) // removes the marker of life 1
		require.Empty(t, f.keys("expiring/"))
		res = f.push(t, item("k1"))
	}
	h.before = func(key string) { // before R17: A pauses before its marker of life 2
		if key == k.Keys.Expiring(id, life2) && res == nil {
			later()
		}
	}
	require.NoError(t, a.Expire(ctx))
	h.before = nil
	if res == nil {
		later()
	}
	require.Equal(t, resultCreated, res[0].Result)
	require.Contains(t, f.keys("items/"), k.Item(id), "the acknowledged life 3 survives")
	life3 := k.Life(id)
	require.NotEqual(t, life1, life3)
	require.NotEqual(t, life2, life3)
	require.NoError(t, a.Expire(ctx))
	require.NoError(t, b.Expire(ctx))
	f.passGaps(t, a, 2)
	require.NoError(t, a.Orphans(ctx))
	require.Equal(t, life3, k.Life(id))
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, life3, got[0].Life)
}

// TestOrphansSpareANewLifesEntry (B3): an orphans pass lists running/ (an
// entry of a gone life), then the key is pushed again and leased before
// it lists items/: the new life's running/ entry, not in its listing and
// of another name, survives; the old one goes.
func TestOrphansSpareANewLifesEntry(t *testing.T) {
	f, h := newListHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.put(t, k.Keys.Running(id, oldLife, 1), struct{}{})
	w := f.sweeper(t, nil, SweepOptions{})
	h.onList = func(prefix string) error {
		if prefix == k.ItemsDir() {
			h.onList = nil
			f.push(t, item("k1"))
			got, _ := f.lease(t, 10, 10)
			require.Len(t, got, 1)
		}
		return nil
	}
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.NotEqual(t, oldLife, k.Life(id))
}

// TestLateItemDeleteLandsBeforeTheMarkerGoes: two sweeps finish the
// expiry of one life; the second one's delete of items/<id> is slow. A
// third sweeper found the item absent at a; a push made while the slow
// delete is in flight (half a gap later) still meets the marker, so the
// late delete cannot take a new life's item. With the marker going at
// a + gap/2 a new item would be created and then deleted.
func TestLateItemDeleteLandsBeforeTheMarkerGoes(t *testing.T) {
	f, d := newDelHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	life := k.Life(id)
	// A sweep wrote the expired event and the marker, and died.
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventExpired, At: f.clock.t})
	f.put(t, k.Keys.Expiring(id, life), f.clock.t.Format(time.RFC3339Nano))
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	slow, other := f.sweeper(t, nil, SweepOptions{}), f.sweeper(t, nil, SweepOptions{})
	var during []queue.PushResult
	armed := true
	d.beforeDelete = func(key string) {
		if !armed || key != k.Item(id) {
			return
		}
		armed = false
		require.NoError(t, other.Expire(ctx)) // deletes items/<id>; a = now
		f.clock.t = f.clock.t.Add(testGap/2 + time.Second)
		require.NoError(t, other.Expire(ctx))
		during = f.push(t, item("k1"))
	}
	require.NoError(t, slow.Expire(ctx)) // its delete of items/<id> lands after the hook
	require.False(t, armed)
	require.Equal(t, resultBusy, during[0].Result, "the marker still stands")
	require.Empty(t, f.keys("items/"))

	f.passGaps(t, other, 1)
	require.Empty(t, f.keysOf(id))
	require.Equal(t, resultCreated, f.push(t, item("k1"))[0].Result)
	require.Contains(t, f.keys("items/"), k.Item(id))
}

// TestFinishOfAnOldLifeIsRefused: a Run of life 1's attempt 1 reports
// late, after life 2 started its own attempt 1: ErrConflict, and life 2's
// attempt stays open.
func TestFinishOfAnOldLifeIsRefused(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	f.push(t, item("k1"))
	first, _ := f.lease(t, 10, 10)
	require.Len(t, first, 1)
	id := first[0].ID
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: first[0].Life, Attempt: 1,
		Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Minute}))
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	require.NoError(t, w.Expire(ctx))
	f.passGaps(t, w, 1)
	require.Equal(t, resultCreated, f.push(t, item("k1"))[0].Result)
	second, _ := f.lease(t, 10, 10)
	require.Len(t, second, 1)
	require.Equal(t, 1, second[0].Attempt)
	require.NotEqual(t, first[0].Life, second[0].Life)

	err := f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: first[0].Life, Attempt: 1, Outcome: queue.OutcomeFailed, Final: true, Keep: time.Hour})
	require.ErrorIs(t, err, queue.ErrConflict)
	require.Equal(t, queue.StateRunning, f.state(t, id))
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: second[0].Life, Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}))
	require.Equal(t, queue.StateDone, f.state(t, id))
}

// TestOrphansLoadNoHealthyItem: once a pass has read each item, a pass
// over items whose entries did not change reads no object.
func TestOrphansLoadNoHealthyItem(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.done(t, "d", time.Hour)
	for i := range 20 {
		f.push(t, item(fmt.Sprintf("k%d", i)))
	}
	f.lease(t, 5, 5)
	f.clock.t = f.clock.t.Add(time.Hour)
	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx)) // reads each item once, and remembers its entries
	gets, heads := f.mem.Calls(objstore.OpGet), f.mem.Calls(objstore.OpHead)
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, gets, f.mem.Calls(objstore.OpGet))
	require.Equal(t, heads, f.mem.Calls(objstore.OpHead))
}

// TestRoundOutlivingItsBoundWritesNothing: a round of work on an item
// that outlives ExpireGap/2 (a pause between its load and its write)
// writes nothing more.
func TestRoundOutlivingItsBoundWritesNothing(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.failed(t, "k1")
	slow := &slowGet{Mem: f.mem, key: k.Item(id), d: 30 * time.Millisecond} // past the round's 20 ms
	s := mustNew(t, slow, testPrefix, Options{Now: f.clock.now, Logf: t.Logf, ExpireGap: 40 * time.Millisecond})
	err := s.Requeue(ctx, testRef, id)
	require.ErrorIs(t, err, errRoundOver)
	_, _, herr := f.mem.Head(ctx, k.History(id, 3))
	require.ErrorIs(t, herr, objstore.ErrNotFound)
	require.Equal(t, queue.StateFailed, f.state(t, id))
}

// slowGet is a Mem whose Get of key pauses d first, ignoring the context
// (as a paused process would).
type slowGet struct {
	*objstore.Mem
	key string
	d   time.Duration
}

func (s *slowGet) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if key == s.key {
		time.Sleep(s.d)
	}
	return s.Mem.Get(context.Background(), key)
}

// hookedLists is a Mem whose listings first call onList with their
// prefix; an error it returns fails the listing.
type hookedLists struct {
	*objstore.Mem
	onList func(prefix string) error
	// onPage, when set, is called with the prefix after each page was
	// read and before the caller gets it.
	onPage func(prefix string)
}

func (h *hookedLists) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	if h.onList != nil {
		if err := h.onList(prefix); err != nil {
			return err
		}
	}
	return h.Mem.ListPages(ctx, prefix, after, func(objs []objstore.ObjectInfo) error {
		if h.onPage != nil {
			h.onPage(prefix)
		}
		return fn(objs)
	})
}

func (h *hookedLists) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := h.ListPages(ctx, prefix, "", func(p []objstore.ObjectInfo) error { out = append(out, p...); return nil })
	return out, err
}

func newListHookedFixture(t *testing.T) (*fixture, *hookedLists) {
	t.Helper()
	f := newFixture(t)
	h := &hookedLists{Mem: f.mem}
	f.store = h
	f.s = mustNew(t, h, testPrefix, Options{Now: f.clock.now, Logf: t.Logf})
	return f, h
}

// TestInterruptedRequeueIsRepairedByOrphans: a requeue whose event was
// written but whose ready/ entry was not leaves the item waiting with
// only its failed/ entry. Orphans loads the items whose only entries are
// set aside, repairs this one, and remembers the right ones: a second
// pass reads nothing.
func TestInterruptedRequeueIsRepairedByOrphans(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.failed(t, "k1")
	other := f.failed(t, "k2") // rightly failed
	h.before = func(key string) {
		if strings.HasPrefix(key, k.ReadyDir()) {
			f.mem.FailNext(objstore.OpPut, 1, errors.New("boom"))
		}
	}
	err := f.s.Requeue(ctx, testRef, id)
	require.ErrorContains(t, err, "repeat the call")
	h.before = nil
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Empty(t, f.keys("ready/"))

	w := f.sweeper(t, nil, SweepOptions{})
	require.NoError(t, w.Orphans(ctx))
	require.Len(t, f.keys("ready/"), 1)
	require.Len(t, f.keys("failed/"), 1, "the stale failed/ entry is gone; the other's stays")
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, id, got[0].ID)
	require.Equal(t, queue.StateFailed, f.state(t, other))

	require.NoError(t, w.Orphans(ctx)) // the new ready/ entry: read once
	gets := f.mem.Calls(objstore.OpGet)
	require.NoError(t, w.Orphans(ctx))
	require.Equal(t, gets, f.mem.Calls(objstore.OpGet), "the verified entries are not read again")
}

// TestPushCreatingDuringAnExpiryIsBusy: a push lists no marker, then a
// sweep expires the old life (marker, items/<id>, the rest), then the
// push creates items/<id>: its second listing meets the marker, so the
// new item was made under a marker (busy, no entry); it waits, and once
// the marker is gone a repeated push answers exists.
func TestPushCreatingDuringAnExpiryIsBusy(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.done(t, "k1", time.Minute)
	w := f.sweeper(t, nil, SweepOptions{})
	f.clock.t = f.clock.t.Add(2 * time.Minute)
	armed := true
	h.before = func(key string) {
		if armed && key == k.Item(id) {
			armed = false
			require.NoError(t, w.Expire(ctx))
		}
	}
	res := f.push(t, item("k1"))
	require.False(t, armed)
	require.Equal(t, resultBusy, res[0].Result)
	require.Empty(t, f.keys("ready/"), "an item made under a marker gets no entry")
	h.before = nil
	life := k.Life(id)
	f.passGaps(t, w, 3)
	require.Empty(t, f.keys("expiring/"))
	require.Equal(t, life, k.Life(id), "it waited, and is an ordinary item now")
	require.Equal(t, resultExists, f.push(t, item("k1"))[0].Result)
	require.Len(t, f.keys("ready/"), 1)
}
