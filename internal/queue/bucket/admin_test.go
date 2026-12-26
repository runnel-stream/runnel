package bucket

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// failed pushes item key, leases it and finishes attempt 1 failed and
// final: the item is set aside.
func (f *fixture) failed(t *testing.T, key string) string {
	t.Helper()
	id := f.leased(t, key)
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, Final: true, Keep: time.Hour,
	}))
	return id
}

// TestRequeueFailedItemGetsFreshTries: after a requeue the next lease has
// Try 1 and the attempt after the last one.
func TestRequeueFailedItemGetsFreshTries(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.failed(t, "k1")
	f.clock.t = f.clock.t.Add(time.Second)
	require.NoError(t, f.s.Requeue(ctx, testRef, id))

	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Equal(t, []string{k.Ready(f.clock.t, false, id, 3)}, f.keys("ready/"))
	require.Empty(t, f.keys("failed/"))
	e := f.lastEvent(t, id)
	require.Equal(t, queue.EventRequeued, e.Kind)
	require.Equal(t, 3, e.Seq)

	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)
	require.Equal(t, 2, got[0].Attempt)
	require.Equal(t, 1, got[0].Try)
}

func TestRequeueOfDoneItemRefused(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, Keep: time.Hour}))
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, id), queue.ErrWrongState)
	require.Equal(t, queue.StateDone, f.state(t, id))
}

func TestRequeueOfWaitingRunningOrUnknownRefused(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k2")
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, id), queue.ErrWrongState)
	f.push(t, item("k1"))
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, queue.ItemID("k1")), queue.ErrWrongState)
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, queue.ItemID("nope")), queue.ErrNoItem)
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, "bad"), queue.ErrNoItem)
}

func TestRequeueOfDroppedItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	f.clock.t = f.clock.t.Add(time.Second)
	require.NoError(t, f.s.Requeue(ctx, testRef, id))
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Equal(t, []string{k.Ready(f.clock.t, false, id, 2)}, f.keys("ready/"))
	require.Empty(t, f.keys("dropped/"))
	got, _ := f.lease(t, 10, 10)
	require.Equal(t, []string{id}, ids(got))
	require.Equal(t, 1, got[0].Attempt)
}

// TestRequeueRepeatCompletesIndex: the requeued event is written, its
// ready entry is not: the call says the event is recorded; its repeat adds
// the entry, deletes the failed one, and answers nil; a further repeat is
// nil too.
func TestRequeueRepeatCompletesIndex(t *testing.T) {
	f, h := newHookedFixture(t)
	ctx := context.Background()
	k := testKeys()
	id := f.failed(t, "k1")
	h.before = func(key string) {
		if strings.HasPrefix(key, k.ReadyDir()) {
			h.before = nil
			f.mem.FailNext(objstore.OpPut, 1, errors.New("test: down"))
		}
	}
	err := f.s.Requeue(ctx, testRef, id)
	require.ErrorContains(t, err, "recorded")
	require.Equal(t, queue.StateWaiting, f.state(t, id))
	require.Len(t, f.keys("failed/"), 1)
	require.Empty(t, f.keys("ready/"))

	require.NoError(t, f.s.Requeue(ctx, testRef, id))
	require.Len(t, f.keys("ready/"), 1)
	require.Empty(t, f.keys("failed/"))
	require.NoError(t, f.s.Requeue(ctx, testRef, id))
	require.Len(t, mustGet(t, f, id).Events, 3)
}

func TestDropWaitingItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	f.clock.t = f.clock.t.Add(time.Second)
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	require.Equal(t, queue.StateDropped, f.state(t, id))
	require.Equal(t, []string{k.Final(queue.StateDropped, f.clock.t.Add(time.Hour), id, 1)}, f.keys("dropped/"))
	require.Empty(t, f.keys("ready/"))
	e := f.lastEvent(t, id)
	require.Equal(t, queue.EventDropped, e.Kind)
	require.True(t, e.DeleteAfter.Equal(f.clock.t.Add(time.Hour)))

	got, _ := f.lease(t, 10, 10)
	require.Empty(t, got)
	// A repeat is nil and writes nothing.
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	require.Len(t, mustGet(t, f, id).Events, 1)
}

func TestDropFailedAndDoneItems(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	failed := f.failed(t, "k1")
	done := f.leased(t, "k2")
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: done, Life: testKeys().Life(done), Attempt: 1, Outcome: queue.OutcomeSucceeded, Keep: time.Hour}))
	require.NoError(t, f.s.Drop(ctx, testRef, failed, time.Hour))
	require.NoError(t, f.s.Drop(ctx, testRef, done, time.Hour))
	require.Empty(t, f.keys("failed/"))
	require.Empty(t, f.keys("done/"))
	require.Len(t, f.keys("dropped/"), 2)
}

func TestDropRetryingItem(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, RetryAfter: time.Minute}))
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	require.Empty(t, f.keys("ready/"))
	require.Len(t, f.keys("dropped/"), 1)
}

func TestDropRunningItemRefused(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	require.ErrorIs(t, f.s.Drop(ctx, testRef, id, time.Hour), queue.ErrWrongState)
	require.Equal(t, queue.StateRunning, f.state(t, id))
	require.ErrorIs(t, f.s.Drop(ctx, testRef, queue.ItemID("nope"), time.Hour), queue.ErrNoItem)
}

// TestDropRepeatCompletesIndex: the dropped event is written, the delete
// of the ready entry fails: the call says the event is recorded; its
// repeat deletes the entry and answers nil.
func TestDropRepeatCompletesIndex(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	f.mem.FailNext(objstore.OpDelete, 1, errors.New("test: down"))
	require.ErrorContains(t, f.s.Drop(ctx, testRef, id, time.Hour), "recorded")
	require.Len(t, f.keys("ready/"), 1)
	require.Len(t, f.keys("dropped/"), 1)
	require.NoError(t, f.s.Drop(ctx, testRef, id, time.Hour))
	require.Empty(t, f.keys("ready/"))
	require.Len(t, f.keys("dropped/"), 1)
}

// TestDropRace: the dropped event's create loses to a lease that started
// the item meanwhile; the reload finds it running.
func TestDropRace(t *testing.T) {
	f, h := newHookedFixture(t)
	ctx := context.Background()
	k := testKeys()
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	h.before = func(key string) {
		if key == k.History(id, 1) {
			h.before = nil
			f.put(t, key, queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
		}
	}
	require.ErrorIs(t, f.s.Drop(ctx, testRef, id, time.Hour), queue.ErrWrongState)
	require.Equal(t, queue.StateRunning, f.state(t, id))
}

func TestPushOfDroppedKeyAnswersExists(t *testing.T) {
	f := newFixture(t)
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	require.NoError(t, f.s.Drop(context.Background(), testRef, id, time.Hour))
	res := f.push(t, item("k1"))
	require.Equal(t, resultExists, res[0].Result)
	require.Equal(t, queue.StateDropped, res[0].State)
	require.Len(t, mustGet(t, f, id).Events, 1)
}

// TestRequeueLosesToAnotherRequeue: another requeue writes its event
// first; the reload finds the wish met and answers nil, with one requeued
// event, and the next lease has Try 1.
func TestRequeueLosesToAnotherRequeue(t *testing.T) {
	f, h := newHookedFixture(t)
	ctx := context.Background()
	k := testKeys()
	id := f.failed(t, "k1")
	h.before = func(key string) {
		if key == k.History(id, 3) {
			h.before = nil
			f.put(t, key, queue.Event{Kind: queue.EventRequeued, At: f.clock.t})
		}
	}
	require.NoError(t, f.s.Requeue(ctx, testRef, id))
	v := mustGet(t, f, id)
	require.Len(t, v.Events, 3)
	require.Equal(t, queue.StateWaiting, v.State)
	require.Empty(t, f.keys("failed/"))
	got, _ := f.lease(t, 10, 10)
	require.Equal(t, []string{id}, ids(got))
	require.Equal(t, 1, got[0].Try)
	require.Equal(t, 2, got[0].Attempt)
}

// TestRequeueLosesTwiceConflicts: two other writers win the next sequence
// number in a row (here, drops that keep the item requeueable); the
// requeue gives up with ErrConflict, writing nothing.
func TestRequeueLosesTwiceConflicts(t *testing.T) {
	f, h := newHookedFixture(t)
	ctx := context.Background()
	k := testKeys()
	id := f.failed(t, "k1")
	keep := f.clock.t.Add(time.Hour)
	h.before = func(key string) {
		for _, seq := range []int{3, 4} {
			if key == k.History(id, seq) {
				f.put(t, key, queue.Event{Kind: queue.EventDropped, At: f.clock.t, DeleteAfter: &keep})
			}
		}
	}
	require.ErrorIs(t, f.s.Requeue(ctx, testRef, id), queue.ErrConflict)
	v := mustGet(t, f, id)
	require.Len(t, v.Events, 4)
	require.Equal(t, queue.StateDropped, v.State)
}

func TestDropNeedsPositiveKeep(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.push(t, item("k1"))
	id := queue.ItemID("k1")
	puts := f.mem.Calls(objstore.OpPut)
	for _, keep := range []time.Duration{0, -time.Second} {
		require.ErrorIs(t, f.s.Drop(ctx, testRef, id, keep), errDropKeep)
	}
	require.Equal(t, puts, f.mem.Calls(objstore.OpPut))
	require.Equal(t, queue.StateWaiting, f.state(t, id))
}
