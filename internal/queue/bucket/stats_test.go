package bucket

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// newStatsFixture is newFixture with the memo's TTLs given.
func newStatsFixture(t *testing.T, ttl, finishedTTL time.Duration) *fixture {
	t.Helper()
	f := newFixture(t)
	f.s = mustNew(t, f.store, testPrefix, Options{Now: f.clock.now, Logf: t.Logf, StatsTTL: ttl, FinishedTTL: finishedTTL})
	return f
}

func TestStatsCounts(t *testing.T) {
	f := newStatsFixture(t, time.Nanosecond, time.Nanosecond)
	ctx := context.Background()
	for _, key := range []string{"w1", "w2", "x"} {
		f.push(t, item(key))
		f.clock.t = f.clock.t.Add(time.Second)
	}
	got, _ := f.lease(t, 100, 100)
	require.Len(t, got, 3)
	stats, err := f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, queue.Stats{Running: 3}, stats)

	fin := func(key string, o queue.Outcome, final bool) {
		require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{
			ID: queue.ItemID(key), Life: testKeys().Life(queue.ItemID(key)), Attempt: 1, Outcome: o, Final: final, RetryAfter: time.Minute, Keep: time.Hour,
		}))
	}
	fin("w1", queue.OutcomeFailed, false) // retrying, due in a minute
	fin("w2", queue.OutcomeSucceeded, true)
	fin("x", queue.OutcomeFailed, true)

	f.push(t, item("new1"))
	f.clock.t = f.clock.t.Add(time.Second)
	oldest := f.clock.t
	f.push(t, item("new2"))
	f.push(t, item("gone"))
	require.NoError(t, f.s.Drop(ctx, testRef, queue.ItemID("gone"), time.Hour))
	f.push(t, item("new3"))
	got, _ = f.lease(t, 100, 1)
	require.Equal(t, []string{queue.ItemID("new1")}, ids(got))

	stats, err = f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, queue.Stats{
		Waiting: 2, Retrying: 1, Running: 1, Done: 1, Failed: 1, Dropped: 1,
		OldestWaiting: oldest,
	}, stats)
}

// TestStatsOldestWaitingIsFirstWaitEntry: a retry due earlier than every
// waiting item does not count as the oldest waiting.
func TestStatsOldestWaitingIsFirstWaitEntry(t *testing.T) {
	f := newStatsFixture(t, time.Nanosecond, time.Nanosecond)
	ctx := context.Background()
	id := f.leased(t, "r")
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed}))
	f.clock.t = f.clock.t.Add(time.Minute)
	at := f.clock.t
	f.push(t, item("w"))
	got, err := f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Waiting)
	require.Equal(t, int64(1), got.Retrying)
	require.True(t, got.OldestWaiting.Equal(at), "%v != %v", got.OldestWaiting, at)
}

// TestStatsMemo: two calls inside the TTLs make one set of listings; past
// the short TTL only the active counts are listed again, past the long one
// all of them.
func TestStatsMemo(t *testing.T) {
	f := newStatsFixture(t, 0, 0) // the defaults: 10 s and 5 min
	ctx := context.Background()
	f.push(t, item("a"))
	lists := f.mem.Calls(objstore.OpList)
	first, err := f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, int64(1), first.Waiting)
	perCall := f.mem.Calls(objstore.OpList) - lists
	require.Equal(t, 5, perCall)

	f.push(t, item("b"))
	lists += 2 // the push lists the markers of its key before and after creating it
	f.clock.t = f.clock.t.Add(5 * time.Second)
	again, err := f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.Equal(t, lists+perCall, f.mem.Calls(objstore.OpList))

	f.clock.t = f.clock.t.Add(6 * time.Second)
	got, err := f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, int64(2), got.Waiting)
	require.Equal(t, lists+perCall+2, f.mem.Calls(objstore.OpList)) // ready/, running/

	f.clock.t = f.clock.t.Add(5 * time.Minute)
	_, err = f.s.Stats(ctx, testRef)
	require.NoError(t, err)
	require.Equal(t, lists+2*perCall+2, f.mem.Calls(objstore.OpList))

	// Another queue has its own memo.
	other := queue.Ref{Namespace: "ns", UID: "uid-2", Name: "q2"}
	got, err = f.s.Stats(ctx, other)
	require.NoError(t, err)
	require.Equal(t, queue.Stats{}, got)
}

func TestStatsListingError(t *testing.T) {
	f := newStatsFixture(t, time.Nanosecond, time.Nanosecond)
	f.push(t, item("a"))
	f.mem.FailNext(objstore.OpList, 1, errTest)
	_, err := f.s.Stats(context.Background(), testRef)
	require.ErrorIs(t, err, errTest)
	got, err := f.s.Stats(context.Background(), testRef)
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Waiting)
}

var errTest = errors.New("test: down")
