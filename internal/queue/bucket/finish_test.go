package bucket

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

// leased pushes item key and leases it: attempt 1 in flight.
func (f *fixture) leased(t *testing.T, key string) string {
	t.Helper()
	f.push(t, item(key))
	got, _ := f.lease(t, 100, 100)
	require.Len(t, got, 1)
	return got[0].ID
}

func (f *fixture) lastEvent(t *testing.T, id string) queue.Event {
	t.Helper()
	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	require.NotEmpty(t, v.Events)
	return v.Events[len(v.Events)-1]
}

func TestFinishRetry(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := f.leased(t, "k1")
	f.clock.t = f.clock.t.Add(5 * time.Second)
	retryAt := f.clock.t.Add(time.Minute)

	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, Message: "boom", RetryAfter: time.Minute,
	}))
	require.Equal(t, queue.StateRetrying, f.state(t, id))
	require.Equal(t, []string{k.Ready(retryAt, true, id, 2)}, f.keys("ready/"))
	require.Empty(t, f.keys("running/"))

	e := f.lastEvent(t, id)
	require.Equal(t, 2, e.Seq)
	require.Equal(t, queue.EventEnded, e.Kind)
	require.Equal(t, 1, e.Attempt)
	require.Equal(t, 1, e.Try)
	require.Equal(t, "q-"+id+"-1", e.Run)
	require.Equal(t, queue.OutcomeFailed, e.Outcome)
	require.Equal(t, "boom", e.Message)
	require.True(t, e.At.Equal(f.clock.t))
	require.True(t, e.RetryAt.Equal(retryAt))
	require.Nil(t, e.DeleteAfter)
}

func TestFinishDone(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := f.leased(t, "k1")
	keep := f.clock.t.Add(time.Hour)
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour,
	}))
	require.Equal(t, queue.StateDone, f.state(t, id))
	require.Equal(t, []string{k.Final(queue.StateDone, keep, id, 2)}, f.keys("done/"))
	require.Empty(t, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
	e := f.lastEvent(t, id)
	require.Nil(t, e.RetryAt)
	require.True(t, e.DeleteAfter.Equal(keep))
}

// TestFinishSucceededIsFinal: a success never retries, whatever Final says.
func TestFinishSucceededIsFinal(t *testing.T) {
	f := newFixture(t)
	id := f.leased(t, "k1")
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, RetryAfter: time.Minute, Keep: time.Hour,
	}))
	require.Equal(t, queue.StateDone, f.state(t, id))
}

func TestFinishFailedFinal(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := f.leased(t, "k1")
	f.clock.t = f.clock.t.Add(time.Second)
	keep := f.clock.t.Add(24 * time.Hour)
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeTimeout, Final: true, Keep: 24 * time.Hour, RetryAfter: time.Minute,
	}))
	require.Equal(t, queue.StateFailed, f.state(t, id))
	require.Equal(t, []string{k.Final(queue.StateFailed, keep, id, 2)}, f.keys("failed/"))
	require.Empty(t, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
}

func TestFinishTruncatesMessage(t *testing.T) {
	f := newFixture(t)
	id := f.leased(t, "k1")
	msg := strings.Repeat("é", queue.MaxMessageBytes)
	require.NoError(t, f.s.Finish(context.Background(), testRef, queue.Finish{
		ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, Message: msg, Final: true,
	}))
	require.Equal(t, queue.Truncate(msg), f.lastEvent(t, id).Message)
}

func TestFinishIsIdempotent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	fin := queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, RetryAfter: time.Minute}
	require.NoError(t, f.s.Finish(ctx, testRef, fin))
	f.clock.t = f.clock.t.Add(time.Second)
	require.NoError(t, f.s.Finish(ctx, testRef, fin))
	fin.Outcome, fin.Final = queue.OutcomeSucceeded, true // a repeat says what it likes: the first answer stands
	require.NoError(t, f.s.Finish(ctx, testRef, fin))

	v, err := f.s.Get(ctx, testRef, id)
	require.NoError(t, err)
	require.Len(t, v.Events, 2)
	require.Equal(t, queue.StateRetrying, v.State)
	require.Len(t, f.keys("ready/"), 1)
	require.Empty(t, f.keys("running/"))
}

// TestFinishRepeatRepairsIndex: a Finish whose index work failed, repeated,
// completes it.
func TestFinishRepeatRepairsIndex(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.leased(t, "k1")
	retryAt := f.clock.t.Add(time.Minute)
	// The event alone, as a Finish that died after it.
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: f.clock.t, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, RetryAt: &retryAt})

	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, RetryAfter: time.Minute}))
	require.Equal(t, []string{k.Ready(retryAt, true, id, 2)}, f.keys("ready/"))
	require.Empty(t, f.keys("running/"))
}

func TestFinishOfAnotherAttemptConflicts(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	err := f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 2, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)
	require.Equal(t, queue.StateRunning, f.state(t, id))

	// An attempt that ended and was followed by another.
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed}))
	got, _ := f.lease(t, 1, 1)
	require.Len(t, got, 1)
	err = f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)

	// Never started.
	f.push(t, item("k2"))
	err = f.s.Finish(ctx, testRef, queue.Finish{ID: queue.ItemID("k2"), Life: testKeys().Life(queue.ItemID("k2")), Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrConflict)

	err = f.s.Finish(ctx, testRef, queue.Finish{ID: queue.ItemID("nope"), Life: testKeys().Life(queue.ItemID("nope")), Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrNoItem)
	err = f.s.Finish(ctx, testRef, queue.Finish{ID: "bad", Life: oldLife, Attempt: 1, Outcome: queue.OutcomeFailed})
	require.ErrorIs(t, err, queue.ErrNoItem)
}

// finishFailingEntry finishes attempt 1 of id with a retry due in a minute
// while the put of its ready/ entry fails: Finish says so, the event stays.
func finishFailingEntry(t *testing.T, f *fixture, h *hooked, id string) queue.Finish {
	t.Helper()
	k := testKeys()
	h.before = func(key string) {
		if strings.HasPrefix(key, k.ReadyDir()) {
			h.before = nil
			f.mem.FailNext(objstore.OpPut, 1, errors.New("test: down"))
		}
	}
	fin := queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, RetryAfter: time.Minute}
	err := f.s.Finish(context.Background(), testRef, fin)
	require.Error(t, err)
	require.Contains(t, err.Error(), "recorded")
	require.Equal(t, queue.StateRetrying, f.state(t, id))
	require.Empty(t, f.keys("ready/"))
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	return fin
}

// TestFinishDiedBeforeIndex: the ended event is written, its ready entry is
// not: Finish returns an error, and its repeat completes the index.
func TestFinishDiedBeforeIndex(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	id := f.leased(t, "k1")
	retryAt := f.clock.t.Add(time.Minute)
	fin := finishFailingEntry(t, f, h, id)

	f.clock.t = f.clock.t.Add(time.Second)
	require.NoError(t, f.s.Finish(context.Background(), testRef, fin))
	require.Equal(t, []string{k.Ready(retryAt, true, id, 2)}, f.keys("ready/"))
	require.Empty(t, f.keys("running/"))
	require.Len(t, mustGet(t, f, id).Events, 2)
}

// TestFinishDiedBeforeIndexNeverRepeated: no repeat follows; Running meets
// the stale running entry, adds the retry's ready entry and deletes the
// running one; a lease after the retry time starts attempt 2.
func TestFinishDiedBeforeIndexNeverRepeated(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	id := f.leased(t, "k1")
	retryAt := f.clock.t.Add(time.Minute)
	finishFailingEntry(t, f, h, id)

	require.Empty(t, runningAll(t, f.s, 10))
	require.Equal(t, []string{k.Ready(retryAt, true, id, 2)}, f.keys("ready/"))
	require.Empty(t, f.keys("running/"))

	f.clock.t = retryAt
	got, running := f.lease(t, 1, 1)
	require.Equal(t, []string{id}, ids(got))
	require.Equal(t, 2, got[0].Attempt)
	require.Equal(t, 1, running)
	require.Equal(t, []string{k.Running(id, 2)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
}

func mustGet(t *testing.T, f *fixture, id string) queue.View {
	t.Helper()
	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	return v
}

// TestFinishDiedBeforeDelete: the ended event and the new entry are
// written, running/<id>-1 is not deleted: Finish returns an error, and its
// repeat deletes the entry.
func TestFinishDiedBeforeDelete(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := f.leased(t, "k1")
	fin := queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour}
	f.mem.FailNext(objstore.OpDelete, 1, errors.New("test: down"))
	require.Error(t, f.s.Finish(ctx, testRef, fin))
	require.Equal(t, queue.StateDone, f.state(t, id))
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.Len(t, f.keys("done/"), 1)

	require.NoError(t, f.s.Finish(ctx, testRef, fin))
	require.Empty(t, f.keys("running/"))
	require.Len(t, f.keys("done/"), 1)
	require.Len(t, mustGet(t, f, id).Events, 2)
}

// TestFinishRepeatFailsUntilIndexDone: a repeat answers nil only once the
// index work succeeded.
func TestFinishRepeatFailsUntilIndexDone(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	fin := queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, Final: true, Keep: time.Hour}
	f.mem.FailNext(objstore.OpDelete, 2, errors.New("test: down"))
	require.Error(t, f.s.Finish(ctx, testRef, fin))
	require.Error(t, f.s.Finish(ctx, testRef, fin))
	require.NoError(t, f.s.Finish(ctx, testRef, fin))
	require.Empty(t, f.keys("running/"))
}

func TestFinishRefusesUnknownOutcome(t *testing.T) {
	f := newFixture(t)
	id := f.leased(t, "k1")
	puts := f.mem.Calls(objstore.OpPut)
	for _, o := range []queue.Outcome{"", "exploded"} {
		err := f.s.Finish(context.Background(), testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: o, Final: true})
		require.Error(t, err)
		require.NotErrorIs(t, err, queue.ErrConflict)
	}
	require.Equal(t, puts, f.mem.Calls(objstore.OpPut))
	require.Equal(t, queue.StateRunning, f.state(t, id))
}

// TestFinishRequiresALife: an empty or malformed life is an error before
// anything is read or written.
func TestFinishRequiresALife(t *testing.T) {
	f := newFixture(t)
	id := f.leased(t, "k1")
	life1 := testKeys().Life(id) + "0"
	gets, lists, puts := f.mem.Calls(objstore.OpGet), f.mem.Calls(objstore.OpList), f.mem.Calls(objstore.OpPut)
	for _, life := range []string{"", "nope", life1} {
		err := f.s.Finish(context.Background(), testRef, queue.Finish{ID: id, Life: life, Attempt: 1, Outcome: queue.OutcomeSucceeded, Final: true, Keep: time.Hour})
		require.Error(t, err, "life %q", life)
		require.NotErrorIs(t, err, queue.ErrConflict)
		require.NotErrorIs(t, err, queue.ErrNoItem)
	}
	require.Equal(t, gets, f.mem.Calls(objstore.OpGet))
	require.Equal(t, lists, f.mem.Calls(objstore.OpList))
	require.Equal(t, puts, f.mem.Calls(objstore.OpPut))
	require.Equal(t, queue.StateRunning, f.state(t, id))
}

// TestFinishEventLandedButErrored: the store wrote the event and reported
// an error; the caller's repeat answers nil and completes the index.
func TestFinishEventLandedButErrored(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := f.leased(t, "k1")
	fin := queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, Final: true, Keep: time.Hour}
	f.mem.PutSucceedsButReportsError(1)
	require.Error(t, f.s.Finish(ctx, testRef, fin))
	require.Equal(t, queue.StateFailed, f.state(t, id))
	require.NoError(t, f.s.Finish(ctx, testRef, fin))
	require.Len(t, f.keys("failed/"), 1)
	require.Empty(t, f.keys("running/"))
}

// TestFinishRace: two finishes of one attempt at once both answer nil and
// write one ended event.
func TestFinishRace(t *testing.T) {
	for range 30 {
		f := newFixture(t)
		f.s.o.Logf = func(string, ...any) {}
		ctx := context.Background()
		id := f.leased(t, "k1")
		life := testKeys().Life(id)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, o := range []queue.Outcome{queue.OutcomeSucceeded, queue.OutcomeFailed} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: life, Attempt: 1, Outcome: o, Final: true, Keep: time.Hour})
			}()
		}
		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		v, err := f.s.Get(ctx, testRef, id)
		require.NoError(t, err)
		require.Len(t, v.Events, 2)
		require.Empty(t, f.keys("running/"))
		require.Len(t, append(f.keys("done/"), f.keys("failed/")...), 1)
	}
}
