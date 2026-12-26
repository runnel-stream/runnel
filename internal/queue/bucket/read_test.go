package bucket

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/wire"
)

func TestGetUnknownItem(t *testing.T) {
	f := newFixture(t)
	_, err := f.s.Get(context.Background(), testRef, queue.ItemID("nope"))
	require.ErrorIs(t, err, queue.ErrNoItem)
}

func TestGetShowsHistory(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	retry := at.Add(time.Minute)
	// Written out of order: Get sorts by sequence number.
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: at.Add(2 * time.Second), Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, Message: "boom", RetryAt: &retry})
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at.Add(time.Second), Attempt: 1, Try: 1, Run: "q-" + id + "-1"})

	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	require.Equal(t, id, v.Item.ID)
	require.Equal(t, "k1", v.Item.Key)
	require.Equal(t, queue.StateRetrying, v.State)
	require.Equal(t, 1, v.Attempt)
	require.Equal(t, 1, v.Try)
	require.Equal(t, "q-"+id+"-1", v.Run)
	require.Equal(t, "boom", v.Message)
	require.Len(t, v.Events, 2)
	require.Equal(t, 1, v.Events[0].Seq)
	require.Equal(t, queue.EventStarted, v.Events[0].Kind)
	require.Equal(t, 2, v.Events[1].Seq)
	require.Equal(t, queue.EventEnded, v.Events[1].Kind)
	require.True(t, v.Events[1].RetryAt.Equal(retry))
}

func TestGetFailsOnStoreError(t *testing.T) {
	f := newFixture(t)
	f.push(t, item("k1"))
	f.mem.FailNext(objstore.OpList, 1, errors.New("test: down"))
	_, err := f.s.Get(context.Background(), testRef, queue.ItemID("k1"))
	require.Error(t, err)
	require.NotErrorIs(t, err, queue.ErrNoItem)
}

// listAll walks every page of state st, limit at a time, and returns the
// ids in order.
func listAll(t *testing.T, s *Store, st queue.State, limit int) (ids []string, pages int) {
	t.Helper()
	after := ""
	for {
		page, next, err := s.List(context.Background(), testRef, st, after, limit)
		require.NoError(t, err)
		require.LessOrEqual(t, len(page), limit)
		pages++
		for _, v := range page {
			require.Equal(t, st, v.State)
			require.Empty(t, v.Events)
			ids = append(ids, v.Item.ID)
		}
		if next == "" {
			return ids, pages
		}
		require.NotEqual(t, after, next)
		after = next
	}
}

func TestListByState(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()

	// Five waiting items pushed a second apart: ready/ keys sort by push
	// time.
	var waiting []string
	for i := range 5 {
		key := fmt.Sprintf("w%d", i)
		f.push(t, item(key))
		waiting = append(waiting, queue.ItemID(key))
		f.clock.t = f.clock.t.Add(time.Second)
	}

	// One retrying item: its ready entry is an r entry at the retry time,
	// earlier than every waiting entry.
	rid := queue.ItemID("r")
	f.push(t, item("r"))
	retryAt := time.UnixMilli(1764100000000)
	f.put(t, k.History(rid, 1), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + rid + "-1"})
	f.put(t, k.History(rid, 2), queue.Event{Kind: queue.EventEnded, At: f.clock.t, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, RetryAt: &retryAt})
	f.put(t, k.Ready(retryAt, true, rid, 2), struct{}{})
	// Its stale w entry from the push is still there, as after a crash.

	// One running item, one done item.
	runID := queue.ItemID("run")
	f.push(t, item("run"))
	f.put(t, k.History(runID, 1), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + runID + "-1"})
	f.put(t, k.Running(runID, 1), struct{}{})

	doneID := queue.ItemID("done")
	f.push(t, item("done"))
	keep := f.clock.t.Add(time.Hour)
	f.put(t, k.History(doneID, 1), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + doneID + "-1"})
	f.put(t, k.History(doneID, 2), queue.Event{Kind: queue.EventEnded, At: f.clock.t, Attempt: 1, Try: 1, Outcome: queue.OutcomeSucceeded, DeleteAfter: &keep})
	f.put(t, k.Final(queue.StateDone, keep, doneID, 2), struct{}{})

	for _, limit := range []int{1, 2, 100} {
		ids, pages := listAll(t, f.s, queue.StateWaiting, limit)
		require.Equal(t, waiting, ids, "limit %d", limit)
		if limit == 2 {
			require.GreaterOrEqual(t, pages, 3)
		}
	}
	// The stale entries met on the way were repaired: each of the three
	// non-waiting items keeps only the entry its state calls for.
	for _, id := range []string{rid, runID, doneID} {
		for _, key := range f.keys("ready/") {
			_, retry, got, _, ok := k.ParseReady(key)
			require.True(t, ok)
			if got == id {
				require.True(t, id == rid && retry, "stale entry %s left", key)
			}
		}
	}

	ids, _ := listAll(t, f.s, queue.StateRetrying, 10)
	require.Equal(t, []string{rid}, ids)
	ids, _ = listAll(t, f.s, queue.StateRunning, 10)
	require.Equal(t, []string{runID}, ids)
	ids, _ = listAll(t, f.s, queue.StateDone, 10)
	require.Equal(t, []string{doneID}, ids)
	ids, _ = listAll(t, f.s, queue.StateFailed, 10)
	require.Empty(t, ids)

	page, _, err := f.s.List(ctx, testRef, queue.StateWaiting, "", 2)
	require.NoError(t, err)
	require.Len(t, page, 2)
	require.Equal(t, "w0", page[0].Item.Key)
	require.JSONEq(t, `{"a":1}`, string(page[0].Item.Params))
	require.True(t, json.Valid(page[1].Item.Params))
}

func TestListRepairsEntryOfWrongState(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	// A running entry for an item whose history says waiting: stale.
	f.put(t, k.Running(id, 1), struct{}{})
	ids, _ := listAll(t, f.s, queue.StateRunning, 10)
	require.Empty(t, ids)
	require.Empty(t, f.keys("running/"))
	ids, _ = listAll(t, f.s, queue.StateWaiting, 10)
	require.Equal(t, []string{id}, ids)
}

func TestListSkipsEntryWithoutItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	f.put(t, k.Ready(f.clock.t, false, queue.ItemID("gone"), 0), struct{}{})
	f.push(t, item("k1"))
	ids, _ := listAll(t, f.s, queue.StateWaiting, 10)
	require.Equal(t, []string{queue.ItemID("k1")}, ids)
}

func TestListRefusesUnknownState(t *testing.T) {
	f := newFixture(t)
	_, _, err := f.s.List(context.Background(), testRef, "bogus", "", 10)
	require.Error(t, err)
}

func TestGetMalformedID(t *testing.T) {
	f := newFixture(t)
	for _, id := range []string{"", "x", "../items/" + queue.ItemID("k"), strings.ToUpper(queue.ItemID("k"))} {
		_, err := f.s.Get(context.Background(), testRef, id)
		require.ErrorIs(t, err, queue.ErrNoItem, "id %q", id)
	}
	require.Zero(t, f.mem.Calls(objstore.OpGet))
}

// TestGetLongHistory: a history longer than a page of the listing.
func TestGetLongHistory(t *testing.T) {
	f := newFixture(t)
	f.mem.SetPageSize(3)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	seq := 0
	for a := 1; a <= 5; a++ {
		retry := f.clock.t.Add(time.Duration(a) * time.Minute)
		seq++
		f.put(t, k.History(id, seq), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: a, Try: a, Run: fmt.Sprintf("q-%s-%d", id, a)})
		seq++
		f.put(t, k.History(id, seq), queue.Event{Kind: queue.EventEnded, At: f.clock.t, Attempt: a, Try: a, Outcome: queue.OutcomeFailed, RetryAt: &retry})
	}
	seq++
	f.put(t, k.History(id, seq), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 6, Try: 6, Run: fmt.Sprintf("q-%s-6", id)})

	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	require.Len(t, v.Events, 11)
	for i, e := range v.Events {
		require.Equal(t, i+1, e.Seq)
	}
	require.Equal(t, queue.StateRunning, v.State)
	require.Equal(t, 6, v.Attempt)
}

// TestListAcrossStorePages: List's pages and the store's listing pages
// fall at different places.
func TestListAcrossStorePages(t *testing.T) {
	f := newFixture(t)
	var want []string
	for i := range 11 {
		key := fmt.Sprintf("k%02d", i)
		f.push(t, item(key))
		want = append(want, queue.ItemID(key))
		f.clock.t = f.clock.t.Add(time.Millisecond)
	}
	f.mem.SetPageSize(2)
	for _, limit := range []int{1, 3, 4, 50} {
		ids, _ := listAll(t, f.s, queue.StateWaiting, limit)
		require.Equal(t, want, ids, "limit %d", limit)
	}
}

// TestListAfterNotAKey: an after token that names no entry continues from
// where it would sort.
func TestListAfterNotAKey(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	f.push(t, item("a"))
	first := f.clock.t
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("b"))

	// Between the two entries: a time of their own, no id.
	after := strings.TrimPrefix(k.Keys.Ready(first.Add(time.Millisecond), false, "", "", 0), k.ReadyDir())
	page, next, err := f.s.List(context.Background(), testRef, queue.StateWaiting, after, 10)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, queue.ItemID("b"), page[0].Item.ID)
	require.Empty(t, next)

	for _, after := range []string{"zzz", "~"} {
		page, next, err = f.s.List(context.Background(), testRef, queue.StateWaiting, after, 10)
		require.NoError(t, err)
		require.Empty(t, page)
		require.Empty(t, next)
	}
	page, _, err = f.s.List(context.Background(), testRef, queue.StateWaiting, "!", 10)
	require.NoError(t, err)
	require.Len(t, page, 2)
}

func TestListSkipsUndecodableItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	bad := queue.ItemID("bad")
	require.NoError(t, f.mem.PutIfAbsent(context.Background(), k.Item(bad), []byte("not json"), wire.CRC32C([]byte("not json"))))
	f.put(t, k.Ready(f.clock.t, false, bad, 0), struct{}{})
	f.push(t, item("k1"))
	ids, _ := listAll(t, f.s, queue.StateWaiting, 10)
	require.Equal(t, []string{queue.ItemID("k1")}, ids)

	// A store error still fails the call.
	f.mem.FailNext(objstore.OpGet, 1, errors.New("test: down"))
	_, _, err := f.s.List(context.Background(), testRef, queue.StateWaiting, "", 10)
	require.Error(t, err)
}

// TestListKeepsRunningEntryOfLaterAttempt replays, by hand, a Finish that
// wrote "ended, retry" and the r entry and died before deleting
// running/<id>-1, then a Lease that started attempt 2: List(running) keeps
// running/<id>-2 and removes running/<id>-1.
func TestListKeepsRunningEntryOfLaterAttempt(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	pushedAt := f.clock.t
	retryAt := pushedAt.Add(time.Minute)
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: pushedAt, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.put(t, k.Running(id, 1), struct{}{})
	require.NoError(t, f.mem.Delete(context.Background(), k.Ready(pushedAt, false, id, 0)))
	// Finish: ended with a retry, the r entry; dies before deleting running/<id>-1.
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: pushedAt, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, RetryAt: &retryAt})
	f.put(t, k.Ready(retryAt, true, id, 2), struct{}{})
	// Lease: attempt 2 started, its running entry, the r entry deleted.
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventStarted, At: retryAt, Attempt: 2, Try: 2, Run: "q-" + id + "-2"})
	f.put(t, k.Running(id, 2), struct{}{})
	require.NoError(t, f.mem.Delete(context.Background(), k.Ready(retryAt, true, id, 2)))

	ids, _ := listAll(t, f.s, queue.StateRunning, 10)
	require.Equal(t, []string{id}, ids)
	require.Equal(t, []string{k.Running(id, 2)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
}

// TestListFinalEntriesOfOneDeleteTime: two final events of one item with
// the same delete time name two entries; a List that meets the older one
// removes it and leaves the newer.
func TestListFinalEntriesOfOneDeleteTime(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	keep := at.Add(time.Hour)
	require.NoError(t, f.mem.Delete(ctx, k.Ready(at, false, id, 0)))

	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: at, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, DeleteAfter: &keep})
	f.put(t, k.Final(queue.StateFailed, keep, id, 2), struct{}{})
	// Requeued, started, failed again with the same delete time; the
	// first failed entry was never deleted.
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventRequeued, At: at})
	f.put(t, k.History(id, 4), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 2, Try: 1, Run: "q-" + id + "-2"})
	f.put(t, k.History(id, 5), queue.Event{Kind: queue.EventEnded, At: at, Attempt: 2, Try: 1, Outcome: queue.OutcomeFailed, DeleteAfter: &keep})
	f.put(t, k.Final(queue.StateFailed, keep, id, 5), struct{}{})

	older, newer := k.Final(queue.StateFailed, keep, id, 2), k.Final(queue.StateFailed, keep, id, 5)
	require.NotEqual(t, older, newer)
	require.Equal(t, []string{older, newer}, f.keys("failed/"))

	ids, _ := listAll(t, f.s, queue.StateFailed, 10)
	require.Equal(t, []string{id}, ids)
	require.Equal(t, []string{newer}, f.keys("failed/"))
}
