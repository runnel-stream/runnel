package bucket

import (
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
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/wire"
)

func (f *fixture) lease(t *testing.T, maxConcurrent, limit int) ([]queue.Attempt, int) {
	t.Helper()
	got, running, err := f.s.Lease(context.Background(), testRef, maxConcurrent, limit)
	require.NoError(t, err)
	return got, running
}

func (f *fixture) state(t *testing.T, id string) queue.State {
	t.Helper()
	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	return v.State
}

// startedEvents counts the started events of item id's history.
func (f *fixture) startedEvents(t *testing.T, id string) int {
	t.Helper()
	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	n := 0
	for _, e := range v.Events {
		if e.Kind == queue.EventStarted {
			n++
		}
	}
	return n
}

func ids(as []queue.Attempt) []string {
	out := make([]string, len(as))
	for i, a := range as {
		out[i] = a.ID
	}
	return out
}

func runningAll(t *testing.T, s *Store, limit int) []queue.Attempt {
	t.Helper()
	var all []queue.Attempt
	after := ""
	for {
		page, next, err := s.Running(context.Background(), testRef, after, limit)
		require.NoError(t, err)
		require.LessOrEqual(t, len(page), limit)
		all = append(all, page...)
		if next == "" {
			return all
		}
		require.NotEqual(t, after, next)
		after = next
	}
}

func TestLeaseRespectsMaxConcurrent(t *testing.T) {
	f := newFixture(t)
	for i := range 10 {
		f.push(t, item(fmt.Sprintf("k%d", i)))
	}
	got, running := f.lease(t, 3, 100)
	require.Len(t, got, 3)
	require.Equal(t, 3, running)
	require.Len(t, f.keys("running/"), 3)
	require.Len(t, f.keys("ready/"), 7)

	got, running = f.lease(t, 3, 100)
	require.Empty(t, got)
	require.Equal(t, 3, running)
}

func TestLeaseOrderIsPushOrder(t *testing.T) {
	f := newFixture(t)
	var want []string
	for i := range 5 {
		key := fmt.Sprintf("k%d", 4-i) // ids in no particular order
		f.push(t, item(key))
		want = append(want, queue.ItemID(key))
		f.clock.t = f.clock.t.Add(time.Second)
	}
	got, _ := f.lease(t, 10, 2)
	require.Equal(t, want[:2], ids(got))
	got, _ = f.lease(t, 10, 10)
	require.Equal(t, want[2:], ids(got))
}

func TestLeaseNeedsTheQueueName(t *testing.T) {
	f := newFixture(t)
	f.push(t, item("k1"))
	_, _, err := f.s.Lease(context.Background(), queue.Ref{Namespace: testRef.Namespace, UID: testRef.UID}, 1, 1)
	require.Error(t, err)
	require.Equal(t, 0, f.startedEvents(t, queue.ItemID("k1")))
}

func TestLeaseZeroPauses(t *testing.T) {
	f := newFixture(t)
	f.push(t, item("k1"), item("k2"))
	got, running := f.lease(t, 0, 10)
	require.Empty(t, got)
	require.Equal(t, 0, running)
	got, running = f.lease(t, 10, 0)
	require.Empty(t, got)
	require.Equal(t, 0, running)

	got, _ = f.lease(t, 1, 10)
	require.Len(t, got, 1)
	got, running = f.lease(t, 0, 10)
	require.Empty(t, got)
	require.Equal(t, 1, running)
}

func TestLeaseLimitIsCapped(t *testing.T) {
	f := newFixture(t)
	items := make([]queue.PushItem, 150)
	for i := range items {
		items[i] = item(fmt.Sprintf("k%d", i))
	}
	f.push(t, items...)
	got, running := f.lease(t, 1000, 1000)
	require.Len(t, got, 100)
	require.Equal(t, 100, running)
}

// TestLeaseAttemptNumbers pins the numbering: two leases of one item, a
// retry between them, give attempts 1 and 2, tries 1 and 2, and the
// running entries running/<id>-1 then running/<id>-2.
func TestLeaseAttemptNumbers(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	pushedAt := f.clock.t

	f.clock.t = f.clock.t.Add(time.Second)
	got, _ := f.lease(t, 1, 1)
	require.Equal(t, []queue.Attempt{{
		ID: id, Life: k.Life(id), Attempt: 1, Try: 1, Run: "q-" + id + "-1",
		Params: json.RawMessage(`{"a":1}`), PushedAt: pushedAt, StartedAt: f.clock.t,
	}}, got)
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))

	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed}))
	got, _ = f.lease(t, 1, 1)
	require.Len(t, got, 1)
	require.Equal(t, 2, got[0].Attempt)
	require.Equal(t, 2, got[0].Try)
	require.Equal(t, "q-"+id+"-2", got[0].Run)
	require.Equal(t, []string{k.Running(id, 2)}, f.keys("running/"))
}

// TestLeaseAfterRequeue: the attempt keeps rising across a requeue, the
// try starts again.
func TestLeaseAfterRequeue(t *testing.T) {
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
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventRequeued, At: at})
	f.put(t, k.Ready(at, false, id, 3), struct{}{})

	got, _ := f.lease(t, 1, 1)
	require.Len(t, got, 1)
	require.Equal(t, 2, got[0].Attempt)
	require.Equal(t, 1, got[0].Try)
	require.Equal(t, []string{k.Running(id, 2)}, f.keys("running/"))
}

func TestLeaseSkipsNotYetDue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	got, _ := f.lease(t, 5, 5)
	require.Len(t, got, 1)
	require.NoError(t, f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: testKeys().Life(id), Attempt: 1, Outcome: queue.OutcomeFailed, RetryAfter: time.Minute}))
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2")) // due now, before the retry

	got, running := f.lease(t, 5, 5)
	require.Equal(t, []string{queue.ItemID("k2")}, ids(got))
	require.Equal(t, 1, running)
	require.Equal(t, queue.StateRetrying, f.state(t, id))

	f.clock.t = f.clock.t.Add(time.Minute)
	got, running = f.lease(t, 5, 5)
	require.Equal(t, []string{id}, ids(got))
	require.Equal(t, 2, got[0].Attempt)
	require.Equal(t, 2, running)
}

func TestTwoLeasesAtOnceNeverShareAnItem(t *testing.T) {
	const items, iterations = 20, 50
	var lost atomic.Int64 // history creates answered ErrExists: proof of a real race
	for iter := range iterations {
		f, h := newHookedFixture(t)
		f.s.o.Logf = func(string, ...any) {}
		h.after = func(key string, err error) {
			if strings.HasPrefix(key, testKeys().Root()+"history/") && errors.Is(err, objstore.ErrExists) {
				lost.Add(1)
			}
		}
		batch := make([]queue.PushItem, items)
		for i := range batch {
			batch[i] = item(fmt.Sprintf("it%d-k%d", iter, i))
		}
		f.push(t, batch...)

		var (
			wg    sync.WaitGroup
			mu    sync.Mutex
			union []string
			start = make(chan struct{})
		)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for {
					got, _, err := f.s.Lease(context.Background(), testRef, 1000, 3)
					if err != nil {
						t.Error(err)
						return
					}
					if len(got) == 0 {
						return
					}
					mu.Lock()
					union = append(union, ids(got)...)
					mu.Unlock()
				}
			}()
		}
		close(start)
		wg.Wait()

		seen := map[string]bool{}
		for _, id := range union {
			require.False(t, seen[id], "item %s leased twice", id)
			seen[id] = true
		}
		require.Len(t, seen, items)
		for i := range items {
			require.Equal(t, 1, f.startedEvents(t, queue.ItemID(fmt.Sprintf("it%d-k%d", iter, i))))
		}
		require.Len(t, f.keys("running/"), items)
		require.Empty(t, f.keys("ready/"))
	}
	t.Logf("history creates lost: %d", lost.Load())
	require.Positive(t, lost.Load(), "the two leases never met on one item")
}

// TestLeaseDiedAfterEvent: the started event is written, the running entry
// is not. The item is running; the next lease meets its ready entry,
// repairs it, counts it, and does not lease it again.
func TestLeaseDiedAfterEvent(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	h.before = func(key string) {
		if strings.HasPrefix(key, k.RunningDir()) {
			h.before = nil
			f.mem.FailNext(objstore.OpPut, 1, errors.New("test: down"))
		}
	}
	got, running := f.lease(t, 1, 1)
	require.Equal(t, []string{id}, ids(got)) // the started event is ours
	require.Equal(t, 1, running)
	require.Equal(t, queue.StateRunning, f.state(t, id))
	require.Empty(t, f.keys("running/"))
	require.Len(t, f.keys("ready/"), 1)

	got, running = f.lease(t, 1, 1)
	require.Empty(t, got)
	require.Equal(t, 1, running)
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
	require.Equal(t, []string{id}, ids(runningAll(t, f.s, 10)))
	require.Equal(t, 1, f.startedEvents(t, id))
}

// TestLeaseDiedAfterEventIsCountedBeforeOthers: an item whose running
// entry is missing, met in the ready walk, takes its slot before the walk
// leases another item.
func TestLeaseDiedAfterEventIsCountedBeforeOthers(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))

	got, running := f.lease(t, 1, 10)
	require.Empty(t, got)
	require.Equal(t, 1, running)
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
}

func TestLeaseRepairsStaleReadyEntry(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	keep := at.Add(time.Hour)
	// Done, but the push's ready entry was never deleted.
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: at, Attempt: 1, Try: 1, Outcome: queue.OutcomeSucceeded, DeleteAfter: &keep})
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))

	got, running := f.lease(t, 5, 5)
	require.Equal(t, []string{queue.ItemID("k2")}, ids(got))
	require.Equal(t, 1, running)
	require.Equal(t, []string{k.Final(queue.StateDone, keep, id, 2)}, f.keys("done/"))
	require.Empty(t, f.keys("ready/"))
	require.Equal(t, 1, f.startedEvents(t, id))
}

// TestLeaseCountsEachItemOnce: a stale running entry of an earlier attempt
// beside the entry of the attempt in flight counts once, and is removed.
func TestLeaseCountsEachItemOnce(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	retryAt := at
	require.NoError(t, f.mem.Delete(ctx, k.Ready(at, false, id, 0)))
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.put(t, k.Running(id, 1), struct{}{})
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: at, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, RetryAt: &retryAt})
	f.put(t, k.History(id, 3), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 2, Try: 2, Run: "q-" + id + "-2"})
	f.put(t, k.Running(id, 2), struct{}{})
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))

	got, running := f.lease(t, 2, 5)
	require.Equal(t, []string{queue.ItemID("k2")}, ids(got))
	require.Equal(t, 2, running)
	require.ElementsMatch(t, []string{k.Running(id, 2), k.Running(queue.ItemID("k2"), 1)}, f.keys("running/"))
}

// TestSecondAttemptOnlyAfterFirstEnded: a lease never returns an item
// whose last event is started, whatever ready entries it meets.
func TestSecondAttemptOnlyAfterFirstEnded(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	pushedAt := f.clock.t
	got, _ := f.lease(t, 10, 10)
	require.Len(t, got, 1)

	// Entries that look due: the push's entry back, a retry entry of a
	// later event that never was.
	f.put(t, k.Ready(pushedAt, false, id, 0), struct{}{})
	f.put(t, k.Ready(pushedAt, true, id, 7), struct{}{})
	for range 3 {
		f.clock.t = f.clock.t.Add(time.Hour)
		got, running := f.lease(t, 10, 10)
		require.Empty(t, got)
		require.Equal(t, 1, running)
	}
	require.Equal(t, 1, f.startedEvents(t, id))
	require.Empty(t, f.keys("ready/"))

	// Finish and Lease at once, many times: never a started event while
	// the previous one has not ended.
	for range 30 {
		attempt := got0(t, f, id)
		life := testKeys().Life(id)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = f.s.Finish(ctx, testRef, queue.Finish{ID: id, Life: life, Attempt: attempt, Outcome: queue.OutcomeFailed})
		}()
		go func() {
			defer wg.Done()
			_, _, _ = f.s.Lease(ctx, testRef, 10, 10)
		}()
		wg.Wait()
		f.lease(t, 10, 10)
		v, err := f.s.Get(ctx, testRef, id)
		require.NoError(t, err)
		require.Equal(t, queue.StateRunning, v.State)
		last := ""
		for _, e := range v.Events {
			require.False(t, last == queue.EventStarted && e.Kind == queue.EventStarted, "two started events in a row")
			last = e.Kind
		}
	}
}

// got0 is the attempt in flight of item id.
func got0(t *testing.T, f *fixture, id string) int {
	t.Helper()
	v, err := f.s.Get(context.Background(), testRef, id)
	require.NoError(t, err)
	require.Equal(t, queue.StateRunning, v.State)
	return v.Attempt
}

func TestRunningListsAttemptsWithParams(t *testing.T) {
	f := newFixture(t)
	pushedAt := f.clock.t
	for i := range 3 {
		f.push(t, queue.PushItem{Key: fmt.Sprintf("k%d", i), Params: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))})
	}
	f.clock.t = f.clock.t.Add(time.Second)
	leased, _ := f.lease(t, 10, 10)
	require.Len(t, leased, 3)

	page, next, err := f.s.Running(context.Background(), testRef, "", 2)
	require.NoError(t, err)
	require.Len(t, page, 2)
	require.NotEmpty(t, next)

	all := runningAll(t, f.s, 2)
	require.Len(t, all, 3)
	byID := map[string]queue.Attempt{}
	for _, a := range leased {
		byID[a.ID] = a
	}
	for _, a := range all {
		want, ok := byID[a.ID]
		require.True(t, ok)
		require.Equal(t, want, a)
		require.Equal(t, 1, a.Attempt)
		require.Equal(t, 1, a.Try)
		require.Equal(t, "q-"+a.ID+"-1", a.Run)
		require.True(t, a.PushedAt.Equal(pushedAt))
		require.True(t, a.StartedAt.Equal(f.clock.t))
	}

	_, _, err = f.s.Running(context.Background(), testRef, "", 0)
	require.Error(t, err)
}

func TestRunningRepairsStaleEntry(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	ctx := context.Background()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	at := f.clock.t
	keep := at.Add(time.Hour)
	require.NoError(t, f.mem.Delete(ctx, k.Ready(at, false, id, 0)))
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: at, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	f.put(t, k.Running(id, 1), struct{}{})
	f.put(t, k.History(id, 2), queue.Event{Kind: queue.EventEnded, At: at, Attempt: 1, Try: 1, Outcome: queue.OutcomeFailed, DeleteAfter: &keep})

	require.Empty(t, runningAll(t, f.s, 10))
	require.Empty(t, f.keys("running/"))
	require.Equal(t, []string{k.Final(queue.StateFailed, keep, id, 2)}, f.keys("failed/"))
}

func TestExtendDoesNothing(t *testing.T) {
	f := newFixture(t)
	require.NoError(t, f.s.Extend(context.Background(), testRef, queue.Attempt{ID: queue.ItemID("k1"), Attempt: 1}))
	require.Equal(t, 0, f.mem.Calls(objstore.OpPut))
}

// TestLeaseCostDoesNotGrowWithRunning: the count of the attempts in flight
// is one listing; no running item is read.
func TestLeaseCostDoesNotGrowWithRunning(t *testing.T) {
	f := newFixture(t)
	batch := make([]queue.PushItem, 200)
	for i := range batch {
		batch[i] = item(fmt.Sprintf("k%d", i))
	}
	f.push(t, batch...)
	got, _ := f.lease(t, 200, 100)
	require.Len(t, got, 100)
	got, running := f.lease(t, 200, 100)
	require.Len(t, got, 100)
	require.Equal(t, 200, running)

	calls := func() map[string]int {
		out := map[string]int{}
		for _, op := range []string{objstore.OpPut, objstore.OpGet, objstore.OpHead, objstore.OpList, objstore.OpDelete} {
			out[op] = f.mem.Calls(op)
		}
		return out
	}
	diff := func(before map[string]int) map[string]int {
		out := map[string]int{}
		for op, n := range calls() {
			out[op] = n - before[op]
		}
		return out
	}

	before := calls()
	got, running = f.lease(t, 200, 10)
	require.Empty(t, got)
	require.Equal(t, 200, running)
	require.Equal(t, map[string]int{objstore.OpList: 1, objstore.OpPut: 0, objstore.OpGet: 0, objstore.OpHead: 0, objstore.OpDelete: 0}, diff(before))

	f.push(t, item("one-more"))
	before = calls()
	got, running = f.lease(t, 201, 10)
	require.Len(t, got, 1)
	require.Equal(t, 201, running)
	d := diff(before)
	require.Equal(t, 3, d[objstore.OpGet])  // items/<id> before and after its history (none yet), and after the start
	require.Equal(t, 3, d[objstore.OpList]) // running/, ready/, the item's history
}

// TestLeaseSkipsUnreadableItem: one item whose history cannot be decoded
// does not stop the queue.
func TestLeaseSkipsUnreadableItem(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	bad := queue.ItemID("k1")
	f.push(t, item("k1"))
	require.NoError(t, f.mem.PutIfAbsent(context.Background(), k.History(bad, 1), []byte("not json"), wire.CRC32C([]byte("not json"))))
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))

	got, running := f.lease(t, 10, 10)
	require.Equal(t, []string{queue.ItemID("k2")}, ids(got))
	require.Equal(t, 1, running)
	require.Len(t, f.keys("ready/"), 1) // the bad item's entry stays

	// Running skips an unreadable item with a running entry too.
	f.put(t, k.Running(bad, 1), struct{}{})
	require.Equal(t, []string{queue.ItemID("k2")}, ids(runningAll(t, f.s, 10)))
	// And the lease counts it: its state is unknown.
	_, running = f.lease(t, 10, 10)
	require.Equal(t, 2, running)
}

// TestLeaseCountsALostStart: the started event's create loses (another
// writer acted); the item counts in flight for this call.
func TestLeaseCountsALostStart(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))
	h.before = func(key string) {
		if key == k.History(id, 1) {
			h.before = nil
			f.put(t, key, queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
		}
	}
	got, running := f.lease(t, 1, 10)
	require.Empty(t, got)
	require.Equal(t, 1, running)
	require.Equal(t, queue.StateWaiting, f.state(t, queue.ItemID("k2")))
}

// TestLeaseStartLandedButErrored: the started event is written and the
// store reports an error. The lease does not return the attempt; the item
// is running and never leased again; the next lease's walk repairs its
// ready entry, after which Running returns the attempt.
func TestLeaseStartLandedButErrored(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	f.mem.PutSucceedsButReportsError(1)
	got, _ := f.lease(t, 10, 10)
	require.Empty(t, got)
	require.Equal(t, queue.StateRunning, f.state(t, id))
	require.Empty(t, runningAll(t, f.s, 10)) // no running entry yet

	got, running := f.lease(t, 10, 10)
	require.Empty(t, got)
	require.Equal(t, 1, running)
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
	require.Empty(t, f.keys("ready/"))
	all := runningAll(t, f.s, 10)
	require.Equal(t, []string{id}, ids(all))
	require.Equal(t, "q-"+id+"-1", all[0].Run)
	require.Equal(t, 1, f.startedEvents(t, id))
}

// TestLeaseCountsAFailedStart: the started event's create fails with an
// error that is not ErrExists; the event may have landed, so the item
// counts in flight for this call and no further item is started in its
// slot.
func TestLeaseCountsAFailedStart(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	f.clock.t = f.clock.t.Add(time.Second)
	f.push(t, item("k2"))
	h.before = func(key string) {
		if key == k.History(id, 1) {
			h.before = nil
			f.mem.FailNext(objstore.OpPut, 1, errors.New("test: down"))
		}
	}
	got, running := f.lease(t, 1, 10)
	require.Empty(t, got)
	require.Equal(t, 1, running)
	require.Equal(t, queue.StateWaiting, f.state(t, queue.ItemID("k2")))
}
