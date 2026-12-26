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

var testRef = queue.Ref{Namespace: "ns", UID: "uid-1", Name: "q"}

const testPrefix = "runnel"

func testQKeys() queue.Keys {
	return queue.Keys{Prefix: testPrefix, Namespace: testRef.Namespace, QueueUID: testRef.UID}
}

// testMem is the Mem of the fixture made last: lifeKeys reads the lives
// of items from it. The tests that use fixtures do not run in parallel.
var testMem *objstore.Mem

// testLives remembers the life lifeKeys last found of each item, so that
// keys can be named after the item is deleted.
var testLives = map[string]string{}

// testKeys is the keys of the test queue, in the form the tests were
// written for: the life of an item is the one items/<id> holds in the
// fixture's store, or testLife(id) when there is none.
func testKeys() lifeKeys { return lifeKeys{testQKeys()} }

// testLife is the life of an item a test stores by hand.
func testLife(id string) string { return id[:16] }

type lifeKeys struct{ queue.Keys }

func (k lifeKeys) Life(id string) string {
	if testMem != nil {
		if b, _, err := testMem.Get(context.Background(), k.Item(id)); err == nil {
			var it queue.Item
			if json.Unmarshal(b, &it) == nil && it.Life != "" {
				testLives[id] = it.Life
				return it.Life
			}
		}
	}
	if life, ok := testLives[id]; ok {
		return life
	}
	if testMem != nil {
		// Gone: the life a marker or a history names.
		for _, dir := range []string{k.ExpiringDir(id), k.HistoryRoot(id)} {
			for _, key := range testMem.Keys(dir) {
				if life, _, ok := strings.Cut(strings.TrimPrefix(key, dir), "/"); ok || queue.ValidLife(life) {
					return life
				}
			}
		}
	}
	return testLife(id)
}
func (k lifeKeys) Ready(at time.Time, retry bool, id string, seq int) string {
	return k.Keys.Ready(at, retry, id, k.Life(id), seq)
}
func (k lifeKeys) Running(id string, attempt int) string {
	return k.Keys.Running(id, k.Life(id), attempt)
}
func (k lifeKeys) Final(st queue.State, at time.Time, id string, seq int) string {
	return k.Keys.Final(st, at, id, k.Life(id), seq)
}
func (k lifeKeys) History(id string, seq int) string { return k.Keys.History(id, k.Life(id), seq) }
func (k lifeKeys) HistoryDir(id string) string       { return k.Keys.HistoryDir(id, k.Life(id)) }
func (k lifeKeys) Expiring(id string) string         { return k.Keys.Expiring(id, k.Life(id)) }
func (k lifeKeys) ParseReady(key string) (time.Time, bool, string, int, bool) {
	at, retry, id, _, seq, ok := k.Keys.ParseReady(key)
	return at, retry, id, seq, ok
}

// clock is a settable time source.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

// hooked is a Mem whose puts first call before with the key, so that a test
// can arm a fault for one put in particular.
type hooked struct {
	*objstore.Mem
	before func(key string)
	after  func(key string, err error) // called with each put's answer; must be safe for concurrent use
}

func (h *hooked) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if h.before != nil {
		h.before(key)
	}
	err := h.Mem.PutIfAbsent(ctx, key, data, crc)
	if h.after != nil {
		h.after(key, err)
	}
	return err
}

type fixture struct {
	mem   *objstore.Mem
	store objstore.Store
	clock *clock
	s     *Store
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{mem: objstore.NewMem(), clock: &clock{t: time.UnixMilli(1764200000000).UTC()}}
	testMem = f.mem
	testLives = map[string]string{}
	f.store = f.mem
	f.s = mustNew(t, f.store, testPrefix, Options{Now: f.clock.now, Logf: t.Logf})
	return f
}

// newHookedFixture is newFixture over a hooked Mem.
func newHookedFixture(t *testing.T) (*fixture, *hooked) {
	t.Helper()
	f := newFixture(t)
	h := &hooked{Mem: f.mem}
	f.store = h
	f.s = mustNew(t, h, testPrefix, Options{Now: f.clock.now, Logf: t.Logf})
	return f, h
}

func (f *fixture) keys(dir string) []string { return f.mem.Keys(testKeys().Root() + dir) }

func (f *fixture) put(t *testing.T, key string, v any) {
	t.Helper()
	if it, ok := v.(queue.Item); ok && it.Life == "" {
		it.Life = testLife(it.ID)
		v = it
	}
	b, err := json.Marshal(v)
	require.NoError(t, err)
	require.NoError(t, f.mem.PutIfAbsent(context.Background(), key, b, wire.CRC32C(b)))
}

func (f *fixture) push(t *testing.T, items ...queue.PushItem) []queue.PushResult {
	t.Helper()
	res, err := f.s.Push(context.Background(), testRef, items)
	require.NoError(t, err)
	require.Len(t, res, len(items))
	return res
}

func item(key string) queue.PushItem {
	return queue.PushItem{Key: key, Params: json.RawMessage(`{"a":1}`)}
}

func TestPushCreatesItemAndReadyEntry(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	res := f.push(t, item("k1"))
	id := queue.ItemID("k1")
	require.Equal(t, queue.PushResult{ID: id, Result: "created"}, res[0])

	require.Equal(t, []string{k.Item(id)}, f.keys("items/"))
	require.Equal(t, []string{k.Ready(f.clock.t, false, id, 0)}, f.keys("ready/"))

	b, _, err := f.mem.Get(context.Background(), k.Item(id))
	require.NoError(t, err)
	var got queue.Item
	require.NoError(t, json.Unmarshal(b, &got))
	require.Equal(t, id, got.ID)
	require.Equal(t, "k1", got.Key)
	require.JSONEq(t, `{"a":1}`, string(got.Params))
	require.True(t, got.PushedAt.Equal(f.clock.t))
}

func TestPushSameKeyTwice(t *testing.T) {
	f := newFixture(t)
	f.push(t, item("k1"))
	f.clock.t = f.clock.t.Add(time.Minute)
	res := f.push(t, item("k1"))
	require.Equal(t, queue.PushResult{ID: queue.ItemID("k1"), Result: "exists", State: queue.StateWaiting}, res[0])
	require.Len(t, f.keys("items/"), 1)
	require.Len(t, f.keys("ready/"), 1)
}

func TestPushWithoutKeyTwiceMakesTwoItems(t *testing.T) {
	f := newFixture(t)
	res := f.push(t, item(""), item(""))
	require.Equal(t, "created", res[0].Result)
	require.Equal(t, "created", res[1].Result)
	require.NotEqual(t, res[0].ID, res[1].ID)
	require.NotEqual(t, queue.ItemID(""), res[0].ID)
	require.True(t, queue.ValidID(res[0].ID))
	require.Len(t, f.keys("items/"), 2)
	require.Len(t, f.keys("ready/"), 2)
}

func TestPushKeepsOrderAndRefusesInvalid(t *testing.T) {
	f := newFixture(t)
	items := []queue.PushItem{item("a"), {Key: "b", Params: json.RawMessage(`[1]`)}, item("c")}
	res := f.push(t, items...)
	require.Equal(t, queue.ItemID("a"), res[0].ID)
	require.Equal(t, "created", res[0].Result)
	require.Equal(t, queue.ItemID("b"), res[1].ID)
	require.Equal(t, "error", res[1].Result)
	require.Contains(t, res[1].Error, "not a JSON object")
	require.Equal(t, queue.ItemID("c"), res[2].ID)
	require.Equal(t, "created", res[2].Result)
	require.Len(t, f.keys("items/"), 2)
}

func TestPushManyAtOnce(t *testing.T) {
	f := newFixture(t)
	var items []queue.PushItem
	for i := range 100 {
		items = append(items, item(strings.Repeat("x", i+1)))
	}
	res := f.push(t, items...)
	for i, r := range res {
		require.Equal(t, queue.ItemID(items[i].Key), r.ID)
		require.Equal(t, "created", r.Result)
	}
	require.Len(t, f.keys("ready/"), 100)
}

func TestPushRepairsMissingReadyEntry(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	h.before = func(key string) {
		if strings.HasPrefix(key, k.ReadyDir()) {
			h.before = nil
			f.mem.FailNext(objstore.OpPut, 1, errors.New("test: down"))
		}
	}
	pushedAt := f.clock.t
	res := f.push(t, item("k1"))
	require.Equal(t, "error", res[0].Result)
	require.NotEmpty(t, res[0].Error)
	require.Len(t, f.keys("items/"), 1)
	require.Empty(t, f.keys("ready/"))

	f.clock.t = f.clock.t.Add(time.Hour)
	res = f.push(t, item("k1"))
	require.Equal(t, queue.PushResult{ID: queue.ItemID("k1"), Result: "exists", State: queue.StateWaiting}, res[0])
	require.Equal(t, []string{k.Ready(pushedAt, false, queue.ItemID("k1"), 0)}, f.keys("ready/"))
}

func TestPushLandedButErrored(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	f.mem.PutSucceedsButReportsError(1)
	pushedAt := f.clock.t
	res := f.push(t, item("k1"))
	require.Equal(t, "error", res[0].Result)
	require.Len(t, f.keys("items/"), 1)

	f.clock.t = f.clock.t.Add(time.Hour)
	res = f.push(t, item("k1"))
	require.Equal(t, queue.PushResult{ID: queue.ItemID("k1"), Result: "exists", State: queue.StateWaiting}, res[0])
	require.Equal(t, []string{k.Ready(pushedAt, false, queue.ItemID("k1"), 0)}, f.keys("ready/"))
}

func TestPushIDCollisionIsAnError(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.put(t, k.Item(id), queue.Item{ID: id, Key: "another", Params: json.RawMessage(`{}`), PushedAt: f.clock.t})
	res := f.push(t, item("k1"))
	require.Equal(t, id, res[0].ID)
	require.Equal(t, "error", res[0].Result)
	require.NotEmpty(t, res[0].Error)
	require.Empty(t, f.keys("ready/"), "nothing repaired for another key's item")
}

func TestPushMeetsExpiringMarker(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.put(t, k.Expiring(id), struct{}{})
	res := f.push(t, item("k1"))
	require.Equal(t, queue.PushResult{ID: id, Result: "busy"}, res[0])
	require.Empty(t, f.keys("items/"))
}

func TestPushReportsStateOfExisting(t *testing.T) {
	f := newFixture(t)
	k := testKeys()
	id := queue.ItemID("k1")
	f.push(t, item("k1"))
	f.put(t, k.History(id, 1), queue.Event{Kind: queue.EventStarted, At: f.clock.t, Attempt: 1, Try: 1, Run: "q-" + id + "-1"})
	// The running entry is missing, as after a crash; the push repairs it.
	res := f.push(t, item("k1"))
	require.Equal(t, queue.PushResult{ID: id, Result: "exists", State: queue.StateRunning}, res[0])
	require.Equal(t, []string{k.Running(id, 1)}, f.keys("running/"))
}

func TestPushCancelled(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := f.s.Push(ctx, testRef, []queue.PushItem{item("k1"), item("")})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []queue.PushResult{
		{ID: queue.ItemID("k1"), Result: "error", Error: "queue: push cancelled"},
		{Result: "error", Error: "queue: push cancelled"},
	}, res)
	require.Empty(t, f.keys(""))
}

// TestPushCancelledKeepsCreated: a push whose context ends midway returns
// what it created with the rest answered error.
func TestPushCancelledKeepsCreated(t *testing.T) {
	f, h := newHookedFixture(t)
	k := testKeys()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	puts := 0
	h.before = func(key string) {
		mu.Lock()
		defer mu.Unlock()
		// The third ready/ entry: its put was let through before the
		// cancel (the Mem does not look at the context), so at least that
		// item is created.
		if strings.HasPrefix(key, k.ReadyDir()) {
			if puts++; puts == 3 {
				cancel()
			}
		}
	}
	var items []queue.PushItem
	for i := range 60 {
		items = append(items, item(fmt.Sprintf("k%d", i)))
	}
	res, err := f.s.Push(ctx, testRef, items)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, res, len(items))
	created, cancelled := 0, 0
	for i, r := range res {
		id := queue.ItemID(items[i].Key)
		require.Equal(t, id, r.ID)
		switch r.Result {
		case "created":
			created++
			require.Contains(t, f.keys("items/"), k.Item(id))
			_, _, err := f.mem.Head(context.Background(), k.Ready(f.clock.t, false, id, 0))
			require.NoError(t, err)
		case "error":
			if r.Error == "queue: push cancelled" {
				cancelled++
				require.NotContains(t, f.keys("items/"), k.Item(id))
			}
		default:
			t.Fatalf("result %+v", r)
		}
	}
	// A round whose context ended writes nothing more, so an item created
	// just before the cancel may lack its entry and answer error
	// (unacknowledged); what is checked above holds for each one answered
	// created.
	require.Positive(t, created)
	require.Positive(t, cancelled)
}

// mustNew is New that fails the test on an error.
func mustNew(t *testing.T, s objstore.Store, prefix string, o Options) *Store {
	t.Helper()
	st, err := New(s, prefix, o)
	require.NoError(t, err)
	return st
}

func TestNewRefusesAGapWithinTwiceTheCallBound(t *testing.T) {
	mem := objstore.NewMem()
	_, err := New(mem, testPrefix, Options{ExpireGap: 2 * time.Minute, CallBound: time.Minute})
	require.Error(t, err)
	_, err = New(mem, testPrefix, Options{CallBound: 2 * time.Minute}) // the default gap, 2 min
	require.Error(t, err)
	_, err = New(mem, testPrefix, Options{ExpireGap: 2 * time.Minute, CallBound: 59 * time.Second})
	require.NoError(t, err)
	_, err = New(mem, testPrefix, Options{}) // unknown bound: accepted
	require.NoError(t, err)
}
