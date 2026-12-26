package bucket

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
)

var randomSeeds = flag.Int("seeds", 0, "TestQueueRandom: the number of seeds (0: 300, or 40 with -short)")

// TestQueueRandom drives three coordinators (three Stores over one object
// store) through random pushes, leases, finishes, requeues, drops, reads
// and counts, with store calls failing at random, each coordinator's clock
// skewed by up to randomMaxSkew, and with one actor's step run in the
// middle of another's call (and, rarely, a third's inside that), and
// checks the storage's two
// promises after every step: no acknowledged item is lost, and no item has
// two attempts in flight at once. At the end, faults off, it drives every
// item to rest and checks that each has exactly the index entry its
// history names.
//
// A seed is deterministic: one generator, a fake clock, and no step runs
// beside another (the nested step runs inside the call it interrupts, on
// the same goroutine). A failing seed prints its steps; rerun it alone
// with -run 'TestQueueRandom/seeds/seed=N$'.
func TestQueueRandom(t *testing.T) {
	seeds, steps := 300, 120
	if testing.Short() {
		seeds = 40
	}
	if *randomSeeds > 0 {
		seeds = *randomSeeds
	}
	var tally randomTally
	t.Run("seeds", func(t *testing.T) {
		for seed := range seeds {
			t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
				t.Parallel()
				tally.add(runQueueRandom(t, int64(seed), steps).counts)
			})
		}
	})
	c := tally.c
	t.Logf("over %d seeds: %d attempts leased, %d learned only through Running, %d nested steps (%d two deep), %d faults, %d finishes conflicted, %d requeues, %d drops, %d items expired, %d expiries lost to a requeue or drop, %d requeues or drops met an expiry, %d pushes busy, %d markers removed, %d new lives, %d checks met an item made under a marker, %d such lives taken by a late delete",
		c.seeds, c.leased, c.learned, c.nested, c.nested2, c.faults, c.conflicts, c.requeues, c.drops, c.expired, c.abandoned, c.adminGone, c.busy, c.markers, c.lives, c.waited, c.waitedGone)
	// The floors keep the test from covering nothing silently: a fifth of
	// what 300 seeds made when they were set (the numbers below), scaled
	// to the seeds that ran (-run may keep only some).
	if c.seeds > 0 && !t.Failed() {
		per := func(n int) int { return n * c.seeds / 300 / 5 }
		for _, f := range []struct {
			what       string
			got, floor int
		}{
			{"attempts leased", c.leased, per(5968)},
			{"attempts learned only through Running", c.learned, per(289)},
			{"nested steps", c.nested, per(33186)},
			{"nested steps two deep", c.nested2, per(5790)},
			{"finishes conflicted", c.conflicts, per(276)},
			{"requeues", c.requeues, per(815)},
			{"drops", c.drops, per(1274)},
			{"items expired", c.expired, per(831)},
			{"expiries lost to a requeue or drop", c.abandoned, per(90)},
			{"requeues or drops that met an expiry", c.adminGone, per(220)},
			{"pushes busy", c.busy, per(1569)},
			{"markers removed", c.markers, per(370)},
			{"new lives", c.lives, per(146)},
		} {
			if f.got < f.floor {
				t.Errorf("%s: %d, fewer than the floor %d", f.what, f.got, f.floor)
			}
		}
	}
}

// randomCounts counts what the seeds exercised.
type randomCounts struct {
	seeds, leased, learned, nested, nested2, faults, conflicts, requeues, drops int
	expired, abandoned, adminGone, busy, markers, lives                         int
	// waited counts the checks that found an item made under the marker
	// of another life; waitedGone the lives of such items a late delete
	// of the old life took.
	waited, waitedGone int
}

type randomTally struct {
	mu sync.Mutex
	c  randomCounts
}

func (t *randomTally) add(c randomCounts) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.c.seeds++
	t.c.leased += c.leased
	t.c.learned += c.learned
	t.c.nested += c.nested
	t.c.nested2 += c.nested2
	t.c.faults += c.faults
	t.c.conflicts += c.conflicts
	t.c.requeues += c.requeues
	t.c.drops += c.drops
	t.c.expired += c.expired
	t.c.abandoned += c.abandoned
	t.c.adminGone += c.adminGone
	t.c.busy += c.busy
	t.c.markers += c.markers
	t.c.lives += c.lives
	t.c.waited += c.waited
	t.c.waitedGone += c.waitedGone
}

var (
	errInjected = errors.New("injected store failure")
)

// randomPool is the keys the random test pushes.
var randomPool = func() []string {
	keys := make([]string, 12)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}
	return keys
}()

// randomKeeps are the keeps of final items: short ones often, so that
// expiries happen.
var randomKeeps = []time.Duration{time.Second, 3 * time.Second, 8 * time.Second, 20 * time.Second, time.Hour}

const (
	randomMaxAttempts = 3
	// randomGap is the stores' ExpireGap.
	randomGap = 10 * time.Second
	// randomOrphanAge is the sweepers' OrphanAge.
	randomOrphanAge = 6 * time.Second // more than randomGap/2 (NewSweeper's bound)
	// randomMaxSkew bounds how far a coordinator's clock is off the
	// shared one; two coordinators differ by twice as much at most.
	randomMaxSkew = 2 * time.Second
)

// att names one attempt of one life of one item.
type att struct {
	id, life string
	n        int
}

func (a att) String() string { return fmt.Sprintf("%s/%s#%d", short(a.id), a.life[:4], a.n) }

// lk names one life of one item, as the model keys it.
func lk(id, life string) string { return id + "/" + life }

func short(id string) string { return id[:6] }

// randomActor is one coordinator of the random test, with the attempts it
// holds: those a Lease handed it, and those it learned through Running
// that nobody held.
type randomActor struct {
	n    int
	s    *Store
	w    *Sweeper
	held map[att]queue.Attempt
}

// randomRun is the state of one seed.
type randomRun struct {
	seed int64
	rng  *rand.Rand
	// lifeRng names the lives the stores create.
	lifeRng *rand.Rand
	mem     *objstore.Mem
	clock   *clock
	truth   *Store // fault-free, over mem itself: reads only
	keys    queue.Keys
	actors  []*randomActor

	faults bool  // store calls fail at random
	nest   bool  // a call may run another actor's step first
	stack  []int // the actors whose steps run, outermost first
	// sweeping counts the Expire calls running; a step nested in one is
	// often a requeue or drop of a final item.
	sweeping int
	depth    int // 1 inside a nested step, 2 inside a nested one's
	step     int

	acked map[string]string // id -> key, of the pushes answered created or exists
	// ackedLife is the life of the item those pushes answered for.
	ackedLife map[string]string
	// lastLife is the life of each item the checks last found.
	lastLife map[string]string
	// live holds the ids an acknowledged change left not final (a push
	// answered created, or exists in a state not final, a requeue answered
	// nil), with the sequence number as of which it holds (the requeued
	// event's, 0 for a created item, the latest known when a push that
	// answered exists began); a final event of a later number ends it.
	// Such an item may not disappear.
	live map[string]int
	// shadow is every history event written in the item's current life,
	// recorded as the store took it: what the checks may not see, written
	// and deleted between two of them.
	shadow map[string]map[int]queue.Event
	// prev is every item as the last check found it.
	prev map[string]queue.View
	// gone holds the ids a check found gone and no check found again,
	// with the clock then (the item was deleted in that step).
	gone map[string]time.Time
	// markers holds the markers the last check found.
	markers map[string]bool
	known   map[att]string // the attempts handed out or learned, -> by whom
	leased  map[att]string // the attempts a Lease handed out, -> to whom

	trace  []string
	err    error // the first failure; the run stops at it
	counts randomCounts
}

func (r *randomRun) logf(format string, args ...any) {
	r.trace = append(r.trace, strings.Repeat("    ", r.depth)+fmt.Sprintf(format, args...))
}

func (r *randomRun) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
		r.logf("FAIL: %v", r.err)
	}
}

// randomStore is the object store of the random test: Mem, with faults
// armed on it (FailNext, PutSucceedsButReportsError) at random before a
// call and disarmed after it, and with another actor's step run, at
// random, before a call or before a page of a listing is handed on.
type randomStore struct {
	*objstore.Mem
	r *randomRun
}

// maybeNest runs one step of an actor whose step is not running already:
// with probability 1/8 inside a top-level step, 1/32 inside a nested one
// (three actors in one race), never deeper.
func (s *randomStore) maybeNest() {
	r := s.r
	if !r.nest || r.err != nil || r.depth >= 2 {
		return
	}
	if r.rng.Intn([]int{8, 32}[r.depth]) != 0 {
		return
	}
	var free []int
	for i := range r.actors {
		if !slices.Contains(r.stack, i) {
			free = append(free, i)
		}
	}
	other := free[r.rng.Intn(len(free))]
	r.counts.nested++
	if r.depth == 1 {
		r.counts.nested2++
	}
	r.depth++
	r.stack = append(r.stack, other)
	if r.sweeping > 0 && r.rng.Intn(2) == 0 {
		// Inside a sweep: aim at the race it fences, a requeue or drop of
		// an item a check found final.
		r.adminStep(r.actors[other])
	} else {
		r.doStep(r.actors[other])
	}
	r.check()
	r.stack = r.stack[:len(r.stack)-1]
	r.depth--
}

// arm arms a fault for the next call of op with probability 1/n.
func (s *randomStore) arm(op string, n int) {
	if s.r.faults && s.r.rng.Intn(n) == 0 {
		s.r.counts.faults++
		s.Mem.FailNext(op, 1, errInjected)
	}
}

func (s *randomStore) disarm(op string) { s.Mem.FailNext(op, 0, nil) }

func (s *randomStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	s.maybeNest()
	if s.r.faults {
		switch s.r.rng.Intn(24) {
		case 0, 1:
			s.r.counts.faults++
			s.Mem.FailNext(objstore.OpPut, 1, errInjected)
		case 2:
			s.r.counts.faults++
			s.Mem.PutSucceedsButReportsError(1)
		}
	}
	err := s.Mem.PutIfAbsent(ctx, key, data, crc)
	s.disarm(objstore.OpPut)
	s.Mem.PutSucceedsButReportsError(0)
	s.r.noteHistoryPut(key, data, err)
	return err
}

// noteHistoryPut records a history event the store took (also one whose
// put reported an error after it succeeded).
func (r *randomRun) noteHistoryPut(key string, data []byte, err error) {
	id, life, seq, ok := r.keys.ParseHistory(key)
	if !ok || errors.Is(err, objstore.ErrExists) {
		return
	}
	if got, _, gerr := r.mem.Get(context.Background(), key); gerr != nil || !bytes.Equal(got, data) {
		return // not written
	}
	var e queue.Event
	if json.Unmarshal(data, &e) != nil {
		return
	}
	e.Seq = seq
	r.record(lk(id, life), e)
}

func (s *randomStore) Delete(ctx context.Context, key string) error {
	s.maybeNest()
	s.arm(objstore.OpDelete, 12)
	defer s.disarm(objstore.OpDelete)
	return s.Mem.Delete(ctx, key)
}

func (s *randomStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	s.maybeNest()
	s.arm(objstore.OpGet, 40)
	defer s.disarm(objstore.OpGet)
	return s.Mem.Get(ctx, key)
}

func (s *randomStore) Head(ctx context.Context, key string) (int64, uint32, error) {
	s.maybeNest()
	s.arm(objstore.OpHead, 40)
	defer s.disarm(objstore.OpHead)
	return s.Mem.Head(ctx, key)
}

func (s *randomStore) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	s.maybeNest()
	s.arm(objstore.OpList, 40)
	defer s.disarm(objstore.OpList)
	return s.Mem.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		s.disarm(objstore.OpList)
		s.maybeNest() // the page was read before: the caller sees it stale
		return fn(page)
	})
}

func (s *randomStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := s.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	return out, err
}

// newLife is a life from the seed's own generator, so that a seed
// replays.
func (r *randomRun) newLife() string {
	return fmt.Sprintf("%016x", r.lifeRng.Uint64())
}

func runQueueRandom(t *testing.T, seed int64, steps int) *randomRun {
	r := &randomRun{
		seed:      seed,
		rng:       rand.New(rand.NewSource(seed)),
		lifeRng:   rand.New(rand.NewSource(^seed)),
		mem:       objstore.NewMem(),
		clock:     &clock{t: time.UnixMilli(1764200000000).UTC()},
		keys:      testQKeys(),
		acked:     map[string]string{},
		live:      map[string]int{},
		shadow:    map[string]map[int]queue.Event{},
		prev:      map[string]queue.View{},
		gone:      map[string]time.Time{},
		ackedLife: map[string]string{},
		lastLife:  map[string]string{},
		markers:   map[string]bool{},
		known:     map[att]string{},
		leased:    map[att]string{},
	}
	r.mem.SetPageSize(4)
	r.truth = mustNew(t, r.mem, testPrefix, Options{Now: r.clock.now})
	store := &randomStore{Mem: r.mem, r: r}
	for i := range 3 {
		// Each coordinator's clock is off the shared one by its own skew.
		skew := time.Duration(r.rng.Intn(int(2*randomMaxSkew/time.Millisecond)+1))*time.Millisecond - randomMaxSkew
		r.logf("actor %d: clock skew %v", i, skew)
		s := mustNew(t, store, testPrefix, Options{
			Now:      func() time.Time { return r.clock.t.Add(skew) },
			StatsTTL: time.Nanosecond, FinishedTTL: time.Nanosecond,
			ExpireGap: randomGap,
			Logf:      func(format string, args ...any) { r.logf("  store: "+format, args...) },
			newLife:   r.newLife,
		})
		r.actors = append(r.actors, &randomActor{
			n: i, s: s,
			w:    NewSweeper(s, nil, nil, SweepOptions{OrphanAge: randomOrphanAge}),
			held: map[att]queue.Attempt{},
		})
	}
	defer func() {
		if t.Failed() {
			t.Logf("seed %d (rerun: go test ./internal/queue/bucket/ -run 'TestQueueRandom/seeds/seed=%d$' -v); steps:", seed, seed)
			for _, line := range r.trace {
				t.Log(line)
			}
		}
	}()

	r.faults, r.nest = true, true
	for r.step = 1; r.step <= steps; r.step++ {
		r.clock.t = r.clock.t.Add(time.Duration(r.rng.Intn(1500)) * time.Millisecond)
		cur := r.rng.Intn(len(r.actors))
		r.stack = []int{cur}
		r.doStep(r.actors[cur])
		r.check()
		if r.err != nil {
			t.Fatalf("seed %d, step %d: %v", seed, r.step, r.err)
		}
	}

	r.faults, r.nest = false, false
	r.logf("end: faults off")
	r.quiesce()
	if r.err == nil {
		r.checkEnd()
	}
	if r.err == nil {
		r.sweepEnd()
	}
	if r.err != nil {
		t.Fatalf("seed %d, end: %v", seed, r.err)
	}
	return r
}

// TestQueueRandomReplays: a seed run twice takes the same steps, so that a
// failing seed can be rerun alone.
func TestQueueRandomReplays(t *testing.T) {
	for seed := range int64(3) {
		a, b := runQueueRandom(t, seed, 120), runQueueRandom(t, seed, 120)
		if !slices.Equal(a.trace, b.trace) {
			t.Fatalf("seed %d: two runs took different steps", seed)
		}
	}
}

// doStep runs one random step of actor a.
func (r *randomRun) doStep(a *randomActor) {
	if r.err != nil {
		return
	}
	ctx := context.Background()
	at := fmt.Sprintf("step %d actor %d", r.step, a.n)
	switch n := r.rng.Intn(110); {
	case n < 18:
		key := randomPool[r.rng.Intn(len(randomPool))]
		r.push(a, key, at)
	case n >= 100:
		r.sweep(a, at, n >= 106)
	case n < 40:
		maxConc, limit := r.rng.Intn(7), r.rng.Intn(4)
		r.logf("%s: lease max=%d limit=%d", at, maxConc, limit)
		listed, hidden, _ := r.inFlight()
		nested := r.counts.nested
		got, running, err := a.s.Lease(ctx, testRef, maxConc, limit)
		r.logf("%s: lease -> %d attempts, %d running, err %v", at, len(got), running, err)
		for _, l := range got {
			r.handed(a, l, at+" lease")
		}
		r.judgeLease(at, maxConc, limit, len(got), running, err, listed, hidden, r.counts.nested != nested)
	case n < 62:
		r.finishOne(a, at)
	case n < 70:
		r.learn(a, at, 1+r.rng.Intn(4))
	case n < 77:
		r.requeue(a, queue.ItemID(randomPool[r.rng.Intn(len(randomPool))]), at)
	case n < 83:
		r.drop(a, queue.ItemID(randomPool[r.rng.Intn(len(randomPool))]), at)
	case n < 88:
		st, err := a.s.Stats(ctx, testRef)
		r.logf("%s: stats -> %+v, err %v", at, st, err)
		if err == nil && (st.Waiting < 0 || st.Retrying < 0 || st.Running < 0 || st.Done < 0 || st.Failed < 0 || st.Dropped < 0) {
			r.fail("%s: stats with a negative count: %+v", at, st)
		}
	default:
		states := []queue.State{queue.StateWaiting, queue.StateRetrying, queue.StateRunning,
			queue.StateDone, queue.StateFailed, queue.StateDropped}
		st := states[r.rng.Intn(len(states))]
		r.listAll(a, st, 1+r.rng.Intn(4), at)
	}
}

func (r *randomRun) requeue(a *randomActor, id, at string) {
	err := a.s.Requeue(context.Background(), testRef, id)
	r.logf("%s: requeue %s -> %v", at, short(id), err)
	r.judgeAdmin(id, queue.EventRequeued, err)
}

func (r *randomRun) drop(a *randomActor, id, at string) {
	err := a.s.Drop(context.Background(), testRef, id, randomKeeps[r.rng.Intn(len(randomKeeps))])
	r.logf("%s: drop %s -> %v", at, short(id), err)
	r.judgeAdmin(id, queue.EventDropped, err)
}

// adminStep, as actor a, aims at the races the sweeps fence: a requeue
// or drop of an item the last check found final, a drop (with the
// shortest keep) of an item under a marker, or a push of such an item's
// key (any item when there is none).
func (r *randomRun) adminStep(a *randomActor) {
	at := fmt.Sprintf("step %d actor %d", r.step, a.n)
	var final, marked []string
	for _, id := range sortedKeys(r.prev) {
		switch r.prev[id].State {
		case queue.StateDone, queue.StateFailed, queue.StateDropped:
			final = append(final, id)
		}
		if len(r.mem.Keys(r.keys.ExpiringDir(id))) > 0 {
			marked = append(marked, id)
		}
	}
	pick := func(ids []string) string {
		if len(ids) == 0 {
			return queue.ItemID(randomPool[r.rng.Intn(len(randomPool))])
		}
		return ids[r.rng.Intn(len(ids))]
	}
	switch r.rng.Intn(4) {
	case 0:
		r.requeue(a, pick(final), at)
	case 1:
		r.drop(a, pick(final), at)
	case 2:
		id := pick(marked)
		err := a.s.Drop(context.Background(), testRef, id, randomKeeps[0])
		r.logf("%s: drop %s (under a marker) -> %v", at, short(id), err)
		r.judgeAdmin(id, queue.EventDropped, err)
	default:
		if id := pick(append(final, marked...)); r.prev[id].Item.Key != "" {
			r.push(a, r.prev[id].Item.Key, at)
		} else {
			r.push(a, randomPool[r.rng.Intn(len(randomPool))], at)
		}
	}
}

func (r *randomRun) push(a *randomActor, key, at string) {
	params := json.RawMessage(fmt.Sprintf(`{"key":%q}`, key))
	prevLife := r.prev[queue.ItemID(key)].Item.Life
	began := r.maxSeq(lk(queue.ItemID(key), prevLife))
	res, err := a.s.Push(context.Background(), testRef, []queue.PushItem{{Key: key, Params: params}})
	r.logf("%s: push %s (%s) -> %+v, err %v", at, key, short(queue.ItemID(key)), res, err)
	if len(res) != 1 {
		return
	}
	switch res[0].Result {
	case resultCreated:
		v, ok, _ := r.view(res[0].ID)
		if !ok {
			r.fail("%s: push answered created, but the item is gone", at)
			break
		}
		r.acked[res[0].ID] = key
		r.ackedLife[res[0].ID] = v.Item.Life
		r.setLive(lk(res[0].ID, v.Item.Life), 0)
	case resultExists:
		v, ok, _ := r.view(res[0].ID)
		if !ok {
			// It answered for a final item a sweep deleted while the
			// push read on.
			switch res[0].State {
			case queue.StateDone, queue.StateFailed, queue.StateDropped:
			default:
				r.fail("%s: push answered exists (%s), but the item is gone", at, res[0].State)
			}
			break
		}
		r.acked[res[0].ID] = key
		r.ackedLife[res[0].ID] = v.Item.Life
		if v.Item.Life != prevLife {
			began = 0
		}
		switch res[0].State {
		case queue.StateDone, queue.StateFailed, queue.StateDropped:
		default:
			r.setLive(lk(res[0].ID, v.Item.Life), began)
		}
	case resultBusy:
		r.counts.busy++
	}
}

// sweep runs a sweep of a: orphans, or (often after the clock jumps, at
// the top level only) expire.
func (r *randomRun) sweep(a *randomActor, at string, orphans bool) {
	ctx := context.Background()
	if orphans {
		err := a.w.Orphans(ctx)
		r.logf("%s: orphans -> %v", at, err)
		return
	}
	if r.depth == 0 && r.rng.Intn(2) == 0 {
		d := time.Duration(r.rng.Intn(25000)) * time.Millisecond
		r.clock.t = r.clock.t.Add(d)
		r.logf("%s: clock +%v", at, d)
	}
	before := a.w.Counts()
	r.sweeping++
	err := a.w.Expire(ctx)
	r.sweeping--
	after := a.w.Counts()
	r.counts.expired += after.Expired - before.Expired
	r.counts.abandoned += after.Abandoned - before.Abandoned
	r.counts.markers += after.MarkersRemoved - before.MarkersRemoved
	r.logf("%s: expire -> %v; %d expired, %d abandoned, %d markers removed", at, err,
		after.Expired-before.Expired, after.Abandoned-before.Abandoned, after.MarkersRemoved-before.MarkersRemoved)
}

// handed records an attempt a Lease handed to a: no Lease may have handed
// it out before. Running may have shown it already, to an actor stepping
// inside this lease after its started event: both then hold it, and the
// first finish wins (the other's is a repeat).
func (r *randomRun) handed(a *randomActor, l queue.Attempt, by string) {
	k := att{l.ID, l.Life, l.Attempt}
	if prev, ok := r.leased[k]; ok {
		r.fail("%s: attempt %v handed out again (first: %s)", by, k, prev)
		return
	}
	r.leased[k] = by
	r.counts.leased++
	r.hold(a, l, by)
}

// hold records that a holds attempt l.
func (r *randomRun) hold(a *randomActor, l queue.Attempt, by string) {
	k := att{l.ID, l.Life, l.Attempt}
	r.logf("    actor %d holds %v (try %d)", a.n, k, l.Try)
	if _, ok := r.known[k]; !ok {
		r.known[k] = by
	}
	a.held[k] = l
}

// release forgets an attempt a held.
func (r *randomRun) release(a *randomActor, k att) { delete(a.held, k) }

// heldSorted is the attempts a holds, in a fixed order.
func heldSorted(a *randomActor) []att {
	out := make([]att, 0, len(a.held))
	for k := range a.held {
		out = append(out, k)
	}
	slices.SortFunc(out, func(x, y att) int {
		if c := strings.Compare(x.id, y.id); c != 0 {
			return c
		}
		return x.n - y.n
	})
	return out
}

var randomOutcomes = []queue.Outcome{
	queue.OutcomeSucceeded, queue.OutcomeFailed, queue.OutcomeFailed, queue.OutcomeTimeout,
	queue.OutcomeStartFailed, queue.OutcomeCancelled, queue.OutcomeDeleted,
}

// finishOne finishes one attempt a holds, with a random outcome.
func (r *randomRun) finishOne(a *randomActor, at string) {
	held := heldSorted(a)
	if len(held) == 0 {
		r.logf("%s: finish: holds nothing", at)
		return
	}
	k := held[r.rng.Intn(len(held))]
	o := randomOutcomes[r.rng.Intn(len(randomOutcomes))]
	retry := time.Duration(r.rng.Intn(10000)) * time.Millisecond
	r.finish(a, k, o, retry, at)
}

func (r *randomRun) finish(a *randomActor, k att, o queue.Outcome, retry time.Duration, at string) {
	l := a.held[k]
	final, _ := queue.Follows(o, l.Try, randomMaxAttempts)
	err := a.s.Finish(context.Background(), testRef, queue.Finish{
		ID: k.id, Life: k.life, Attempt: k.n, Outcome: o, Message: string(o), RetryAfter: retry, Final: final,
		Keep: randomKeeps[r.rng.Intn(len(randomKeeps))],
	})
	r.logf("%s: finish %v %s final=%v -> %v", at, k, o, final, err)
	switch {
	case err == nil:
		if !r.ended(k) {
			r.fail("%s: finish of %v answered nil, but the attempt has no ended event", at, k)
		}
		r.release(a, k)
	case errors.Is(err, queue.ErrConflict):
		// Only a repeat after the next attempt started, or after the
		// item expired, may conflict: the end it reports must be
		// recorded.
		if !r.ended(k) {
			r.fail("%s: finish of held attempt %v conflicts, but the attempt never ended", at, k)
		}
		r.counts.conflicts++
		r.release(a, k)
	case errors.Is(err, queue.ErrNoItem):
		// The item is gone: the check that found it gone made sure no
		// attempt of it was open, and forgot its attempts.
		if v, ok, _ := r.view(k.id); ok && v.Item.Life == k.life {
			r.fail("%s: finish of %v answered no item, but it exists", at, k)
		}
		r.release(a, k)
	}
}

// view is item id as the store holds it, read without faults, in any
// state (an expired one too, which Get reports as no item); ok is false
// when items/<id> does not exist.
func (r *randomRun) view(id string) (queue.View, bool, error) {
	item, events, err := r.truth.load(context.Background(), r.keys, id)
	if errors.Is(err, queue.ErrNoItem) {
		return queue.View{}, false, nil
	}
	if err != nil {
		return queue.View{}, false, err
	}
	return queue.ViewOf(item, events), true, nil
}

// ended reports whether the history of k's item has an ended event of
// attempt k.n.
// A gone item counts as ended: the check that found it gone made sure no
// attempt of it was open.
func (r *randomRun) ended(k att) bool {
	v, ok, err := r.view(k.id)
	if err != nil {
		r.fail("truth: get %s: %v", short(k.id), err)
		return false
	}
	if !ok || v.Item.Life != k.life {
		return true // its life is gone
	}
	for _, e := range v.Events {
		if e.Kind == queue.EventEnded && e.Attempt == k.n {
			return true
		}
	}
	return false
}

// learn walks Running in pages of limit; a holds every attempt it meets
// that nobody holds or held.
func (r *randomRun) learn(a *randomActor, at string, limit int) {
	after := ""
	for range 20 {
		page, next, err := a.s.Running(context.Background(), testRef, after, limit)
		r.logf("%s: running after=%q limit=%d -> %d, err %v", at, after, limit, len(page), err)
		if err != nil {
			return
		}
		for _, l := range page {
			k := att{l.ID, l.Life, l.Attempt}
			if _, ok := r.known[k]; ok {
				continue
			}
			if _, exists, _ := r.view(l.ID); !exists {
				// A stale page: the attempt ended and its item expired
				// while Running read on (as any attempt may end right
				// after Running returns it).
				r.logf("    %v: its item is gone", k)
				continue
			}
			r.counts.learned++
			r.hold(a, l, at+" running")
		}
		if next == "" {
			return
		}
		after = next
	}
}

func (r *randomRun) listAll(a *randomActor, st queue.State, limit int, at string) bool {
	after := ""
	for range 50 {
		page, next, err := a.s.List(context.Background(), testRef, st, after, limit)
		r.logf("%s: list %s after=%q -> %d, err %v", at, st, after, len(page), err)
		if err != nil {
			return false
		}
		for _, v := range page {
			if v.State != st {
				r.fail("%s: list %s shows %s in state %s", at, st, short(v.Item.ID), v.State)
			}
		}
		if next == "" {
			return true
		}
		after = next
	}
	return true
}

// judgeAdmin checks the answer of a requeue or drop of id against the
// history: nil means an event of kind is there, ErrNoItem that the item
// does not exist.
func (r *randomRun) judgeAdmin(id, kind string, err error) {
	v, ok, gerr := r.view(id)
	if gerr != nil {
		r.fail("truth: get %s: %v", short(id), gerr)
		return
	}
	switch {
	case errors.Is(err, queue.ErrNoItem):
		if ok && v.State != queue.StateExpired {
			r.fail("%s of %s answered no item, but it exists (%s)", kind, short(id), v.State)
		}
		if p, was := r.prev[id]; was && p.State != queue.StateExpired {
			r.counts.adminGone++ // the item was there at the step's start
		}
	case err == nil:
		if kind == queue.EventRequeued {
			r.counts.requeues++
			seq := 0
			for _, e := range v.Events {
				if e.Kind == queue.EventRequeued {
					seq = e.Seq
				}
			}
			r.setLive(lk(id, v.Item.Life), seq)
		} else {
			r.counts.drops++
		}
		if !ok {
			// A drop leaves the item final: it may expire right after
			// (the check that found it gone judged that). A requeue may
			// not.
			if kind == queue.EventRequeued {
				r.fail("%s of %s answered nil, but the item is gone", kind, short(id))
			}
			return
		}
		if !slices.ContainsFunc(v.Events, func(e queue.Event) bool { return e.Kind == kind }) {
			r.fail("%s of %s answered nil, but its history has no %s event", kind, short(id), kind)
		}
	}
}

// inFlight reads the store without faults: listed is the number of
// distinct ids with a running/ entry, hidden the number of items running
// without the running/ entry of their attempt (a lease that died between
// its event and that entry), running the number of items running.
func (r *randomRun) inFlight() (listed, hidden, running int) {
	ids := map[string]bool{}
	for _, key := range r.mem.Keys(r.keys.RunningDir()) {
		if id, _, _, ok := r.keys.ParseRunning(key); ok {
			ids[id] = true
		}
	}
	for _, id := range r.itemIDs() {
		v, ok, err := r.view(id)
		if err != nil || !ok {
			r.fail("truth: get %s: %v", short(id), err)
			return
		}
		if v.State != queue.StateRunning {
			continue
		}
		running++
		_, entry := queue.StateOf(v.Item, v.Events)
		if key := r.keys.Root() + entry; !slices.Contains(r.mem.Keys(key), key) {
			hidden++
		}
	}
	return len(ids), hidden, running
}

// judgeLease checks a Lease's answer: never more attempts than limit. When
// no other step ran inside it, its count is the listing's (listed) plus at
// most what it started or met, never past maxConcurrent: so running is at
// most max(maxConc, listed); and when listed was within maxConc, the items
// truly running after it are at most maxConc plus those that were running
// unseen before it (hidden: the known, bounded over-run after a lease that
// died between its event and its running/ entry).
func (r *randomRun) judgeLease(at string, maxConc, limit, got, running int, err error, listed, hidden int, nested bool) {
	if got > limit {
		r.fail("%s: lease handed out %d attempts, limit %d", at, got, limit)
	}
	if nested || err != nil {
		return
	}
	if running > max(maxConc, listed) {
		r.fail("%s: lease reports %d running, max %d, %d listed before", at, running, maxConc, listed)
	}
	if _, _, after := r.inFlight(); listed <= maxConc && after > maxConc+hidden {
		r.fail("%s: %d items running after a lease with max %d (%d unseen before)", at, after, maxConc, hidden)
	}
}

// itemIDs is the ids of every item in the store.
func (r *randomRun) itemIDs() []string {
	dir := r.keys.Root() + "items/"
	var ids []string
	for _, key := range r.mem.Keys(dir) {
		ids = append(ids, strings.TrimPrefix(key, dir))
	}
	return ids
}

// entries is every index entry in the store, by item id.
func (r *randomRun) entries() map[string][]string {
	k := r.keys
	out := map[string][]string{}
	for _, key := range r.mem.Keys(k.ReadyDir()) {
		if _, _, id, life, _, ok := k.ParseReady(key); ok {
			out[lk(id, life)] = append(out[lk(id, life)], key)
		}
	}
	for _, key := range r.mem.Keys(k.RunningDir()) {
		if id, life, _, ok := k.ParseRunning(key); ok {
			out[lk(id, life)] = append(out[lk(id, life)], key)
		}
	}
	for _, st := range []queue.State{queue.StateDone, queue.StateFailed, queue.StateDropped} {
		for _, key := range r.mem.Keys(k.FinalDir(st)) {
			if _, _, id, life, _, ok := k.ParseFinal(key); ok {
				out[lk(id, life)] = append(out[lk(id, life)], key)
			}
		}
	}
	return out
}

// check asserts, from the store read without faults, what must hold after
// every step: (1) per item, started and ended events alternate, an attempt
// starts only from waiting or retrying and a retry not before its time
// (to the millisecond), an ended event ends the attempt in flight, a
// requeue follows a failed or dropped state, a drop never comes while an
// attempt is in flight; (2) every item
// whose push was acknowledged loads, with its key and params; (3) every
// attempt handed out or learned is in its item's history; (4) every item
// whose push was acknowledged, and every item that ever started, has an
// index entry. An item whose push was not acknowledged may have none (the
// push gap) until it starts, also after a drop (and requeue) of it whose
// index work is not done yet or failed: those writers delete no entry the
// item has, and a repeat of the push repairs it.
func (r *randomRun) check() {
	if r.err != nil {
		return
	}
	entries := r.entries() // by life
	views := map[string]queue.View{}
	for _, id := range r.itemIDs() {
		v, ok, err := r.view(id)
		if err != nil {
			r.fail("truth: get %s: %v", short(id), err)
			return
		}
		if !ok {
			continue
		}
		views[id] = v
		r.checkHistory(v)
		life := lk(id, v.Item.Life)
		if v.State == queue.StateExpired {
			if _, live := r.live[life]; live {
				r.fail("item %s expired, but its last acknowledged change left it live", short(id))
			}
			r.checkNoOpenAttempt(id, v.Item.Life, v, "expired")
			continue
		}
		started := slices.ContainsFunc(v.Events, func(e queue.Event) bool { return e.Kind == queue.EventStarted })
		if len(entries[life]) == 0 && ((r.acked[id] != "" && r.ackedLife[id] == v.Item.Life) || started) {
			r.fail("item %s (state %s, %d events) has no index entry of its life", short(id), v.State, len(v.Events))
		}
	}

	// A life may end only through an expiry: when its history, as last
	// found and as written since, shows an expired event after a final
	// one, due; never while an acknowledged change left it live, nor while
	// an actor holds an open attempt of it. Or it was made under the
	// marker of another life (found so by the last check), never had a
	// history, and a late delete of that life took it: nothing was
	// acknowledged.
	// Its attempts are then forgotten: a push that creates the item again
	// starts a new life.
	for _, id := range sortedKeys(r.prev) {
		p := r.prev[id]
		if v, ok := views[id]; ok && v.Item.Life == p.Item.Life {
			continue
		}
		life := lk(id, p.Item.Life)
		if _, live := r.live[life]; live {
			r.fail("item %s (last seen %s) is gone, but an acknowledged change left it live", short(id), p.State)
		}
		events := r.merged(life, p)
		switch {
		case p.State == queue.StateExpired || mayExpire(events):
		case len(events) == 0 && otherMarker(r.markers, id, p.Item.Life):
			r.counts.waitedGone++
		default:
			r.fail("item %s, life %s, ended without an expiry (last seen %s)", short(id), p.Item.Life, p.State)
		}
		r.checkNoOpenAttempt(id, p.Item.Life, queue.View{Events: events}, "gone")
		r.logf("    item %s, life %s, is gone (was %s)", short(id), p.Item.Life[:4], p.State)
		r.forgetItem(id, p.Item.Life)
		if r.ackedLife[id] == p.Item.Life {
			delete(r.acked, id) // a push answers for the next life
		}
		delete(r.shadow, life)
		r.gone[life] = r.clock.t
	}
	// A marker of a life goes only in a round that starts a gap after its
	// item was found absent or of another life, which is after the step
	// that ended the life (by the remover's clock).
	markers := map[string]bool{}
	for _, key := range r.mem.Keys(r.keys.ExpiringRoot()) {
		if id, life, ok := r.keys.ParseExpiring(key); ok {
			markers[lk(id, life)] = true
		}
	}
	for _, life := range sortedKeys(r.markers) {
		if markers[life] {
			continue
		}
		if at, gone := r.gone[life]; !gone {
			r.fail("marker of %s removed, but the life was not found gone", life)
		} else if r.clock.t.Before(at.Add(randomGap)) {
			r.fail("marker of %s removed at %v, before a gap after the life ended at %v", life, r.clock.t, at)
		}
	}
	r.markers = markers
	// An item made under the marker of another life waits: while that
	// marker stands it has no history and no index entry, and no push
	// acknowledged it (an acknowledged item never meets an older life's
	// marker, and a newer life's cannot stand while it lives).
	for _, id := range sortedKeys(views) {
		v := views[id]
		if !otherMarker(markers, id, v.Item.Life) {
			continue
		}
		r.counts.waited++
		switch life := lk(id, v.Item.Life); {
		case len(v.Events) > 0:
			r.fail("item %s, life %s, under the marker of another life has a history", short(id), v.Item.Life)
		case len(entries[life]) > 0:
			r.fail("item %s, life %s, under the marker of another life has entries %q", short(id), v.Item.Life, entries[life])
		case r.acked[id] != "" && r.ackedLife[id] == v.Item.Life:
			r.fail("item %s, life %s, under the marker of another life was acknowledged", short(id), v.Item.Life)
		}
	}
	for _, id := range sortedKeys(views) {
		v := views[id]
		if last, seen := r.lastLife[id]; seen && last != v.Item.Life {
			r.counts.lives++
			r.logf("    item %s lives again, life %s", short(id), v.Item.Life[:4])
		}
		r.lastLife[id] = v.Item.Life
	}

	for _, id := range sortedKeys(r.acked) {
		key := r.acked[id]
		v, ok := views[id]
		if !ok || v.Item.Life != r.ackedLife[id] {
			if _, live := r.live[lk(id, r.ackedLife[id])]; live {
				r.fail("item %s of acknowledged key %s is lost", short(id), key)
			}
			continue
		}
		want := fmt.Sprintf(`{"key":%q}`, key)
		if v.Item.Key != key || string(v.Item.Params) != want {
			r.fail("item %s: key %q params %s, want %q %s", short(id), v.Item.Key, v.Item.Params, key, want)
		}
	}
	for k, by := range r.known {
		v := views[k.id]
		if v.Item.Life != k.life || !slices.ContainsFunc(v.Events, func(e queue.Event) bool { return e.Kind == queue.EventStarted && e.Attempt == k.n }) {
			r.fail("attempt %v (%s) is not in its item's history", k, by)
		}
	}

	// A history object is of the item's current life, or of a life whose
	// marker stands (the marker pass deletes what is left before the
	// marker): a life's names are its own, and nothing of a dead life
	// outlives its marker.
	for _, key := range r.mem.Keys(r.keys.Root() + "history/") {
		id, life, _, ok := r.keys.ParseHistory(key)
		if !ok {
			r.fail("history key %s does not parse", key)
			continue
		}
		if v, ok := views[id]; ok && v.Item.Life == life {
			continue
		}
		if !markers[lk(id, life)] {
			r.fail("history object %s of a dead life, and no marker of that life", key)
		}
	}
	r.prev = views
}

// mayExpire reports whether a gone item's history, as merged, shows its
// expiry: an expired event that follows a final event, written at or
// after that event's delete time (to the millisecond: the sweep compares
// the entry's time with its own clock). An item made under a marker is
// never expired (R17).
func mayExpire(events []queue.Event) bool {
	for i, e := range events {
		if e.Kind != queue.EventExpired || i == 0 {
			continue
		}
		last := events[i-1]
		final := last.Kind == queue.EventDropped || (last.Kind == queue.EventEnded && last.RetryAt == nil)
		if final && last.Seq == e.Seq-1 && last.DeleteAfter != nil && !e.At.Before(last.DeleteAfter.Truncate(time.Millisecond)) {
			return true
		}
	}
	return false
}

// merged is item id's history as the last check found it (p) with the
// events written since, by sequence number.
// otherMarker reports whether markers (keyed lk(id, life)) hold a marker
// of item id of another life than life.
func otherMarker(markers map[string]bool, id, life string) bool {
	for key := range markers {
		if mid, mlife, ok := strings.Cut(key, "/"); ok && mid == id && mlife != life {
			return true
		}
	}
	return false
}

func (r *randomRun) merged(id string, p queue.View) []queue.Event { // id: lk(id, life)
	bySeq := map[int]queue.Event{}
	for _, e := range p.Events {
		bySeq[e.Seq] = e
	}
	for seq, e := range r.shadow[id] {
		bySeq[seq] = e
	}
	seqs := make([]int, 0, len(bySeq))
	for seq := range bySeq {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	out := make([]queue.Event, len(seqs))
	for i, seq := range seqs {
		out[i] = bySeq[seq]
	}
	return out
}

// record notes event e of item id, written to the store; a final event
// after the number an acknowledged change left it live as of ends that.
func (r *randomRun) record(id string, e queue.Event) {
	if r.shadow[id] == nil {
		r.shadow[id] = map[int]queue.Event{}
	}
	r.shadow[id][e.Seq] = e
	final := e.Kind == queue.EventDropped || (e.Kind == queue.EventEnded && e.RetryAt == nil)
	if seq, live := r.live[id]; live && final && e.Seq > seq {
		delete(r.live, id)
	}
}

// setLive records an acknowledged change that left item id live as of
// sequence number seq, unless a final event of a later number is known.
func (r *randomRun) setLive(id string, seq int) {
	for s, e := range r.shadow[id] {
		final := e.Kind == queue.EventDropped || (e.Kind == queue.EventEnded && e.RetryAt == nil)
		if final && s > seq {
			return
		}
	}
	r.live[id] = seq
}

// maxSeq is the highest sequence number known of item id's history.
func (r *randomRun) maxSeq(id string) int {
	n := 0
	for seq := range r.shadow[id] {
		n = max(n, seq)
	}
	return n
}

// checkNoOpenAttempt fails when an actor holds an attempt of item id that
// has no ended event in v.
func (r *randomRun) checkNoOpenAttempt(id, life string, v queue.View, what string) {
	for _, a := range r.actors {
		for _, k := range heldSorted(a) {
			if k.id != id || k.life != life {
				continue
			}
			if !slices.ContainsFunc(v.Events, func(e queue.Event) bool { return e.Kind == queue.EventEnded && e.Attempt == k.n }) {
				r.fail("item %s is %s, but actor %d holds its open attempt %v", short(id), what, a.n, k)
			}
		}
	}
}

// forgetItem forgets the attempts of a gone item: those actors hold (all
// ended), and those handed out or learned.
func (r *randomRun) forgetItem(id, life string) {
	for _, a := range r.actors {
		for k := range a.held {
			if k.id == id && k.life == life {
				delete(a.held, k)
			}
		}
	}
	for k := range r.known {
		if k.id == id && k.life == life {
			delete(r.known, k)
		}
	}
	for k := range r.leased {
		if k.id == id && k.life == life {
			delete(r.leased, k)
		}
	}
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (r *randomRun) checkHistory(v queue.View) {
	id := short(v.Item.ID)
	inFlight, attempts := 0, 0
	st := queue.StateWaiting
	var retryAt *time.Time
	if n := len(v.Events); n > 0 && v.Events[0].Seq != 1 && v.Events[n-1].Kind == queue.EventExpired {
		// What a sweep had not deleted yet of an old life's history,
		// under an item a push created during the sweep (and answered
		// busy): expired, and the sweeps delete it.
		return
	}
	for i, e := range v.Events {
		if e.Seq != i+1 {
			r.fail("item %s: event %d has seq %d", id, i+1, e.Seq)
			return
		}
		switch e.Kind {
		case queue.EventStarted:
			if st != queue.StateWaiting && st != queue.StateRetrying {
				r.fail("item %s: attempt %d started in state %s (seq %d)", id, e.Attempt, st, e.Seq)
				return
			}
			// The lease's due test and the event's At use the leasing
			// Store's clock, and the ready entry carries RetryAt in whole
			// milliseconds: no slack.
			if st == queue.StateRetrying && e.At.Truncate(time.Millisecond).Before(retryAt.Truncate(time.Millisecond)) {
				r.fail("item %s: attempt %d started at %v, before its retry at %v (seq %d)", id, e.Attempt, e.At, *retryAt, e.Seq)
				return
			}
			if inFlight != 0 {
				r.fail("item %s: attempt %d started while attempt %d is in flight (seq %d)", id, e.Attempt, inFlight, e.Seq)
				return
			}
			attempts++
			if e.Attempt != attempts {
				r.fail("item %s: started attempt %d, want %d (seq %d)", id, e.Attempt, attempts, e.Seq)
			}
			inFlight = e.Attempt
		case queue.EventEnded:
			if inFlight == 0 || e.Attempt != inFlight {
				r.fail("item %s: ended attempt %d while %d is in flight (seq %d)", id, e.Attempt, inFlight, e.Seq)
				return
			}
			inFlight = 0
			retryAt = e.RetryAt
		case queue.EventRequeued:
			if st != queue.StateFailed && st != queue.StateDropped {
				r.fail("item %s: requeued in state %s (seq %d)", id, st, e.Seq)
			}
		case queue.EventDropped:
			if inFlight != 0 {
				r.fail("item %s: dropped while attempt %d is in flight (seq %d)", id, inFlight, e.Seq)
			}
		case queue.EventExpired:
			if i == 0 && i == len(v.Events)-1 {
				break // an untouched item under a marker, expired by the marker pass
			}
			if (st != queue.StateDone && st != queue.StateFailed && st != queue.StateDropped) || i != len(v.Events)-1 {
				r.fail("item %s: expired in state %s at seq %d of %d", id, st, e.Seq, len(v.Events))
			}
			if last := v.Events[i-1]; last.DeleteAfter == nil || e.At.Before(last.DeleteAfter.Truncate(time.Millisecond)) {
				r.fail("item %s: expired at %v, before its delete time %v", id, e.At, last.DeleteAfter)
			}
		default:
			r.fail("item %s: event of kind %q (seq %d)", id, e.Kind, e.Seq)
		}
		st, _ = queue.StateOf(v.Item, v.Events[:i+1])
	}
}

// quiesce drives every item to rest, faults off: pushes of every key are
// repeated (as a client whose answer was lost does), attempts in flight
// nobody holds are learned through Running, every held attempt finishes
// succeeded, failed items are requeued, and leases with a large max start
// what is due, the clock jumping past every retry; each round begins with
// the sweeps.
func (r *randomRun) quiesce() {
	ctx := context.Background()
	for round := range 10 {
		at := fmt.Sprintf("end round %d", round)
		r.clock.t = r.clock.t.Add(time.Hour)
		// Sweeps finish what sweeps left (an item a push created during
		// an expiry waits for its marker to go and its entry).
		if err := r.actors[0].w.Expire(ctx); err != nil {
			r.fail("%s: expire: %v", at, err)
			return
		}
		if err := r.actors[0].w.Orphans(ctx); err != nil {
			r.fail("%s: orphans: %v", at, err)
			return
		}
		r.check()
		for _, id := range r.itemIDs() {
			v, ok, err := r.view(id)
			if err != nil || !ok {
				r.fail("truth: get %s: %v", short(id), err)
				return
			}
			r.push(r.actors[0], v.Item.Key, at)
		}
		for _, a := range r.actors {
			r.learn(a, at, 100)
			r.finishAll(a, at)
		}
		a := r.actors[0]
		var failed []string
		after := ""
		for {
			page, next, err := a.s.List(ctx, testRef, queue.StateFailed, after, 100)
			if err != nil {
				r.fail("%s: list failed: %v", at, err)
				return
			}
			for _, v := range page {
				failed = append(failed, v.Item.ID)
			}
			if next == "" {
				break
			}
			after = next
		}
		for _, id := range failed {
			if err := a.s.Requeue(ctx, testRef, id); err != nil {
				r.fail("%s: requeue %s: %v", at, short(id), err)
				return
			}
			r.logf("%s: requeue %s", at, short(id))
		}
		for _, a := range r.actors {
			got, _, err := a.s.Lease(ctx, testRef, 1000, 100)
			if err != nil {
				r.fail("%s: lease: %v", at, err)
				return
			}
			for _, l := range got {
				r.handed(a, l, at+" lease")
			}
			r.finishAll(a, at)
		}
		r.check()
		if r.err != nil {
			return
		}
		rest := true
		for _, id := range r.itemIDs() {
			v, _, _ := r.view(id)
			if v.State != queue.StateDone && v.State != queue.StateDropped && v.State != queue.StateExpired {
				rest = false
			}
		}
		if rest {
			return
		}
	}
	r.fail("items not at rest after 10 rounds")
}

func (r *randomRun) finishAll(a *randomActor, at string) {
	for _, k := range heldSorted(a) {
		r.finish(a, k, queue.OutcomeSucceeded, 0, at)
		if _, still := a.held[k]; still {
			r.fail("%s: finish of %v failed with faults off", at, k)
			return
		}
	}
}

// checkEnd asserts, after one pass of Orphans and one of List over every
// state (which repair), that every item has exactly the index entry its
// history names, and an item a sweep left expired none, that every item
// not dropped (nor expired) is done, that every attempt in the histories
// was handed out or learned, and that the counts are exact. The entries
// of gone items left are final ones (Expire deletes them when due; the
// sweeps at the end check that).
func (r *randomRun) checkEnd() {
	ctx := context.Background()
	if err := r.actors[0].w.Orphans(ctx); err != nil {
		r.fail("end: orphans: %v", err)
		return
	}
	for _, st := range []queue.State{queue.StateWaiting, queue.StateRetrying, queue.StateRunning,
		queue.StateDone, queue.StateFailed, queue.StateDropped} {
		if !r.listAll(r.actors[0], st, 100, "end") {
			r.fail("end: list %s failed with faults off", st)
			return
		}
	}
	entries := r.entries()
	ids := r.itemIDs()
	var want queue.Stats
	for _, id := range ids {
		v, ok, err := r.view(id)
		if err != nil || !ok {
			r.fail("truth: get %s: %v", short(id), err)
			return
		}
		_, entry := queue.StateOf(v.Item, v.Events)
		wantEntries := []string{r.keys.Root() + entry}
		if v.State == queue.StateExpired {
			wantEntries = nil
		}
		if got := entries[lk(id, v.Item.Life)]; !slices.Equal(got, wantEntries) {
			r.fail("end: item %s (state %s) has entries %q, want %q", short(id), v.State, got, wantEntries)
		}
		switch v.State {
		case queue.StateDone:
			want.Done++
		case queue.StateDropped:
			want.Dropped++
		case queue.StateExpired:
		default:
			r.fail("end: item %s is %s", short(id), v.State)
		}
		for _, e := range v.Events {
			if k := (att{id, v.Item.Life, e.Attempt}); e.Kind == queue.EventStarted && r.known[k] == "" {
				r.fail("end: attempt %v was never handed out nor learned", k)
			}
		}
		delete(entries, lk(id, v.Item.Life))
	}
	// Orphans deleted every entry of a dead life.
	for _, life := range sortedKeys(entries) {
		r.fail("end: entries %q of a dead life %s", entries[life], life)
	}
	// With every entry right, the counts are exact.
	if got, err := r.actors[1].s.Stats(ctx, testRef); err != nil || got != want {
		r.fail("end: stats %+v, err %v; want %+v", got, err, want)
	}
}

// sweepEnd moves the clock past every delete time and sweeps: then only
// the markers of the expired items are left, and once the clock passed
// the gap, nothing.
func (r *randomRun) sweepEnd() {
	ctx := context.Background()
	w := r.actors[0].w
	r.clock.t = r.clock.t.Add(3 * time.Hour)
	r.logf("end: sweeps, clock +3h")
	if err := w.Expire(ctx); err != nil {
		r.fail("end: expire: %v", err)
		return
	}
	if err := w.Orphans(ctx); err != nil {
		r.fail("end: orphans: %v", err)
		return
	}
	// Again: the marker pass now finds nothing left of the items
	// expired above (and those Orphans finished), and remembers that.
	if err := w.Expire(ctx); err != nil {
		r.fail("end: expire: %v", err)
		return
	}
	r.check()
	for _, key := range r.mem.Keys(r.keys.Root()) {
		if !strings.HasPrefix(key, r.keys.ExpiringRoot()) {
			r.fail("end: %s left after the sweeps", key)
		}
	}
	// A marker goes once nothing of its item was found on two looks a
	// gap apart, the first a gap after the item was found absent.
	for range 2 {
		r.clock.t = r.clock.t.Add(randomGap + time.Second)
		r.logf("end: sweeps, clock past the gap")
		if err := w.Expire(ctx); err != nil {
			r.fail("end: expire: %v", err)
			return
		}
		r.check()
	}
	if left := r.mem.Keys(r.keys.Root()); len(left) > 0 {
		r.fail("end: %q left after the gap", left)
	}
}
