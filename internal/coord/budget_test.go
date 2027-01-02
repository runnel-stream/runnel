package coord

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// What the runs of these tests reserve, with a window of 1000 bytes
// and segments of 1024: a stream and its reader for pipeline(...); for
// parNodes(...) also the parallel node's first replica and the sink's reader;
// and a connection for each node.
const (
	oneStream  = 1000 + 2*1024
	oneReader  = 1024 + (queuedChunks+2)*deliveryChunk
	oneRun     = oneStream + oneReader + 2*inboundBytes
	oneReplica = oneReader + oneStream // without its connection
	oneParRun  = oneStream + oneReplica + oneReader + 3*inboundBytes
)

// budgetEnv is an env of any number of runs (multiAuth) with room for
// budget bytes of them.
func budgetEnv(t *testing.T, budget int64, tune ...func(*Config)) *testEnv {
	return newTestEnv(t, nil, append([]func(*Config){func(c *Config) {
		c.Auth = multiAuth{}
		c.Topology = &multiTopology{}
		c.ProducerWindow = 1000
		c.RunBudget = budget
	}}, tune...)...)
}

// account returns the reserved bytes and how many runs wait.
func (e *testEnv) account() (reserved int64, waiting int) {
	return e.srv.budget.read(e.srv.cfg.Segment.Now())
}

// checkAccount checks that every held run reserves exactly what it reserved
// when it was loaded and one replica for each execution beyond a node's first.
func checkAccount(t *testing.T, srv *Server) {
	t.Helper()
	if srv.budget.total == 0 {
		return
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	for _, r := range srv.runs {
		r.mu.Lock()
		want := srv.cfg.reservation(r.topo)
		for _, n := range r.nodes {
			if p := n.par; p != nil {
				assert.Equal(t, max(p.workingLocked(), 1), 1+p.extra, "working replicas of %s", n.spec.ID)
				assert.Equal(t, max(p.connsLocked(), 1), 1+p.conns, "connections of %s", n.spec.ID)
				want += int64(p.extra)*p.replicaBytes() + int64(p.conns)*inboundBytes
			}
		}
		assert.Equal(t, want, r.room.bytes, "run %s", r.key.uid)
		r.mu.Unlock()
	}
}

// requireAccount waits for the account (a run gives back when its last session
// has ended) and checks that it is exactly what the held runs reserve.
func (e *testEnv) requireAccount(reserved int64, waiting int) {
	e.t.Helper()
	e.eventually(func() bool { r, _ := e.account(); return r == reserved }, "reserved")
	_, w := e.account()
	require.Equal(e.t, waiting, w, "waiting")
	e.srv.mu.Lock()
	defer e.srv.mu.Unlock()
	sum := int64(0)
	for _, r := range e.srv.runs {
		require.False(e.t, r.room.closed)
		sum += r.room.bytes
	}
	require.Equal(e.t, sum, reserved, "the account is not the sum of the held runs")
}

func (e *testEnv) load(run string) *testClient {
	e.t.Helper()
	c := dial(e.t, e.addr)
	c.hello(runToken(run, "src", 1), false)
	return c
}

func (e *testEnv) refused(run string) *wire.ErrorMsg {
	e.t.Helper()
	c := dial(e.t, e.addr)
	c.send(&wire.Hello{Token: runToken(run, "src", 1)})
	return c.expectError(wire.KindNoRoom)
}

func evictRun(t *testing.T, e *testEnv, run string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(t, e.srv.Evict(ctx, testNS, run))
}

func TestRunBudget(t *testing.T) {
	const mi = 1 << 20
	require.Zero(t, RunBudget(0, 256*mi), "no limit, no budget")
	stream, reader := Config{}.StreamBytes(), Config{}.ReaderBytes()
	require.EqualValues(t, 6*mi, stream, "window 3 MiB, and a segment of 1.5 MiB twice")
	require.EqualValues(t, 9*mi+mi/2, reader, "a segment of 8 MiB and 6 chunks of 256 KiB")
	// A tree of 10 nodes: 9 edges, each from an output of its own.
	tree := RunTopology{}
	for i := range 10 {
		n := NodeSpec{ID: fmt.Sprint(i), Mode: "replay"}
		if i > 0 {
			n.Input = &EdgeRef{Node: fmt.Sprint((i - 1) / 2), Port: fmt.Sprint(i)}
		}
		for _, c := range []int{2*i + 1, 2*i + 2} {
			if c < 10 {
				n.Outputs = append(n.Outputs, fmt.Sprint(c))
			}
		}
		tree.Nodes = append(tree.Nodes, n)
	}
	wide := Config{}.reservation(tree)
	require.EqualValues(t, 144*mi+mi/2, wide)
	for _, c := range []struct {
		limit, cache, streams, pairs, trees int64
	}{
		{2048 * mi, 256 * mi, 209, 76, 8},
		{1024 * mi, 256 * mi, 72, 26, 3},
		{512 * mi, 64 * mi, 36, 13, 1},
		{512 * mi, 256 * mi, 4, 1, 0},
	} {
		b := RunBudget(c.limit, c.cache)
		require.Equal(t, []int64{c.streams, c.pairs, c.trees}, []int64{b / stream, b / (stream + reader + 2*Config{}.SessionBytes()), b / wide}, "limit %d MiB", c.limit/mi)
	}
	require.EqualValues(t, 1, RunBudget(64*mi, 256*mi), "one run at a time, never unlimited")
}

func TestReservation(t *testing.T) {
	c := Config{}.withDefaults()
	const mi = 1 << 20
	require.EqualValues(t, 16*mi+mi/2, c.reservation(RunTopology{Nodes: pipeline(stream.ModeReplay)}))
	require.EqualValues(t, 17*mi+mi/2, c.reservation(RunTopology{Nodes: pipeline(stream.ModeCheckpoint)}), "four checkpoint states more")
	require.EqualValues(t, 6*mi+(2*3+3)*mi+2*(9*mi+mi/2)+3*mi/2, c.reservation(RunTopology{Nodes: parNodes(64, 100, "a", "b")}),
		"a parallel node reserves one replica, whatever it declares")
}

func TestRunWithoutRoomWaits(t *testing.T) {
	e := budgetEnv(t, 2*oneRun)
	e.load("a")
	e.load("b")
	e.requireAccount(2*oneRun, 0)

	msg := e.refused("c")
	require.Contains(t, msg.Message, WaitingForRoom)
	require.False(t, refusedForGood(msg.Kind))
	e.refused("c")
	e.requireAccount(2*oneRun, 1)
	require.Equal(t, msg.Message, e.srv.RunWaiting(testNS, "c"))
	require.Empty(t, e.srv.RunWaiting(testNS, "a"))

	// A run that is held is never refused, by another node or again.
	sink := dial(t, e.addr)
	sink.hello(runToken("a", "sink", 1), false)
	e.load("a")

	evictRun(t, e, "a")
	e.requireAccount(oneRun, 1)
	e.load("c")
	e.requireAccount(2*oneRun, 0)
	require.Empty(t, e.srv.RunWaiting(testNS, "c"))
}

func TestNoBudgetCountsNothing(t *testing.T) {
	e := budgetEnv(t, 0)
	for i := range 20 {
		e.load(fmt.Sprintf("r%d", i))
	}
	e.requireAccount(0, 0)
}

// TestEveryWayOutGivesBack: a run leaves memory by an eviction, a release,
// idleness, a move, a fence and the shutdown, and each gives back exactly
// what it reserved.
func TestEveryWayOutGivesBack(t *testing.T) {
	ctx := context.Background()
	own := newFakeOwnership()
	clock := newFakeClock()
	e := budgetEnv(t, 10*oneRun, func(c *Config) {
		c.Ownership = own
		c.IdleEvict = time.Minute
		c.idleSweep = time.Hour // the test sweeps
		c.idleNow = clock.Now
	})
	for name, leave := range map[string]func(){
		"evict":   func() { evictRun(t, e, "r") },
		"release": func() { require.NoError(t, e.srv.Release(ctx, testNS, "r", nil)) },
		"move":    func() { own.move("r", "other:1"); require.Equal(t, 1, reassign(t, e.srv)) },
		"all":     func() { require.Equal(t, 1, e.srv.EvictAll(ctx)) },
		"fence":   func() { r := e.srv.lookupRun(testNS, "r"); r.fence(); r.fence(); <-r.evict(nil) },
	} {
		t.Run(name, func(t *testing.T) {
			own.mu.Lock()
			delete(own.others, "r")
			own.mu.Unlock()
			e.srv.mu.Lock()
			clear(e.srv.released)
			e.srv.mu.Unlock()
			e.load("r")
			e.requireAccount(oneRun, 0)
			leave()
			e.requireAccount(0, 0)
		})
	}
	t.Run("idle", func(t *testing.T) {
		c := e.load("i")
		c.close()
		e.eventually(func() bool { st, _ := e.srv.NodeStatus(testNS, "i", "src"); return !st.Connected }, "session ended")
		clock.Advance(2 * time.Minute)
		e.eventually(func() bool { e.srv.evictIdle(); return !e.heldRun("i") }, "idle run evicted")
		e.requireAccount(0, 0)
	})
	t.Run("shutdown", func(t *testing.T) {
		e.load("s")
		e.requireAccount(oneRun, 0)
		old := e.srv
		e.restart()
		require.Zero(t, old.budget.reserved)
	})
}

// failingTopology fails or changes the runs it is asked for by name.
type failingTopology struct{ multiTopology }

func (f *failingTopology) Get(ctx context.Context, ns, run string) (RunTopology, error) {
	topo, err := f.multiTopology.Get(ctx, ns, run)
	switch run {
	case "unavailable":
		return RunTopology{}, ErrUnavailable
	case "ended":
		topo.Ended = true
	case "invalid":
		topo.Nodes[0].Mode = "nonsense"
	}
	return topo, err
}

func TestFailedLoadReservesNothing(t *testing.T) {
	e := budgetEnv(t, 10*oneRun, func(c *Config) { c.Topology = &failingTopology{} })
	for run, kind := range map[string]string{"unavailable": wire.KindStore, "ended": wire.KindAuth, "invalid": wire.KindAuth} {
		c := dial(t, e.addr)
		c.send(&wire.Hello{Token: runToken(run, "src", 1)})
		c.expectError(kind)
	}
	e.requireAccount(0, 0)
}

// TestConcurrentLoadsReserveOnce: every node of a run asks at once, and one
// reservation is made.
func TestConcurrentLoadsReserveOnce(t *testing.T) {
	gate := make(chan struct{})
	e := budgetEnv(t, 10*oneRun, func(c *Config) { c.Topology = &multiTopology{gate: gate} })
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, err := e.srv.run(context.Background(), testNS, "r", time.Time{})
			require.NoError(t, err)
		})
	}
	close(gate)
	wg.Wait()
	e.requireAccount(oneRun, 0)
}

// TestRunLargerThanTheBudgetLoadsAlone: when no other run is held, and then
// none is loaded beside it.
func TestRunLargerThanTheBudgetLoadsAlone(t *testing.T) {
	e := budgetEnv(t, oneRun-1)
	e.load("a")
	e.refused("b")
	evictRun(t, e, "a")
	e.requireAccount(0, 1)
	e.load("b")
	e.requireAccount(oneRun, 0)
	e.refused("c")
}

// line is the account alone, with runs of several namespaces.
type line struct {
	t *testing.T
	*runBudget
	now  time.Time
	runs map[runKey]*roomAccount
}

func newLine(t *testing.T, total int64) *line {
	return &line{t: t, runBudget: &runBudget{total: total}, now: time.Unix(0, 0), runs: map[runKey]*roomAccount{}}
}

// ask is a HELLO of run uid of ns; true once it is admitted.
func (l *line) ask(ns, uid string, need int64) bool {
	l.t.Helper()
	a, full := l.admit(runKey{ns, uid}, need, l.now, true)
	require.Equal(l.t, a == nil, full != nil)
	if a != nil {
		l.runs[runKey{ns, uid}] = a
	}
	sum := int64(0)
	for _, n := range l.held {
		sum += n
	}
	require.Equal(l.t, sum, l.reserved)
	return a != nil
}

func (l *line) leave(ns, uid string) {
	l.close(l.runs[runKey{ns, uid}])
	delete(l.runs, runKey{ns, uid})
}

// leaveAny ends one run of ns, if it holds any.
func (l *line) leaveAny(ns string) {
	uid := ""
	for k := range l.runs {
		if k.ns == ns && (uid == "" || k.uid < uid) {
			uid = k.uid
		}
	}
	if uid != "" {
		l.leave(ns, uid)
	}
}

// TestLargeRunOfItsOwnHoldsNothingBack: what fits is loaded, whatever older
// runs of the same namespace wait for. A run whose shims are gone is forgotten.
func TestLargeRunOfItsOwnHoldsNothingBack(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "held", 6))
	require.False(t, l.ask("a", "large", 8))
	require.True(t, l.ask("a", "small", 2))
	l.leave("a", "held")
	require.True(t, l.ask("a", "large", 8))
	require.False(t, l.ask("a", "gone", 9))
	l.now = l.now.Add(roomWaitFor + time.Second)
	l.expireLocked(l.now)
	require.Empty(t, l.waiting)
}

// The three scenarios of the review, in which the oldest waiting run of a
// namespace stood for all of them.

// Of a's runs one is above its share; the other claims its room from b, which
// keeps replacing small runs.
func TestSmallRunBehindALargeOneIsLoaded(t *testing.T) {
	l := newLine(t, 100)
	for i := range 10 {
		require.True(t, l.ask("b", fmt.Sprint(i), 10))
	}
	require.False(t, l.ask("a", "60", 60))
	require.False(t, l.ask("a", "10", 10))
	l.leave("b", "0")
	require.False(t, l.ask("b", "10", 10), "above its share, and a claims")
	require.False(t, l.ask("a", "60", 60))
	require.True(t, l.ask("a", "10", 10))
}

// b holds 20 for ever, so a's run of 90 never fits. a's others and its
// replicas get the free 80.
func TestRunThatNeverFitsHoldsNothingBack(t *testing.T) {
	l := newLine(t, 100)
	require.True(t, l.ask("b", "endless", 20))
	require.False(t, l.ask("a", "90", 90))
	require.True(t, l.ask("a", "5", 5))
	require.True(t, l.grow(l.runs[runKey{"a", "5"}], 5, l.now, replicaCall))
	require.True(t, l.ask("b", "more", 40), "above its share of 50: 90 claims nothing")
	require.True(t, l.ask("a", "more", 30))
}

// b holds 60 for ever, 10 above its share, and a waits for 50, its share. The
// free 40 are kept from b: they are a's, for when 10 of b's 60 end. That b's
// never do cannot be known. Others get them, a's smaller runs too.
func TestClaimKeepsOthersToTheirShare(t *testing.T) {
	l := newLine(t, 100)
	require.True(t, l.ask("b", "endless", 60))
	require.False(t, l.ask("a", "50", 50))
	require.False(t, l.ask("b", "5", 5), "above its share while a claims its own")
	require.True(t, l.ask("a", "5", 5))
	require.True(t, l.ask("b", "5", 5), "a's run of 50 is above its share now")
	require.True(t, l.ask("c", "20", 20))
}

// TestFloodIsHeldToItsShare: namespace a has the whole budget while it is
// alone. Once b waits, a gets nothing above its share however much it asks,
// and b is granted up to its own as a's runs end.
func TestFloodIsHeldToItsShare(t *testing.T) {
	l := newLine(t, 10)
	next := 0
	flood := func() {
		for range 50 {
			l.ask("a", fmt.Sprint(next), 1)
			next++
		}
	}
	flood()
	require.EqualValues(t, 10, l.held["a"], "the whole budget for one namespace")
	for i := range 5 {
		uid := fmt.Sprint(i)
		require.False(t, l.ask("b", uid, 1))
		l.leaveAny("a")
		flood()
		require.True(t, l.ask("b", uid, 1), "the room that became free")
	}
	require.EqualValues(t, 5, l.held["b"])
	// At equal shares a's ended runs are replaced by its own again.
	require.False(t, l.ask("b", "above", 1))
	l.leaveAny("a")
	require.False(t, l.ask("b", "above", 1), "a is below its share and waits")
	uid := l.waiting[slices.IndexFunc(l.waiting, func(w *roomWaiter) bool { return w.key.ns == "a" })].key.uid
	require.True(t, l.ask("a", uid, 1))
}

// TestWaiterWithinItsShareIsGranted: a run of nearly half the budget gets in
// once the excess of the other namespace has drained, whatever small runs and
// replicas that one keeps asking for.
func TestWaiterWithinItsShareIsGranted(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("b", "wide", 1))
	wide := l.runs[runKey{"b", "wide"}]
	require.True(t, l.grow(wide, 9, l.now, replicaCall))
	require.False(t, l.ask("a", "large", 5))
	for range 5 {
		require.False(t, l.ask("a", "large", 5))
		l.shrink(wide, 1)
		require.False(t, l.grow(wide, 1, l.now, replicaCall), "above its share")
		require.False(t, l.ask("b", "small", 1), "above its share")
	}
	require.True(t, l.ask("a", "large", 5))
}

// TestEndlessExcessBlocksNobodyElse: c holds more than its share for ever.
// The others share what is left, each up to its share; what c holds above its
// own is not taken back.
func TestEndlessExcessBlocksNobodyElse(t *testing.T) {
	l := newLine(t, 12)
	require.True(t, l.ask("c", "endless", 6))
	require.True(t, l.ask("a", "1", 3))
	require.True(t, l.ask("b", "1", 3))
	require.False(t, l.ask("a", "2", 1))
	require.False(t, l.ask("b", "2", 1), "within its share of 4, but c holds the room")
	l.leave("a", "1")
	require.True(t, l.ask("b", "2", 1), "its share")
	require.False(t, l.ask("b", "3", 1), "above it while a waits")
	require.True(t, l.ask("a", "2", 1))
}

// TestRunsAboveTheShareDoNotBlockEachOther: runs that each fit the budget and
// exceed their namespace's share are granted one after the other, whichever
// asks first when there is room, and their message says why they wait.
func TestRunsAboveTheShareDoNotBlockEachOther(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("c", "r", 6))
	require.False(t, l.ask("a", "r", 6))
	require.False(t, l.ask("b", "r", 6))
	require.Contains(t, l.waiting[1].err.Error(), "exceeds the namespace's share")
	l.leave("c", "r")
	require.Zero(t, l.reserved)
	require.True(t, l.ask("b", "r", 6), "on an empty coordinator")
	require.False(t, l.ask("a", "r", 6))
	l.leave("b", "r")
	require.True(t, l.ask("a", "r", 6))
}

// TestLargeWaiterHoldsNoRoomItCannotUse: beside a run that never ends, a run
// that asks for the whole budget never fits. A younger run of a third
// namespace, above its share too, gets the free room.
func TestLargeWaiterHoldsNoRoomItCannotUse(t *testing.T) {
	l := newLine(t, 12)
	require.True(t, l.ask("c", "endless", 1))
	require.False(t, l.ask("a", "all", 12))
	require.True(t, l.ask("b", "r", 6), "above its share of 4, and it fits")
	require.True(t, l.grow(l.runs[runKey{"b", "r"}], 5, l.now, replicaCall))
	require.False(t, l.ask("a", "all", 12))
}

// TestOversizedRunHoldsNothingBack: a namespace that holds nothing waits with
// a run larger than the budget. Everyone else gets the free room as if it did
// not; it is granted alone.
func TestOversizedRunHoldsNothingBack(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("b", "held", 1))
	require.False(t, l.ask("a", "huge", 11))
	require.False(t, l.ask("a", "huge2", 50))
	msg := l.waiting[0].err.Error()
	require.Contains(t, msg, "only when the coordinator is otherwise empty")
	require.Contains(t, msg, "raise the coordinator's memory limit")
	require.True(t, l.ask("b", "more", 5))
	require.True(t, l.grow(l.runs[runKey{"b", "held"}], 2, l.now, replicaCall))
	require.True(t, l.ask("a", "small", 2), "its own namespace's")
	require.False(t, l.ask("c", "later", 1))
	for _, k := range []runKey{{"b", "held"}, {"b", "more"}, {"a", "small"}} {
		require.False(t, l.ask("a", "huge", 11), "the coordinator is not empty")
		l.leave(k.ns, k.uid)
	}
	require.False(t, l.ask("a", "huge", 11), "c claims its room")
	require.True(t, l.ask("c", "later", 1))
	l.leave("c", "later")
	require.True(t, l.ask("a", "huge", 11))
}

// TestFairShareAtRandom drives many namespaces with random requests, replicas
// and endings. Every decision is checked against the rule, worked out here
// from the account; and now and then a run within its share is followed:
// while the others keep asking, it is granted once what they hold above their
// shares has ended.
func TestFairShareAtRandom(t *testing.T) {
	const total = 100
	for seed := range uint64(300) {
		rng := rand.New(rand.NewPCG(seed, 1))
		l, next := newLine(t, total), 0
		names := strings.Split("abcdefgh", "")[:2+rng.IntN(7)]
		// state is the share with ns active, and whether a run of another
		// namespace claims room within its own.
		state := func(ns string) (share int64, claimed bool) {
			active := map[string]bool{ns: true}
			for o := range l.held {
				active[o] = true
			}
			for _, w := range l.waiting {
				if w.err.need <= total {
					active[w.key.ns] = true
				}
			}
			share = total / int64(len(active))
			for _, w := range l.waiting {
				claimed = claimed || (w.key.ns != ns && l.held[w.key.ns]+w.err.need <= share)
			}
			return share, claimed
		}
		// decided checks one decision for n more, with before held in all.
		decided := func(ns string, n int64, ok bool, before, share int64, claimed bool) {
			fits := before+n <= total || (n > total && before == 0)
			with := l.held[ns] + n
			if ok {
				with -= n
			}
			require.Equal(t, fits && (with <= share || !claimed), ok, "seed %d: %s asks for %d", seed, ns, n)
			require.True(t, l.reserved <= total || len(l.runs) == 1, "seed %d: %d reserved", seed, l.reserved)
		}
		ask := func(ns, uid string, n int64) bool {
			share, claimed := state(ns)
			before := l.reserved
			ok := l.ask(ns, uid, n)
			decided(ns, n, ok, before, share, claimed)
			return ok
		}
		// step is one thing any namespace but skip does.
		step := func(skip string) {
			ns := names[rng.IntN(len(names))]
			if ns == skip {
				return
			}
			switch rng.IntN(4) {
			case 0:
				need := 1 + rng.Int64N(30)
				if rng.IntN(10) == 0 {
					need = 1 + rng.Int64N(total+20)
				}
				next++
				ask(ns, fmt.Sprint(next), need)
			case 1:
				if len(l.waiting) > 0 {
					if w := l.waiting[rng.IntN(len(l.waiting))]; w.key.ns != skip {
						ask(w.key.ns, w.key.uid, w.err.need)
					}
				}
			case 2:
				for k, a := range l.runs {
					if k.ns == ns {
						share, claimed := state(ns)
						n, before := 1+rng.Int64N(5), l.reserved
						decided(ns, n, l.grow(a, n, l.now, replicaCall), before, share, claimed)
						break
					}
				}
			case 3:
				l.leaveAny(ns)
			}
		}
		for range 300 {
			step("")
			if rng.IntN(30) > 0 {
				continue
			}
			// Follow a run that is within its share whoever becomes active.
			i := slices.IndexFunc(l.waiting, func(w *roomWaiter) bool { return w.err.need <= total/int64(len(names))-l.held[w.key.ns] })
			if i < 0 {
				continue
			}
			w := l.waiting[i]
			releases := 0
			for !ask(w.key.ns, w.key.uid, w.err.need) {
				over := false
				share, _ := state(w.key.ns)
				for _, ns := range names {
					if ns != w.key.ns && l.held[ns] > share {
						l.leaveAny(ns)
						over = true
						releases++
						break
					}
				}
				require.True(t, over, "seed %d: refused within its share though nobody holds more than theirs", seed)
				require.Less(t, releases, 2*total)
				for range 10 {
					if rng.IntN(4) > 0 { // the others go on asking
						step(w.key.ns)
					}
				}
			}
		}
		for k := range l.runs {
			l.leave(k.ns, k.uid)
		}
		require.Zero(t, l.reserved)
		require.Empty(t, l.held)
	}
}

// TestWaitingLineIsBounded, per namespace and in total; a namespace that
// comes when the line is full still gets a place.
func TestWaitingLineIsBounded(t *testing.T) {
	l := newLine(t, 1)
	require.True(t, l.ask("held", "r", 1))
	for ns := range maxWaiting/maxWaitingPerNamespace + 5 {
		for i := range maxWaitingPerNamespace + 50 {
			require.False(t, l.ask(fmt.Sprint(ns), fmt.Sprint(i), 1))
		}
		count := map[string]int{}
		for _, w := range l.waiting {
			count[w.key.ns]++
			require.LessOrEqual(t, count[w.key.ns], maxWaitingPerNamespace)
		}
		require.LessOrEqual(t, len(l.waiting), maxWaiting)
		require.Positive(t, count[fmt.Sprint(ns)])
	}
	require.Len(t, l.waiting, maxWaiting)
}

// TestReplicasGiveWay: one more working replica above the share waits behind the
// runs of other namespaces that are within theirs.
func TestReplicasGiveWay(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 2))
	require.True(t, l.ask("b", "r", 1))
	wide := l.runs[runKey{"b", "r"}]
	require.True(t, l.grow(wide, 6, l.now, replicaCall))
	require.False(t, l.ask("a", "next", 3))
	require.False(t, l.grow(wide, 1, l.now, replicaCall), "above its share")
	l.shrink(wide, 2)
	require.True(t, l.ask("a", "next", 3))

	require.False(t, l.ask("a", "third", 1))
	l.shrink(wide, 2)
	require.True(t, l.grow(wide, 1, l.now, replicaCall), "within its share")
	require.False(t, l.ask("b", "second", 5))
	require.True(t, l.grow(wide, 1, l.now, replicaCall), "a run of its own does not hold it back")

	l.leave("b", "r")
	l.close(wide)
	l.shrink(wide, 1)
	require.False(t, l.grow(wide, 1, l.now, replicaCall), "the run left memory")
	require.EqualValues(t, 5, l.reserved)
}

// twoSpaces serves the runs of any namespace; a token is
// "<namespace>/<token of multiAuth>".
type twoSpaces struct{ multiTopology }

func (*twoSpaces) Authenticate(ctx context.Context, tok string) (Identity, error) {
	ns, rest, _ := strings.Cut(tok, "/")
	id, err := multiAuth{}.Authenticate(ctx, rest)
	id.Namespace = ns
	return id, err
}

func (s *twoSpaces) Get(ctx context.Context, ns, run string) (RunTopology, error) {
	t, err := s.multiTopology.Get(ctx, testNS, run)
	t.Namespace = ns
	return t, err
}

// TestFloodedCoordinatorAdmitsTheOtherNamespace: over connections, with the
// line full of one namespace's runs.
func TestFloodedCoordinatorAdmitsTheOtherNamespace(t *testing.T) {
	e := budgetEnv(t, 2*oneRun, func(c *Config) { c.Auth, c.Topology = &twoSpaces{}, &twoSpaces{} })
	ask := func(ns, run string) bool {
		c := dial(t, e.addr)
		c.send(&wire.Hello{Token: ns + "/" + runToken(run, "src", 1)})
		defer c.close()
		switch m := c.recv().(type) {
		case *wire.HelloAck:
			return true
		case *wire.ErrorMsg:
			require.Equal(t, wire.KindNoRoom, m.Kind)
		}
		return false
	}
	require.True(t, ask("a", "r0"))
	require.True(t, ask("a", "r1"))
	for i := range maxWaitingPerNamespace + 10 {
		require.False(t, ask("a", fmt.Sprintf("r%d", i+2)))
	}
	require.False(t, ask("b", "r"))
	require.NotEmpty(t, e.srv.RunWaiting("b", "r"))
	require.NoError(t, e.srv.Evict(context.Background(), "a", "r0"))
	e.eventually(func() bool { r, _ := e.account(); return r == oneRun }, "given back")
	require.False(t, ask("a", "r2"), "above its share while b waits")
	require.True(t, ask("b", "r"))
}

// TestReportTakesNoPlace: a replica failure reported for a run without room
// is answered ErrNoRoom, and neither puts the run in the line nor keeps its
// place there.
func TestReportTakesNoPlace(t *testing.T) {
	clock := newFakeClock()
	e := budgetEnv(t, oneRun, func(c *Config) { c.Segment.Now = clock.Now })
	e.load("a")
	report := func(run string) {
		_, err := e.srv.ReplicaFailed(context.Background(), testNS, run, "src", 0, 1, 1, "", false)
		require.ErrorIs(t, err, ErrNoRoom)
		require.NotErrorIs(t, err, ErrUnavailable)
	}
	report("b")
	e.requireAccount(oneRun, 0)
	e.refused("b")
	clock.Advance(roomWaitFor - time.Second)
	report("b")
	e.requireAccount(oneRun, 1)
	clock.Advance(2 * time.Second)
	e.requireAccount(oneRun, 0)
}

// TestReportOfARunThatMayNotStay: the run was evicted and its only pod died, so
// nothing but the operator's reports asks for it. It is above its namespace's
// share and another namespace claims room, so a HELLO is refused; the reports
// are answered all the same, from free room that is given back after them.
func TestReportOfARunThatMayNotStay(t *testing.T) {
	e := parBudgetEnv(t, 1, func(c *Config) { c.RunBudget += 10 })
	b := &e.srv.budget
	holder, _ := b.admit(runKey{"c", "r"}, b.total, e.srv.cfg.Segment.Now(), true)
	_, full := b.admit(runKey{"b", "r"}, 5, e.srv.cfg.Segment.Now(), true)
	require.NotNil(t, full)
	_, err := e.replicaFailed(0, 1, 1, "x")
	require.ErrorIs(t, err, ErrNoRoom, "nothing is free")
	b.close(holder)

	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: rtok(0, 1)})
	c.expectError(wire.KindNoRoom)
	e.srv.budget.forget(func(k runKey) bool { return k.ns == testNS })
	var wg sync.WaitGroup
	answered := make([]error, 8)
	for i := range answered {
		wg.Go(func() { _, answered[i] = e.replicaFailed(i, 1, 1, "x") })
	}
	wg.Wait()
	some := false
	for _, err := range answered {
		some = some || err == nil
		if err != nil {
			require.ErrorIs(t, err, ErrNoRoom, "never a sign of a sick coordinator")
		}
	}
	require.True(t, some)
	e.eventually(func() bool { return !e.heldRun(testRun) }, "the run left again")
	e.requireAccount(0, 1)
}

// TestBrokenNodeGivesBackItsReplicas: the leases of replicas that are gone
// lapse on a broken node too, and their memory, which was kept for them with
// their connections', is given back.
func TestBrokenNodeGivesBackItsReplicas(t *testing.T) {
	clk := newFakeClock()
	e := parBudgetEnv(t, 3, withClock(clk), func(c *Config) { c.BatchLeaseGrace = 30 * time.Second })
	source(t, e, payload(800, 1), true)
	for i := range 3 {
		r := dialReplica(t, e, i, 1)
		r.take()
		r.close()
	}
	e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == 0 }, "sessions ended")
	e.requireAccount(oneParRun+2*(oneReplica+inboundBytes), 0)
	r := e.srv.lookupRun(testNS, testRun)
	p := r.nodes[parNode].par
	r.mu.Lock()
	p.broken = errMsg(wire.KindStore, "broken")
	r.mu.Unlock()
	clk.Advance(31 * time.Second)
	e.requireAccount(oneParRun, 0)
}

// TestMemoryIsGivenBackAfterTheSessions: a fenced run is forgotten at once, and
// reserves until its sessions, which hold its frames, have ended.
func TestMemoryIsGivenBackAfterTheSessions(t *testing.T) {
	e := budgetEnv(t, 2*oneRun)
	e.load("r")
	r := e.srv.lookupRun(testNS, "r")
	r.sessionStarted() // one that is slow to end
	r.fence()
	require.False(t, e.heldRun("r"))
	e.eventually(func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.torn && r.live == 1 }, "torn down")
	reserved, _ := e.account()
	require.EqualValues(t, oneRun, reserved)
	r.sessionEnded(time.Now())
	e.requireAccount(0, 0)
}

// parBudgetEnv has one run of a parallel node with room for working replicas,
// connected.
func parBudgetEnv(t *testing.T, working int64, tune ...func(*Config)) *testEnv {
	return parEnv(t, parNodes(8, 100), append([]func(*Config){func(c *Config) {
		c.ProducerWindow = 1000
		c.RunBudget = oneParRun + (working-1)*(oneReplica+inboundBytes)
	}}, tune...)...)
}

// TestReplicasWaitForRoom: of four replicas only two are handed a batch; the
// others wait, get theirs as batches end, and the node completes. At the end
// only what the run reserved when it was loaded is left.
func TestReplicasWaitForRoom(t *testing.T) {
	e := parBudgetEnv(t, 2, func(c *Config) { c.RunBudget += 2 * inboundBytes })
	source(t, e, payload(800, 1), true)
	reps := make([]*replicaClient, 4)
	batches := make([]*wire.Batch, 4)
	for i := range reps {
		reps[i] = dialReplica(t, e, i, 1)
		if i < 2 {
			batches[i] = reps[i].take()
			continue
		}
		reps[i].ready()
		reps[i].expectNothing()
	}
	const connected = oneParRun + 3*inboundBytes
	e.requireAccount(connected+oneReplica, 0)
	// Each batch that ends lets one waiting replica work.
	reps[0].run(batches[0])
	batches[2] = reps[2].expectBatch()
	reps[1].run(batches[1])
	batches[3] = reps[3].expectBatch()
	e.requireAccount(connected+oneReplica, 0)
	reps[2].run(batches[2])
	reps[3].run(batches[3])
	e.eventually(func() bool { r, _ := e.account(); return r == connected }, "given back")
}

// TestReplicaConnectionsAreCounted: every connected replica has its frame
// reserved, working or not; one without room for it is told to try again, and
// gets in when another has left.
func TestReplicaConnectionsAreCounted(t *testing.T) {
	e := parBudgetEnv(t, 1, func(c *Config) { c.RunBudget += inboundBytes + 10 })
	source(t, e, payload(800, 1), false)
	a := dialReplica(t, e, 0, 1)
	e.requireAccount(oneParRun, 0)
	dialReplica(t, e, 1, 1)
	e.requireAccount(oneParRun+inboundBytes, 0)
	dialReplica(t, e, 1, 1) // in place of its own
	e.requireAccount(oneParRun+inboundBytes, 0)
	c := dial(t, e.addr)
	c.send(&wire.Hello{Token: rtok(2, 1)})
	require.Contains(t, c.expectError(wire.KindNoRoom).Message, WaitingForRoom)
	a.close()
	e.requireAccount(oneParRun, 0)
	dialReplica(t, e, 2, 1)
	e.requireAccount(oneParRun+inboundBytes, 0)
	checkAccount(t, e.srv)
}

// TestClaimWithoutRoom: after a take-over the replicas that hold batches
// claim them; one without room is told to try again and gets its batch back
// once there is.
func TestClaimWithoutRoom(t *testing.T) {
	e := parBudgetEnv(t, 2)
	source(t, e, payload(800, 1), true)
	a, b := dialReplica(t, e, 0, 1), dialReplica(t, e, 1, 1)
	ba, bb := a.take(), b.take()
	e.cfg.RunBudget = oneParRun + inboundBytes
	e.restart()
	claim := func(slot int, h *wire.Batch) *replicaClient {
		r := dialReplica(t, e, slot, 1)
		r.send(&wire.Ready{Seq: h.Seq, Held: &wire.Held{Start: h.Start, End: h.End, Seq: h.Seq, InputReceived: h.InputFrom}})
		return r
	}
	a = claim(0, ba)
	require.Equal(t, ba.Start, a.expectBatch().Start)
	claim(1, bb).expectError(wire.KindNoRoom)
	a.run(ba)
	e.eventually(func() bool { r, _ := e.account(); return r == oneParRun }, "given back")
	require.Equal(t, bb.Start, claim(1, bb).expectBatch().Start)
}

// again is slot's HELLO after it lost its connection; nil when it is refused.
func again(t *testing.T, e *testEnv, slot int) *replicaClient {
	t.Helper()
	r := &replicaClient{testClient: dial(t, e.addr), tok: rtok(slot, 1), ports: []string{"output"}}
	r.send(&wire.Hello{Token: r.tok, Reconnect: true})
	switch m := r.recv().(type) {
	case *wire.HelloAck:
		return r
	case *wire.ErrorMsg:
		require.Equal(t, wire.KindNoRoom, m.Kind)
	}
	return nil
}

func (r *replicaClient) claimHeld(h *wire.Batch) {
	r.seq = h.Seq
	r.send(&wire.Ready{Seq: h.Seq, Held: &wire.Held{Start: h.Start, End: h.End, Seq: h.Seq, InputReceived: h.InputFrom}})
}

// TestReplicaKeepsItsConnection: one that lost its connection in the middle of a
// batch finds room again, whoever asked meanwhile.
func TestReplicaKeepsItsConnection(t *testing.T) {
	for _, others := range []int{0, 1} { // connected beside it, with no room for more
		t.Run(fmt.Sprint(others), func(t *testing.T) {
			e := parBudgetEnv(t, 1, func(c *Config) { c.RunBudget += int64(others) * inboundBytes })
			source(t, e, payload(800, 1), true)
			a := dialReplica(t, e, 0, 1)
			b := a.take()
			for i := range others {
				dialReplica(t, e, 1+i, 1)
			}
			a.close()
			e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == others }, "its session ended")
			require.Nil(t, again(t, e, 5), "no room but for the one that works")
			checkAccount(t, e.srv)
			a = again(t, e, 0)
			require.NotNil(t, a)
			a.claimHeld(b)
			require.Equal(t, b.Start, a.expectBatch().Start)
			a.run(b)
			a.close()
			// The account alone does not show it: the first connection is the run's own.
			e.eventually(func() bool { return len(e.parStatus().Parallel.Connected) == others }, "its session ended again")
			e.requireAccount(oneParRun+int64(max(others-1, 0))*inboundBytes, 0)
			require.NotNil(t, again(t, e, 5), "the batch is done")
			checkAccount(t, e.srv)
		})
	}
}

// TestTakeoverPrefersWhoHoldsABatch: after a take-over with room for one
// replica the idle ones connect first; the one that holds a batch gets the
// place of one of them, and neither its batch nor the memory for it goes to
// another.
func TestTakeoverPrefersWhoHoldsABatch(t *testing.T) {
	e := parBudgetEnv(t, 1)
	source(t, e, payload(800, 1), true)
	holder := dialReplica(t, e, 0, 1)
	b := holder.take()
	e.restart()
	idle := again(t, e, 1)
	require.NotNil(t, idle)
	idle.ready()
	idle.expectNothing()
	holder = again(t, e, 0)
	require.NotNil(t, holder)
	idle.expectError(wire.KindNoRoom)
	require.Nil(t, again(t, e, 1), "it is known to hold nothing")
	checkAccount(t, e.srv)
	holder.claimHeld(b)
	require.Equal(t, b.Start, holder.expectBatch().Start)
	holder.run(b)
	checkAccount(t, e.srv)
}

// TestTakeoverKeepsRoomForTheBatch: with room for two connections but one
// working replica, the idle one that comes first is handed no new batch while
// another may come back to its own, and is once that one has its room or the
// hold-back is over.
func TestTakeoverKeepsRoomForTheBatch(t *testing.T) {
	clk := newFakeClock()
	e := parBudgetEnv(t, 1, withClock(clk), func(c *Config) { c.RunBudget += inboundBytes; c.BatchLeaseGrace = 30 * time.Second })
	source(t, e, payload(800, 1), true)
	b := dialReplica(t, e, 0, 1).take()
	e.restart()
	idle := again(t, e, 1)
	idle.ready()
	idle.expectNothing()
	holder := again(t, e, 0)
	require.NotNil(t, holder)
	holder.claimHeld(b)
	require.Equal(t, b.Start, holder.expectBatch().Start)
	holder.run(b)
	idle.expectBatch()

	e.restart() // idle now holds one, and does not come back
	holder = again(t, e, 0)
	holder.ready()
	holder.expectNothing()
	clk.Advance(31 * time.Second)
	holder.expectBatch()
}

// TestWaitingRunForgotten: a waiting run that is released or moves away
// stops waiting here.
func TestWaitingRunForgotten(t *testing.T) {
	own := newFakeOwnership()
	e := budgetEnv(t, oneRun, func(c *Config) { c.Ownership = own })
	e.load("a")
	e.refused("released")
	e.refused("moved")
	e.requireAccount(oneRun, 2)
	require.NoError(t, e.srv.Release(context.Background(), testNS, "released", nil))
	own.move("moved", "other:1")
	require.Zero(t, reassign(t, e.srv))
	e.requireAccount(oneRun, 0)
}

func TestBudgetMetrics(t *testing.T) {
	m, collect := testMetrics(t)
	e := budgetEnv(t, oneRun+5, withMetrics(m))
	e.load("a")
	e.refused("b")
	rm := collect()
	for name, want := range map[string]int64{metricBudget: oneRun + 5, metricReserved: oneRun, metricRunsWaiting: 1} {
		got, ok := value(rm, name)
		require.True(t, ok, name)
		require.Equal(t, want, got, name)
	}
	got, _ := value(rm, metricHellos, attrOutcome, helloRetry)
	require.EqualValues(t, 1, got)
}

// TestManyRunsOnASmallBudget: 40 runs at once with room for 3. What is
// reserved never exceeds the budget, and every run writes its stream and
// ends.
func TestManyRunsOnASmallBudget(t *testing.T) {
	const runs, budget = 40, 3*oneRun + oneRun/2
	e := budgetEnv(t, budget)
	stop, watched := make(chan struct{}), make(chan struct{})
	var most int64
	go func() {
		defer close(watched)
		for {
			now, _ := e.srv.budget.read(e.srv.cfg.Segment.Now())
			most = max(most, now)
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Microsecond):
			}
		}
	}()
	// connect asks until the run is loaded, as a shim does.
	connect := func(run string) (*testClient, *wire.HelloAck) {
		for {
			c := dial(t, e.addr)
			c.send(&wire.Hello{Token: runToken(run, "src", 1)})
			switch m := c.recv().(type) {
			case *wire.HelloAck:
				return c, m
			case *wire.ErrorMsg:
				if m.Kind != wire.KindNoRoom {
					t.Errorf("run %s: %s: %s", run, m.Kind, m.Message)
					return nil, nil
				}
				c.close()
				time.Sleep(time.Duration(1+rand.IntN(3)) * time.Millisecond)
			}
		}
	}
	var wg sync.WaitGroup
	for i := range runs {
		wg.Go(func() {
			run := fmt.Sprintf("r%d", i)
			c, ack := connect(run)
			if c == nil {
				return
			}
			c.waitWindow(ack.Outputs[0].ID, 1000)
			data := payload(900, byte(i))
			c.sendData(out, 0, data)
			c.send(&wire.EOS{Port: out, Bytes: uint64(len(data))})
			c.waitAck(out, uint64(len(data)))
			c.close()
			if err := e.srv.Release(context.Background(), testNS, run, nil); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(stop)
	<-watched
	require.LessOrEqual(t, most, int64(budget))
	require.Positive(t, most)
	e.requireAccount(0, 0)
}
