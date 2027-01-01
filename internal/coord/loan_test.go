package coord

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// lend is a loan of n to the run uid of ns, or nil. Its back does nothing
// unless given.
func (l *line) lend(ns, uid string, n int64, back ...func()) *loan {
	f := func() {}
	if len(back) > 0 {
		f = back[0]
	}
	return l.borrow(l.runs[runKey{ns, uid}], n, l.now, f)
}

func TestLoansUseOnlyWhatIsFree(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 4))
	first := l.lend("a", "r", 5)
	require.NotNil(t, first)
	require.Nil(t, l.lend("a", "r", 2))
	second := l.lend("a", "r", 1)
	require.NotNil(t, second)
	l.repay(second)
	l.repay(second)
	require.EqualValues(t, 5, l.lent)
	l.leave("a", "r")
	require.Zero(t, l.lent, "a run that leaves gives its loans back")
	l.repay(first)
	require.Zero(t, l.lent)
	require.Empty(t, l.lentTo)
}

// TestLoansGiveWayToRuns: a waiting run that the lent room would admit has it
// asked back, and nobody borrows until it is loaded or stops asking. One that
// would not fit anyway stops no loan.
func TestLoansGiveWayToRuns(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 4))
	asked := make(chan struct{}, 10)
	lo := l.lend("a", "r", 5, func() { asked <- struct{}{} })
	require.False(t, l.ask("b", "large", 7))
	require.False(t, l.due(lo, l.now), "what is lent would not admit it")

	require.False(t, l.ask("b", "r", 3))
	<-asked
	require.True(t, l.due(lo, l.now))
	require.Nil(t, l.lend("a", "r", 1))
	l.repay(lo)
	require.Nil(t, l.lend("a", "r", 4), "the room is kept for the one that waits")
	require.True(t, l.ask("b", "r", 3))
	require.NotNil(t, l.lend("a", "r", 1))

	require.False(t, l.ask("b", "gone", 3))
	require.Nil(t, l.lend("a", "r", 2))
	l.now = l.now.Add(roomWaitFor + time.Second)
	require.NotNil(t, l.lend("a", "r", 2), "it stopped asking")
}

func TestLoansGiveWayToReplicas(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 4))
	a := l.runs[runKey{"a", "r"}]
	asked := make(chan struct{}, 10)
	lo := l.lend("a", "r", 6, func() { asked <- struct{}{} })
	require.False(t, l.grow(a, 2, l.now, replicaCall))
	<-asked
	require.True(t, l.due(lo, l.now))
	l.repay(lo)
	require.Nil(t, l.lend("a", "r", 6))
	require.True(t, l.grow(a, 2, l.now, replicaCall))
	l.now = l.now.Add(replicaCall)
	lo = l.lend("a", "r", 4)
	require.NotNil(t, lo)
	require.False(t, l.grow(a, 7, l.now, replicaCall), "more than the loans hold")
	require.False(t, l.due(lo, l.now))

	// One that connects asks again only after some seconds.
	require.False(t, l.grow(a, 1, l.now, roomWaitFor))
	require.True(t, l.due(lo, l.now))
	l.repay(lo)
	l.now = l.now.Add(10 * time.Second)
	require.Nil(t, l.lend("a", "r", 4), "1 is kept")
	require.NotNil(t, l.lend("a", "r", 3))
	require.True(t, l.grow(a, 1, l.now, roomWaitFor))
}

// TestReportStopsNoLoanForLong: what a report had called back is lent again
// once it is answered, and a report calls back nothing that a HELLO would not.
func TestReportStopsNoLoanForLong(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 4))
	lo := l.lend("a", "r", 6)
	_, full := l.admit(runKey{"b", "dead"}, 3, l.now, false)
	require.NotNil(t, full)
	l.repay(lo)
	a, _ := l.admit(runKey{"b", "dead"}, 3, l.now, false)
	require.NotNil(t, a)
	l.close(a)
	lo = l.lend("a", "r", 6)
	require.NotNil(t, lo, "nobody waits for it any more")
	// The same for a replica.
	l.repay(lo)
	lo = l.lend("a", "r", 6)
	r := l.runs[runKey{"a", "r"}]
	require.False(t, l.grow(r, 2, l.now, roomWaitFor))
	l.repay(lo)
	require.True(t, l.grow(r, 2, l.now, roomWaitFor))
	l.shrink(r, 2)
	lo = l.lend("a", "r", 6)
	require.NotNil(t, lo)

	// Above its namespace's share while another claims room.
	l = newLine(t, 12)
	require.True(t, l.ask("a", "r", 5))
	require.NotNil(t, l.lend("a", "r", 7))
	require.False(t, l.ask("b", "r", 4))
	require.EqualValues(t, 4, l.wantedLocked(l.now))
	_, full = l.admit(runKey{"a", "parked"}, 3, l.now, false)
	require.NotNil(t, full)
	require.EqualValues(t, 4, l.wantedLocked(l.now), "b's alone")
}

// TestWantedIsWhatWouldBeAdmitted: in any state, loans give way exactly if some
// waiting run would be admitted with nothing lent, and the sum fits.
func TestWantedIsWhatWouldBeAdmitted(t *testing.T) {
	for i := range 20000 {
		l := newLine(t, int64(5+rand.IntN(30)))
		ns := func() string { return string(rune('a' + rand.IntN(4))) }
		for j := range rand.IntN(8) {
			l.ask(ns(), fmt.Sprintf("r%d", j), int64(1+rand.IntN(int(l.total)+3)))
		}
		for range rand.IntN(3) {
			l.leaveAny(ns())
		}
		// The oracle is an account with the same runs, held and waiting, and no
		// loans, which every waiting run asks.
		some := false
		for _, w := range l.waiting {
			if w.err.need > l.total {
				continue
			}
			o := &runBudget{total: l.total, reserved: l.reserved, held: maps.Clone(l.held), waiting: slices.Clone(l.waiting)}
			a, _ := o.admit(w.key, w.err.need, l.now, true)
			some = some || a != nil
		}
		got := l.wantedLocked(l.now)
		require.Equal(t, some, got > 0, "state %d: %d wanted", i, got)
		require.LessOrEqual(t, l.reserved+got, max(l.total, l.reserved))
	}
}

// TestLoanIsOfUse: a loan counts as used once a full segment was written since
// it was made, by a stream and by a replica's port, not while the store takes
// nothing.
func TestLoanIsOfUse(t *testing.T) {
	used := func(b *runBudget) (used, all int) {
		b.mu.Lock()
		defer b.mu.Unlock()
		for l := range b.loans {
			if all++; !l.used.IsZero() {
				used++
			}
		}
		return used, all
	}
	data := payload(64<<20, 1)
	check := func(e *testEnv, store *heldPuts, c *testClient) {
		store.set(true)
		sent := uint64(0)
		for sent < defaultProducerWindow {
			if sent = c.push(sent, data); sent < defaultProducerWindow {
				c.waitWindow(out, sent+1)
			}
		}
		c.settle()
		n, all := used(&e.srv.budget)
		require.Equal(t, []int{0, 1}, []int{n, all})
		store.set(false)
		for sent < uint64(len(data)) {
			if sent = c.push(sent, data); sent < uint64(len(data)) {
				c.waitWindow(out, sent+1)
			}
			if n, _ := used(&e.srv.budget); n > 0 {
				return
			}
		}
		t.Error("never used")
	}
	t.Run("stream", func(t *testing.T) {
		store := &heldPuts{Mem: objstore.NewMem()}
		e := budgetEnv(t, 1<<30, realSizes(store, 1<<30, 0))
		check(e, store, e.load("a"))
	})
	t.Run("replica", func(t *testing.T) {
		store := &heldPuts{Mem: objstore.NewMem()}
		e := parEnv(t, parNodes(1, 100), realSizes(store, 1<<30, 0))
		source(t, e, payload(100, 1), true)
		r := dialReplica(t, e, 0, 1)
		r.take()
		r.waitWindow(out, floorWindow)
		check(e, store, r.testClient)
	})
}

// TestLoansGiveWayToReports: the operator asks again after its progress
// interval, and finds the room.
func TestLoansGiveWayToReports(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "r", 4))
	lo := l.lend("a", "r", 6)
	_, full := l.admit(runKey{"b", "dead"}, 3, l.now, false)
	require.NotNil(t, full)
	require.True(t, l.due(lo, l.now))
	l.repay(lo)
	l.now = l.now.Add(15 * time.Second)
	require.Nil(t, l.lend("a", "r", 4))
	a, _ := l.admit(runKey{"b", "dead"}, 3, l.now, false)
	require.NotNil(t, a)
}

// TestLoansStayWithoutUseForThem: a run that waits, or a replica, which the
// room lent out would not admit stops no loan: neither one too large that
// claims its namespace's share, nor those held back because of it.
func TestLoansStayWithoutUseForThem(t *testing.T) {
	l := newLine(t, 10)
	require.True(t, l.ask("a", "long", 6))
	a := l.runs[runKey{"a", "long"}]
	lo := l.lend("a", "long", 4)
	require.NotNil(t, lo)
	// An hour in which everybody asks again and again.
	for range 3600 {
		l.now = l.now.Add(time.Second)
		require.False(t, l.ask("b", "r", 5), "4 are free")
		require.False(t, l.ask("a", "second", 2), "b claims 5")
		require.False(t, l.grow(a, 2, l.now, replicaCall), "likewise")
		require.False(t, l.due(lo, l.now))
		l.repay(lo)
		lo = l.lend("a", "long", 4)
		require.NotNil(t, lo)
	}
	require.NotContains(t, l.waiting[0].err.Error(), "lent")
	// A replica within the share of its namespace does have it called back.
	l.leave("a", "long")
	l.now = l.now.Add(roomWaitFor + time.Second)
	require.True(t, l.ask("a", "long", 2))
	a = l.runs[runKey{"a", "long"}]
	require.True(t, l.ask("b", "r", 5))
	lo = l.lend("a", "long", 3)
	require.NotNil(t, lo)
	require.False(t, l.grow(a, 2, l.now, replicaCall))
	require.True(t, l.due(lo, l.now))
}

// TestLoansGoRound: with room for fewer loans than namespaces, everyone who
// stays busy has one in turn, whoever came first: for a loanSlice at least after
// the first object written with it, however long that takes.
func TestLoansGoRound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		total int64
		sizes []int64 // the loan each namespace asks for
		put   time.Duration
	}{
		{"one loan for two", 40, []int64{26, 26}, 0},
		{"slow store", 40, []int64{26, 26}, 3 * time.Second},
		{"one loan for five", 40, []int64{26, 26, 26, 26, 26}, 0},
		{"two loans for three", 60, []int64{26, 26, 26}, 0},
		{"large and small", 40, []int64{26, 8}, 0},
		{"large among small", 40, []int64{8, 8, 8, 8, 26}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := len(tc.sizes)
			l := newLine(t, tc.total+int64(k))
			ns := func(i int) string { return fmt.Sprintf("n%d", i) }
			for i := range k {
				require.True(t, l.ask(ns(i), "r", 1))
			}
			held, made := make([][]*loan, k), map[*loan]time.Time{}
			had := make([]time.Duration, k) // how long it had any
			const step, hour = 250 * time.Millisecond, time.Hour
			for passed := time.Duration(0); passed < hour; passed += step {
				l.now = l.now.Add(step)
				for i, size := range tc.sizes {
					held[i] = slices.DeleteFunc(held[i], func(lo *loan) bool {
						if !l.due(lo, l.now) {
							return false
						}
						require.GreaterOrEqual(t, l.now.Sub(made[lo]), tc.put+loanSlice)
						l.repay(lo)
						return true
					})
					if len(held[i]) < 3 {
						if lo := l.lend(ns(i), "r", size); lo != nil {
							held[i], made[lo] = append(held[i], lo), l.now
						}
					}
					for _, lo := range held[i] {
						if l.now.Sub(made[lo]) >= tc.put {
							l.use(lo, l.now)
						}
					}
					if len(held[i]) > 0 {
						had[i] += step
					}
				}
			}
			for i := range k {
				require.Greater(t, had[i], hour/time.Duration(k+1), "%s: %v", ns(i), had)
			}
		})
	}
}

// TestLoansAreShared: a namespace may borrow all that is free while no other
// asks, and is asked for what is above its share when one is refused.
func TestLoansAreShared(t *testing.T) {
	l := newLine(t, 100)
	require.True(t, l.ask("a", "r", 10))
	require.True(t, l.ask("b", "r", 10))
	var loans []*loan
	asked := make(chan struct{}, 100)
	for range 8 {
		loans = append(loans, l.lend("a", "r", 10, func() { asked <- struct{}{} }))
		require.NotNil(t, loans[len(loans)-1])
	}
	require.False(t, l.due(loans[0], l.now))
	require.Nil(t, l.lend("b", "r", 10))
	<-asked
	for _, lo := range loans {
		if l.due(lo, l.now) {
			l.repay(lo)
		}
	}
	require.EqualValues(t, 40, l.lentTo["a"], "its half of the 80 not reserved")
	require.Nil(t, l.lend("a", "r", 10), "b was refused and comes first")
	for range 4 {
		require.NotNil(t, l.lend("b", "r", 10))
	}
	require.Nil(t, l.lend("b", "r", 10))
	require.Nil(t, l.lend("a", "r", 10))
}

// heldPuts holds the PUTs of bodies over 1000 bytes while hold is set.
type heldPuts struct {
	*objstore.Mem
	mu   sync.Mutex
	hold chan struct{} // nil: nothing is held
}

func (h *heldPuts) set(on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case on && h.hold == nil:
		h.hold = make(chan struct{})
	case !on && h.hold != nil:
		close(h.hold)
		h.hold = nil
	}
}

func (h *heldPuts) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	h.mu.Lock()
	hold := h.hold
	h.mu.Unlock()
	if hold != nil && len(data) > 1000 {
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return h.Mem.PutIfAbsent(ctx, key, data, crc)
}

// realSizes is the default window and segments, and a budget.
func realSizes(store objstore.Store, budget int64, cache int64) func(*Config) {
	return func(c *Config) {
		c.Store = store
		c.ProducerWindow = 0
		c.Segment = stream.Options{SegmentAge: 50 * time.Millisecond}
		c.RunBudget = budget
		c.Cache = segcache.New(cache, nil)
		c.Sleep = nil
	}
}

// checkHeld checks that no stream, no port of a replica and no reader holds, or
// may be sent, more than what is reserved or lent for it, and that the account
// is within the budget. What a reader has queued for its shim is bounded by the
// capacity of session.chunks (TestStuckReaderHoldsFewChunks), and the frame
// being read by frameLimit (TestHeapStaysWithinWhatIsHeld).
func checkHeld(t assert.TestingT, srv *Server) {
	b := &srv.budget
	b.mu.Lock()
	assert.LessOrEqual(t, b.reserved+b.lent, b.total)
	b.mu.Unlock()
	srv.mu.Lock()
	runs := make([]*runState, 0, len(srv.runs))
	for _, r := range srv.runs {
		runs = append(runs, r)
	}
	srv.mu.Unlock()
	for _, r := range runs {
		r.mu.Lock()
		for _, n := range r.nodes {
			for _, st := range n.outputs {
				if st.log == nil || r.dropped {
					continue
				}
				z := srv.cfg.floorSizes()
				if st.loan != nil {
					z = srv.cfg.fullSizes()
				}
				assert.True(t, st.log.Within(z), "%s holds more than %+v", r.key.uid, z)
				assert.LessOrEqual(t, st.limit, st.log.Durable()+uint64(z.Buffer), "%s may be sent more than %+v", r.key.uid, z)
				for _, h := range st.log.ReadersHeld() {
					assert.LessOrEqual(t, int64(h.Segment), srv.cfg.segmentBytes())
					assert.True(t, h.Ahead == 0 || h.Reserved, "%s: a segment ahead without memory for it", r.key.uid)
				}
			}
			if n.par == nil || r.dropped {
				continue
			}
			for _, s := range n.par.sessions {
				ex := s.rep.ex
				if ex == nil {
					continue
				}
				ex.mu.Lock()
				for _, pb := range ex.ports {
					z := srv.cfg.floorSizes()
					if pb.loan != nil {
						z = srv.cfg.fullSizes()
					}
					assert.LessOrEqual(t, cap(pb.buf), z.Buffer, "%s: port %s of a replica holds more", r.key.uid, pb.name)
					assert.LessOrEqual(t, pb.granted, pb.durable+uint64(z.Buffer), "%s: port %s of a replica may be sent more", r.key.uid, pb.name)
				}
				ex.mu.Unlock()
			}
		}
		r.mu.Unlock()
	}
}

func (e *testEnv) lent() int64 { return e.srv.budget.lentNow() }

// push sends bytes of data from off as the window lets it, and returns where
// the window or data ended.
func (c *testClient) push(off uint64, data []byte) uint64 {
	for off < min(c.windows[out], uint64(len(data))) {
		n := min(c.windows[out]-off, uint64(len(data))-off, 256<<10)
		c.send(&wire.Data{Port: out, Offset: off, Bytes: data[off : off+n]})
		off += n
	}
	return off
}

// TestStalledStoreStaysWithinTheLoan: while the store takes nothing, a stream
// is sent the full window and no more, and the loan is kept: the memory is in
// use. A run that waits meanwhile is loaded once the store goes on, though the
// stream's writer and its reader never do anything again.
func TestStalledStoreStaysWithinTheLoan(t *testing.T) {
	store := &heldPuts{Mem: objstore.NewMem()}
	store.set(true)
	run := Config{}.StreamBytes() + Config{}.ReaderBytes() + 2*Config{}.SessionBytes()
	loan := Config{}.withDefaults().loanBytes()
	e := budgetEnv(t, run+loan, realSizes(store, run+loan, 0))
	c := e.load("a")
	require.EqualValues(t, floorWindow, c.windows[out], "the small window at first")
	data := payload(40<<20, 1)
	sent := uint64(0)
	for sent < defaultProducerWindow {
		sent = c.push(sent, data)
		if sent < defaultProducerWindow {
			c.waitWindow(out, sent+1)
		}
		checkHeld(t, e.srv)
	}
	c.settle()
	require.EqualValues(t, defaultProducerWindow, c.windows[out])
	require.Equal(t, loan, e.lent())

	require.Contains(t, e.refused("b").Message, "lent to busy streams, which are giving it back")
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, loan, e.lent(), "nothing can be given back yet")
	store.set(false)
	e.eventually(func() bool { checkHeld(t, e.srv); return e.lent() == 0 }, "given back")
	e.load("b")
	c.waitAck(out, sent)
	require.LessOrEqual(t, c.windows[out], sent+floorWindow)
	checkHeld(t, e.srv)
}

// TestIdleStreamGivesItsLoanBack: nobody waits; the stream just stops, or its
// session ends. It gets one again when it goes on.
func TestIdleStreamGivesItsLoanBack(t *testing.T) {
	e := budgetEnv(t, 1<<30, realSizes(objstore.NewMem(), 1<<30, 0))
	c := e.load("a")
	data := payload(60<<20, 1)
	sent := uint64(0)
	burst := func(n uint64) {
		end := sent + n
		for sent < end {
			if sent = c.push(sent, data[:end]); sent < end {
				c.waitWindow(out, sent+1)
			}
		}
	}
	burst(12 << 20)
	e.eventually(func() bool { return e.lent() > 0 }, "borrowed")
	e.eventually(func() bool { return e.lent() == 0 }, "given back when idle")
	checkHeld(t, e.srv)
	burst(12 << 20)
	e.eventually(func() bool { return e.lent() > 0 }, "borrowed again")
	c.close()
	e.eventually(func() bool { return e.lent() == 0 }, "given back after the session")
	checkHeld(t, e.srv)
}

// loadWaiting connects node of run, asking again while there is no room, as a
// shim does: the room may be lent out.
func (e *testEnv) loadWaiting(run, node string) *testClient {
	for {
		c := dial(e.t, e.addr)
		c.send(&wire.Hello{Token: runToken(run, node, 1)})
		switch m := c.recv().(type) {
		case *wire.HelloAck:
			for range m.Outputs {
				c.recv() // its WINDOW
			}
			return c
		case *wire.ErrorMsg:
			assert.Equal(e.t, wire.KindNoRoom, m.Kind, m.Message)
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// TestHoldsWhatIsReserved: runs of a writer and a reader each, with room for
// few loans, a store that stalls at times and no cache: at every moment every
// stream is within what is held for it, every run ends, and every reader gets
// its writer's bytes. Some writers begin again in the middle.
func TestHoldsWhatIsReserved(t *testing.T) {
	const runs, size = 6, 30 << 20
	run := Config{}.StreamBytes() + Config{}.ReaderBytes() + 2*Config{}.SessionBytes()
	budget := runs*run + 2*Config{}.withDefaults().loanBytes()
	store := &heldPuts{Mem: objstore.NewMem()}
	e := budgetEnv(t, budget, realSizes(store, budget, 0))
	stop, watched := make(chan struct{}), make(chan struct{})
	var borrowed atomic.Bool
	go func() {
		defer close(watched)
		for i := 0; ; i++ {
			select {
			case <-stop:
				store.set(false)
				return
			case <-time.After(200 * time.Microsecond):
			}
			store.set(i%200 < 40)
			checkHeld(t, e.srv)
			if e.lent() > 0 {
				borrowed.Store(true)
			}
		}
	}()
	var wg sync.WaitGroup
	for i := range runs {
		name := fmt.Sprintf("r%d", i)
		data := payload(size, byte(i))
		wg.Go(func() {
			sent, cut := uint64(0), uint64(rand.IntN(size))
			c := e.loadWaiting(name, "src")
			for sent < size {
				if sent = c.push(sent, data); sent < size {
					c.waitWindow(out, sent+1)
				}
				if i%2 == 0 && cut > 0 && sent >= cut {
					// Lost connection: the shim goes on from what is durable.
					cut = 0
					c.close()
					c = dial(t, e.addr)
					ack := c.hello(runToken(name, "src", 1), true)
					sent = ack.Outputs[0].Durable
				}
			}
			c.send(&wire.EOS{Port: out, Bytes: size})
			for len(c.eosEchoes[out]) == 0 {
				if m, ok := c.recv().(*wire.ErrorMsg); ok {
					t.Errorf("%s: %s", name, m.Message)
					return
				}
			}
		})
		wg.Go(func() {
			r := e.loadWaiting(name, "sink")
			for end := uint64(0); end < size; {
				end = min(end+1<<20, size)
				r.grant(end)
				r.waitInput(end)
			}
			assert.Equal(t, data, r.input, name)
		})
	}
	wg.Wait()
	close(stop)
	<-watched
	require.True(t, borrowed.Load())
	e.eventually(func() bool { return e.lent() == 0 }, "everything given back")
	checkHeld(t, e.srv)
}

// TestReplicaLoan: a replica's port gets the full window while it has the
// room, is never sent more than what is held for it, and gives the loan back
// when its batch ends; the batch's output is what was sent.
func TestReplicaLoan(t *testing.T) {
	store := &heldPuts{Mem: objstore.NewMem()}
	nodes := parNodes(1, 100)
	budget := Config{}.reservation(RunTopology{Nodes: nodes}) + Config{}.withDefaults().loanBytes()
	e := parEnv(t, nodes, realSizes(store, budget, 0))
	source(t, e, payload(100, 1), true)
	r := dialReplica(t, e, 0, 1)
	b := r.take()
	r.waitWindow(out, floorWindow)
	require.EqualValues(t, floorWindow, r.windows[out])
	store.set(true)
	data := payload(20<<20, 3)
	sent := uint64(0)
	for sent < defaultProducerWindow {
		if sent = r.push(sent, data); sent < defaultProducerWindow {
			r.waitWindow(out, sent+1)
		}
	}
	r.settle()
	checkHeld(t, e.srv)
	require.EqualValues(t, defaultProducerWindow, r.windows[out])
	require.Equal(t, Config{}.withDefaults().loanBytes(), e.lent())
	store.set(false)
	for sent < uint64(len(data)) {
		if sent = r.push(sent, data); sent < uint64(len(data)) {
			r.waitWindow(out, sent+1)
		}
		checkHeld(t, e.srv)
	}
	r.waitAck(out, sent)
	e.eventually(func() bool { return e.lent() == 0 }, "given back once nothing is buffered")
	checkHeld(t, e.srv)
	r.send(&wire.Commit{Seq: b.Seq, Ports: map[string]uint64{"output": sent}})
	r.committedLast(b.Seq)
	e.eventually(func() bool { st, _ := e.srv.NodeStatus(testNS, testRun, parNode); return st.Done }, "node done")
	sink := dial(t, e.addr)
	sink.hello(token("sink", 1), false)
	sink.grant(sent)
	sink.waitInput(sent)
	require.Equal(t, data, sink.input)
}

// TestStuckReaderHoldsFewChunks: a shim that grants everything and reads
// nothing has queuedChunks of its input in memory; once it reads it gets all.
func TestStuckReaderHoldsFewChunks(t *testing.T) {
	const size = 24 << 20
	e := budgetEnv(t, 1<<30, realSizes(objstore.NewMem(), 1<<30, 64<<20))
	c := e.load("a")
	data := payload(size, 1)
	for sent := uint64(0); sent < size; {
		if sent = c.push(sent, data); sent < size {
			c.waitWindow(out, sent+1)
		}
	}
	c.waitAck(out, size)
	r := e.loadWaiting("a", "sink")
	r.grant(size)
	run := e.srv.lookupRun(testNS, "a")
	var s *session
	e.eventually(func() bool {
		run.mu.Lock()
		defer run.mu.Unlock()
		s = run.nodes["sink"].sess
		return s != nil && len(s.chunks) == queuedChunks
	}, "the connection's buffers are full")
	require.LessOrEqual(t, len(s.out), queuedChunks)
	r.waitInput(size)
	require.Equal(t, data, r.input)
	e.eventually(func() bool { return len(s.chunks) <= 1 }, "places given back")
}
