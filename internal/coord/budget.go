package coord

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/stream"
)

// This file is the coordinator's account of the memory its runs may use.
// A run reserves, when it is loaded, the most it can hold with the small
// windows and segments every stream is sure of, with one working replica per
// parallel node, and gives it back when it leaves memory; what a busy stream
// uses beyond that it borrows from what is free (loan.go). A run
// that does not fit is not loaded, and its shims are told to try again
// (wire.KindNoRoom). Every further replica reserves its connection when it
// connects, and the rest when it is handed a batch; one without room waits for
// it, as it waits for input.

const (
	// budgetPercent is the share of the memory limit the account hands out.
	// The rest is for what it does not count: the segments lagging readers
	// hold, frames on their way to a shim, queue pushes, garbage not yet
	// collected and the runtime itself.
	budgetPercent = 80
	// segmentCopies is how many times a segment is held while it is written:
	// the copy the Log or the flusher made, which readers and the cache then
	// keep, and the one a store client makes of it (the GCS client does).
	segmentCopies = 2
	// checkpointCopies is how many checkpoint states a node holds: the one
	// waiting to be stored, the one being stored, its encoded form, and the one
	// being received.
	checkpointCopies = 4
	// roomWaitFor is how long a run keeps its place among the waiting ones
	// after its last HELLO. A waiting shim comes back after at most two
	// waits of its backoff (5 s each: to the Service, and to the owner it
	// is redirected to) and the time to connect.
	roomWaitFor = 30 * time.Second
	// maxWaitingPerNamespace and maxWaiting bound the waiting line, so that
	// runs which are not loaded cannot fill the memory either.
	maxWaitingPerNamespace = 100
	maxWaiting             = 2000
	// roomRetry is how soon a parallel node whose replicas wait for room
	// looks again.
	roomRetry = time.Second
)

// ErrNoRoom is wrapped by the error of a call for a run that is not loaded
// because the memory budget has no room for it now. It concerns that run
// alone: the coordinator is well, and answers for its other runs.
var ErrNoRoom = errors.New("coord: no room for the run")

// WaitingForRoom begins the message of a run that waits for memory here.
const WaitingForRoom = "waiting for room on the coordinator"

// RunBudget is the memory a coordinator with the memory limit limit and a
// segment cache of cacheBytes has for its runs (Config.RunBudget): 80 % of
// limit, less the cache, the history queue and the span buffer, which are
// bounded and shared by all runs. At least 1, which lets one run load at a
// time, for any positive limit; 0, no budget, without a limit.
func RunBudget(limit, cacheBytes int64) int64 {
	if limit <= 0 {
		return 0
	}
	return max(limit/100*budgetPercent-cacheBytes-historyQueueBytes-history.SpanBufferBytes, 1)
}

// segmentBytes is the most one object of a stream takes.
func (c Config) segmentBytes() int64 {
	if seg := int64(c.Segment.SegmentBytes); seg > 0 {
		return seg
	}
	return stream.DefaultSegmentBytes
}

// StreamBytes is the most one output stream being written holds outside the
// segment cache without a loan: its append buffer, which has the size of its
// window, and the copies of the segment being written to the store (the Log
// lets go of its newest segment before it makes them).
func (c Config) StreamBytes() int64 {
	c = c.withDefaults()
	return c.floorWindow() + segmentCopies*c.floorSegment()
}

// SessionBytes is the most the connection of one node, or of one replica, holds
// of what its shim sends, before it is counted elsewhere: a frame, however
// slowly it arrives (frameLimit).
func (c Config) SessionBytes() int64 { return inboundBytes }

// ReaderBytes is the most one reader of a stream holds outside the cache
// without a loan: the segment it reads, of any size a segment may have, and
// the chunks on their way to the shim: queuedChunks of them, and the copies
// made of one when it is encoded and when it is written to the connection.
func (c Config) ReaderBytes() int64 {
	return c.withDefaults().segmentBytes() + (queuedChunks+2)*deliveryChunk
}

// replicaBytes is the most one working replica of n holds without a loan: a
// buffer for every port, the copies of the part being written (one at a time),
// and the reader of its batch. Its connection is counted for itself
// (reserveConnLocked), as it holds a frame between batches too.
func (c Config) replicaBytes(n NodeSpec) int64 {
	c = c.withDefaults()
	b := c.ReaderBytes()
	if len(n.Outputs) > 0 {
		b += int64(len(n.Outputs))*c.floorWindow() + segmentCopies*c.floorSegment()
	}
	return b
}

// reservation is what a run of t reserves when it is loaded: a connection for
// every node, a stream for every output port and a reader for every input, and
// for a parallel node one working replica. What the node declares (maxReplicas) costs its author
// nothing, so it reserves nothing.
func (c Config) reservation(t RunTopology) (need int64) {
	for _, n := range t.Nodes {
		need += c.SessionBytes()
		if n.Parallel != nil {
			need += c.replicaBytes(n)
			continue
		}
		need += int64(len(n.Outputs)) * c.StreamBytes()
		if n.Input != nil {
			need += c.ReaderBytes()
		}
		if n.Mode == stream.ModeCheckpoint {
			need += checkpointCopies * stream.MaxStateBytes
		}
	}
	return need
}

// noRoomError refuses to load a run: it waits for other runs to leave.
// share is set when the run alone is more than its namespace's share; lent when
// only loans are in the way (loan.go).
type noRoomError struct {
	need, budget, share int64
	lent                bool
}

// Error names nothing that changes with every other run, so that a status
// showing it is not written again and again.
func (e *noRoomError) Error() string {
	if e.need > e.budget {
		return fmt.Sprintf("%s: this run needs %s and the coordinator's whole budget for runs is %s, so it runs only when the coordinator is otherwise empty; raise the coordinator's memory limit (--memory-limit)",
			WaitingForRoom, mib(e.need), mib(e.budget))
	}
	msg := fmt.Sprintf("%s: this run reserves %s and the coordinator has %s for runs (--memory-limit)",
		WaitingForRoom, mib(e.need), mib(e.budget))
	if e.share > 0 {
		msg += fmt.Sprintf("; that exceeds the namespace's share of %s, so runs within theirs go first", mib(e.share))
	}
	if e.lent {
		msg += "; that room is lent to busy streams, which are giving it back: each does as soon as what it has buffered is in object storage"
	}
	return msg
}

func (e *noRoomError) Unwrap() error { return ErrNoRoom }

func mib(n int64) string { return fmt.Sprintf("%d MiB", (n+1<<20-1)>>20) }

// runBudget is the account, shared by every namespace. Its lock is a leaf: it
// is taken under Server.mu and runState.mu, and nothing is locked under it.
//
// The namespaces share it fairly. Active are those that hold a reservation or
// wait, and the share of each is total divided by their number. A waiting run
// claims its room if it keeps its namespace within the share. A request is
// granted when it fits in what is free and either does the same, or no other
// namespace has a run that claims (mayTakeLocked).
//
// So a run within its namespace's share is loaded as soon as what others hold
// above theirs has drained, whatever they go on asking for.
//
// The limits: nothing held is ever taken back, so what a run that never ends
// holds above its namespace's share stays out of reach, and others are held to
// their shares for as long as a run that claims that room waits. Nothing else
// is ordered, within a namespace neither: what fits goes, and a large run may
// wait behind smaller ones without bound. The share shrinks as more namespaces
// become active.
type runBudget struct {
	total int64 // 0: no budget, nothing is counted

	mu       sync.Mutex
	reserved int64            // the sum of held
	held     map[string]int64 // reserved by namespace; no entry at 0
	// waiting are the runs refused, oldest first.
	waiting []*roomWaiter

	// What is lent out of what is not reserved (loan.go): the loans, their
	// sum, and that of each namespace.
	loans  map[*loan]struct{}
	lent   int64
	lentTo map[string]int64
	// refused are the namespaces that were refused a loan, and refusals
	// counts them, for their order; recalled is when a refusal last had the
	// loans looked through.
	refused  map[string]*refusal
	refusals uint64
	recalled time.Time
	// calls are what replicas and reports were refused because of loans.
	calls map[callKey]roomCall
	// wanted is wantedLocked's answer at wantedAt, until wantedOK is unset.
	wanted   int64
	wantedAt time.Time
	wantedOK bool
}

// roomWaiter is a run that waits.
type roomWaiter struct {
	key  runKey
	err  *noRoomError
	seen time.Time // its newest HELLO
}

// roomAccount is what one held run reserves. runBudget.mu guards bytes and
// closed.
type roomAccount struct {
	ns     string
	bytes  int64
	closed bool // the run left memory: everything was given back
	// borrowed: the run was loaded for a report only, and leaves memory after
	// it (Server.ReplicaFailed). Never changed.
	borrowed bool
}

// admit reserves need for the run k, or refuses it; with join (an
// authenticated HELLO asks) a refused run gets a place in the line, or keeps
// the one it has for roomWaitFor more. Without join the operator reports a dead
// replica of a run that perhaps has no other pod left to ask: free room is lent
// to it above the share too, for the report alone (roomAccount.borrowed); loans
// give way to it only as they would to the run.
func (b *runBudget) admit(k runKey, need int64, now time.Time, join bool) (*roomAccount, *noRoomError) {
	if b.total == 0 {
		return &roomAccount{ns: k.ns}, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(now)
	ok, lent, share := b.mayTakeLocked(k.ns, need)
	a := &roomAccount{ns: k.ns}
	if !ok && !join && b.fitsLocked(need) {
		ok, a.borrowed = true, true
	}
	if ok {
		b.forgetLocked(k)
		delete(b.calls, callKey{run: k})
		b.addLocked(a, need)
		return a, nil
	}
	err := &noRoomError{need: need, budget: b.total, lent: lent}
	if need > share {
		err.share = share
	}
	switch {
	case join:
		b.enqueueLocked(k, err, now)
		b.recallLocked(now)
	case lent:
		b.callLocked(callKey{run: k}, need, now, roomWaitFor)
	}
	return nil, err
}

// fitsLocked reports whether n bytes are free. A run larger than the budget
// fits an empty coordinator, alone.
func (b *runBudget) fitsLocked(n int64) bool {
	return b.reserved+b.lent+n <= b.total || (n > b.total && b.reserved == 0)
}

// mayTakeLocked decides whether the namespace ns may take n bytes more, for a
// run or a replica, by the rule at runBudget. lent: it could if nothing were
// lent, and only then may loans be called back for it.
func (b *runBudget) mayTakeLocked(ns string, n int64) (ok, lent bool, share int64) {
	r := b.ruleLocked(ns)
	if !r.allows(ns, n, 0, 0) {
		return false, false, r.share
	}
	ok = b.fitsLocked(n)
	return ok, !ok, r.share
}

// roomRule is the rule at runBudget for the runs held and waiting now, as if
// nothing were lent: admission and what loans give way to (wantedLocked) both
// ask it.
type roomRule struct {
	b     *runBudget
	share int64 // of every active namespace
	// claims are the namespaces of waiting runs that claim their room. Each run
	// counts for itself, so none that cannot be loaded hides another of its
	// namespace, or keeps it out.
	claims map[string]bool
}

// ruleLocked is the rule now, ns being active too unless it is empty. A waiting
// run larger than the budget can use nothing that is free, so it makes no
// namespace active.
func (b *runBudget) ruleLocked(ns string) roomRule {
	active := map[string]bool{}
	if ns != "" {
		active[ns] = true
	}
	for other := range b.held {
		active[other] = true
	}
	for _, w := range b.waiting {
		if w.err.need <= b.total {
			active[w.key.ns] = true
		}
	}
	r := roomRule{b: b, share: b.total / int64(max(len(active), 1)), claims: map[string]bool{}}
	for _, w := range b.waiting {
		if b.held[w.key.ns]+w.err.need <= r.share {
			r.claims[w.key.ns] = true
		}
	}
	return r
}

// allows reports whether ns may take n more, when others have taken taken more
// than is reserved, and ns own of that.
func (r roomRule) allows(ns string, n, taken, own int64) bool {
	b := r.b
	if b.reserved+taken+n > b.total && (n <= b.total || b.reserved+taken > 0) {
		return false
	}
	others := len(r.claims)
	if r.claims[ns] {
		others--
	}
	return b.held[ns]+own+n <= r.share || others == 0
}

// enqueueLocked gives k a place in the line or refreshes the one it has. A
// namespace holds at most maxWaitingPerNamespace places. With maxWaiting
// taken, a namespace without any gets the youngest place of the one that
// holds the most. A run without a place is refused like the others and asks
// again; it joins when there is a place.
func (b *runBudget) enqueueLocked(k runKey, err *noRoomError, now time.Time) {
	b.wantedOK = false
	count := map[string]int{}
	for _, w := range b.waiting {
		if w.key == k {
			w.err, w.seen = err, now
			return
		}
		count[w.key.ns]++
	}
	if count[k.ns] >= maxWaitingPerNamespace {
		return
	}
	if len(b.waiting) >= maxWaiting {
		largest, most := "", 1
		for ns, n := range count {
			if n > most {
				largest, most = ns, n
			}
		}
		if count[k.ns] > 0 || most == 1 {
			return
		}
		for i := len(b.waiting) - 1; ; i-- {
			if b.waiting[i].key.ns == largest {
				b.waiting = slices.Delete(b.waiting, i, i+1)
				break
			}
		}
	}
	b.waiting = append(b.waiting, &roomWaiter{key: k, err: err, seen: now})
}

// grow reserves n more for the held run of a, for one more replica that works
// or connects; false when there is no room for it now (mayTakeLocked). It is
// asked for again within again.
func (b *runBudget) grow(a *roomAccount, n int64, now time.Time, again time.Duration) bool {
	if b.total == 0 || n == 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if a.closed {
		return false
	}
	b.expireLocked(now)
	if ok, lent, _ := b.mayTakeLocked(a.ns, n); !ok {
		if lent {
			b.callLocked(callKey{a: a, n: n}, n, now, again)
		}
		return false
	}
	delete(b.calls, callKey{a: a, n: n})
	b.addLocked(a, n)
	return true
}

// couldGrow is grow without reserving anything.
func (b *runBudget) couldGrow(a *roomAccount, n int64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(now)
	ok, lent, _ := b.mayTakeLocked(a.ns, n)
	if lent {
		b.callLocked(callKey{a: a, n: n}, n, now, replicaCall)
	}
	return ok && !a.closed
}

// shrink gives back n of what grow reserved.
func (b *runBudget) shrink(a *roomAccount, n int64) {
	if b.total == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !a.closed {
		b.addLocked(a, -n)
	}
}

// close gives back all a run that leaves memory reserved; again, nothing.
func (b *runBudget) close(a *roomAccount) {
	if b.total == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !a.closed {
		b.addLocked(a, -a.bytes)
		a.closed = true
		maps.DeleteFunc(b.calls, func(k callKey, _ roomCall) bool { return k.a == a })
		for l := range b.loans {
			if l.a == a {
				b.repayLocked(l)
			}
		}
	}
}

func (b *runBudget) addLocked(a *roomAccount, n int64) {
	b.wantedOK = false
	a.bytes += n
	b.reserved += n
	if b.held == nil {
		b.held = map[string]int64{}
	}
	if b.held[a.ns] += n; b.held[a.ns] == 0 {
		delete(b.held, a.ns)
	}
}

// expireLocked forgets the waiting runs whose shims have stopped asking.
func (b *runBudget) expireLocked(now time.Time) {
	before := len(b.waiting)
	b.waiting = slices.DeleteFunc(b.waiting, func(w *roomWaiter) bool { return now.Sub(w.seen) > roomWaitFor })
	if len(b.waiting) != before {
		b.wantedOK = false
	}
}

func (b *runBudget) forgetLocked(k runKey) {
	b.wantedOK = false
	b.waiting = slices.DeleteFunc(b.waiting, func(w *roomWaiter) bool { return w.key == k })
}

// line is the runs that wait.
func (b *runBudget) line() (keys []runKey) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, w := range b.waiting {
		keys = append(keys, w.key)
	}
	return keys
}

// forget takes the runs gone holds for off the waiting ones; gone must take
// no lock.
func (b *runBudget) forget(gone func(runKey) bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.wantedOK = false
	b.waiting = slices.DeleteFunc(b.waiting, func(w *roomWaiter) bool { return gone(w.key) })
}

// lentNow is what is lent, for the gauge.
func (b *runBudget) lentNow() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lent
}

// read is what is reserved and how many runs wait, for the gauges.
func (b *runBudget) read(now time.Time) (reserved int64, waiting int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(now)
	return b.reserved, len(b.waiting)
}

// RunWaiting is the message of a run that is not held in memory because it
// waits for room; "" for any other.
func (s *Server) RunWaiting(namespace, runUID string) string {
	b := &s.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(s.cfg.Segment.Now())
	for _, w := range b.waiting {
		if w.key == (runKey{namespace, runUID}) {
			return w.err.Error()
		}
	}
	return ""
}

// replicaBytes is what one working replica of the node reserves.
func (p *parallelNode) replicaBytes() int64 { return p.r.srv.cfg.replicaBytes(p.n.spec) }

// workingLocked is how many replicas of the node may hold memory: the
// executions whose flusher runs, and the leases not started or waiting for
// their session to come back. The caller holds runState.mu.
func (p *parallelNode) workingLocked() (n int) {
	for l := range p.leases {
		if len(p.flushers[execKey{l.c.Start, l.e}]) == 0 {
			n++
		}
	}
	for _, exs := range p.flushers {
		n += len(exs)
	}
	return n
}

// reserveReplicaLocked makes sure that one more execution has its memory
// reserved. The first needs none: the run reserved it when it was loaded, so
// a node always gets on with at least one replica. keep is how many others,
// which come back to a batch they hold, must find room after it
// (unclaimedLocked). The caller holds runState.mu and adds a lease if it is
// true.
func (p *parallelNode) reserveReplicaLocked(now time.Time, keep int) bool {
	s := p.r.srv
	spare := 1 + p.extra - p.workingLocked()
	if s.budget.total == 0 || spare > keep {
		return true
	}
	if keep > 0 && !s.budget.couldGrow(p.r.room, int64(1+keep-max(spare, 0))*p.replicaBytes(), now) {
		return false
	}
	if spare > 0 {
		return true
	}
	if !s.budget.grow(p.r.room, p.replicaBytes(), now, replicaCall) {
		if !p.noRoomLogged {
			p.noRoomLogged = true
			s.cfg.Logf("run %s/%s: parallel node %s: no room for more than %d working replicas now; the others wait for a batch until there is (--memory-limit)",
				p.r.key.ns, p.r.key.uid, p.n.spec.ID, 1+p.extra)
		}
		return false
	}
	p.extra++
	return true
}

// settleLocked gives back what executions that ended had reserved. The
// caller holds runState.mu.
func (p *parallelNode) settleLocked() {
	if p.extra == 0 {
		return
	}
	if over := 1 + p.extra - max(p.workingLocked(), 1); over > 0 {
		p.extra -= over
		p.r.srv.budget.shrink(p.r.room, int64(over)*p.replicaBytes())
	}
}

// connsLocked is how many connections the node needs memory for: those there
// are, and that of every replica that lost its own and has a batch waiting for
// it. The caller holds runState.mu.
func (p *parallelNode) connsLocked() int {
	n := len(p.sessions)
	away := map[int]bool{}
	for l := range p.leases {
		if slot := l.e.Slot; p.sessions[slot] == nil && !away[slot] {
			away[slot] = true
			n++
		}
	}
	return n
}

// reserveConnLocked makes sure that the connection of slot, which has none, has
// its memory reserved. The first needs none, like the first working replica; a
// replica without room asks again, like the shim of a run that waits. The
// caller holds runState.mu and adds the session if it is true.
func (p *parallelNode) reserveConnLocked(slot int, now time.Time) bool {
	s := p.r.srv
	if s.budget.total == 0 || p.connsLocked() < 1+p.conns {
		return true
	}
	for l := range p.leases {
		if l.e.Slot == slot {
			return true // kept for it
		}
	}
	if !s.budget.grow(p.r.room, s.cfg.SessionBytes(), now, roomWaitFor) {
		return false
	}
	p.conns++
	return true
}

// unclaimedLocked is how many replicas may still come back to a batch they hold
// that this process knows no lease of, since it took the node over: one for
// every batch held back, and no more than there are slots that have not shown
// to be empty. The caller holds runState.mu.
func (p *parallelNode) unclaimedLocked(now time.Time) int {
	n := 0
	for _, c := range p.cuts {
		if !c.committed && c.lease == nil && now.Before(c.heldUntil) {
			n++
		}
	}
	if n == 0 {
		return 0
	}
	known := map[int]bool{}
	for sa := range p.empty {
		if p.attempts[sa.slot] == sa.attempt {
			known[sa.slot] = true
		}
	}
	for l := range p.leases {
		known[l.e.Slot] = true
	}
	return max(min(n, p.spec.MaxReplicas-len(known)), 0)
}

// yieldConnLocked gives the connection of a replica that holds no batch to the
// one of sa, which comes back and may hold one (unclaimedLocked), and returns
// its session, to be closed; nil if there is none to give. The one put out
// comes back too, and is known to be empty then, so each slot is given one at
// most once. The caller holds runState.mu.
func (p *parallelNode) yieldConnLocked(sa slotAttempt, now time.Time) *session {
	if p.empty[sa] || p.unclaimedLocked(now) == 0 {
		return nil
	}
	for i := len(p.waiting) - 1; i >= 0; i-- {
		if s := p.waiting[i]; p.sessions[s.id.Slot] == s {
			p.unwaitLocked(s)
			delete(p.sessions, s.id.Slot)
			return s
		}
	}
	return nil
}

// settleConnsLocked gives back what connections that ended had reserved. The
// caller holds runState.mu.
func (p *parallelNode) settleConnsLocked() {
	if over := 1 + p.conns - max(p.connsLocked(), 1); over > 0 {
		p.conns -= over
		p.r.srv.budget.shrink(p.r.room, int64(over)*p.r.srv.cfg.SessionBytes())
	}
}
