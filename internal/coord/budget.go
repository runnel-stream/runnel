package coord

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/stream"
)

// This file is the coordinator's account of the memory its runs may use.
// A run reserves what it can hold at most when it is loaded, with one working
// replica per parallel node, and gives it back when it leaves memory; a run
// that does not fit is not loaded, and its shims are told to try again
// (wire.KindNoRoom). Every further replica reserves when it is handed a batch;
// one without room waits for it, as it waits for input.

const (
	// budgetPercent is the share of the memory limit the account hands out.
	// The rest is for what it does not count: the segments lagging readers
	// hold, frames on their way to a shim, queue pushes, garbage not yet
	// collected and the runtime itself.
	budgetPercent = 80
	// bufferSlack is how much larger than its content an append buffer
	// grows, in percent: append grows a large slice by a quarter.
	bufferSlack = 25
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

// bufferBytes is the most an output's append buffer takes: the producer's
// window and the spare capacity of a grown slice.
func (c Config) bufferBytes() int64 {
	w := int64(c.ProducerWindow)
	return w + w*bufferSlack/100
}

// segmentBytes is the most one object of a stream takes.
func (c Config) segmentBytes() int64 {
	if seg := int64(c.Segment.SegmentBytes); seg > 0 {
		return seg
	}
	return stream.DefaultSegmentBytes
}

// StreamBytes is the most one output stream being written holds outside the
// segment cache: its append buffer, the copy of the segment being written to
// the store, and its newest segment, which the Log keeps for its readers.
func (c Config) StreamBytes() int64 {
	c = c.withDefaults()
	return c.bufferBytes() + 2*c.segmentBytes()
}

// ReaderBytes is the most one reader of a stream holds outside the cache: the
// segment it reads and the one fetched ahead for it (stream.Reader), and the
// chunks on their way to the shim: those queued, the one being written to the
// connection and the one that waits for a place in the queue.
func (c Config) ReaderBytes() int64 {
	return 2*c.withDefaults().segmentBytes() + (outboxFrames+2)*deliveryChunk
}

// replicaBytes is the most one working replica of n holds: a buffer for every
// port, the copy of the part being written (one at a time), and the reader of
// its batch.
func (c Config) replicaBytes(n NodeSpec) int64 {
	c = c.withDefaults()
	b := c.ReaderBytes()
	if len(n.Outputs) > 0 {
		b += int64(len(n.Outputs))*c.bufferBytes() + c.segmentBytes()
	}
	return b
}

// reservation is what a run of t reserves when it is loaded: a stream for
// every output port and a reader for every input, and for a parallel node one
// working replica. What the node declares (maxReplicas) costs its author
// nothing, so it reserves nothing.
func (c Config) reservation(t RunTopology) (need int64) {
	for _, n := range t.Nodes {
		if n.Parallel != nil {
			need += c.replicaBytes(n)
			continue
		}
		need += int64(len(n.Outputs)) * c.StreamBytes()
		if n.Input != nil {
			need += c.ReaderBytes()
		}
	}
	return need
}

// noRoomError refuses to load a run: it waits for other runs to leave.
// share is set when the run alone is more than its namespace's share.
type noRoomError struct{ need, budget, share int64 }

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
// to it above the share too, for the report alone (roomAccount.borrowed).
func (b *runBudget) admit(k runKey, need int64, now time.Time, join bool) (*roomAccount, *noRoomError) {
	if b.total == 0 {
		return &roomAccount{ns: k.ns}, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expireLocked(now)
	ok, share := b.mayTakeLocked(k.ns, need)
	a := &roomAccount{ns: k.ns}
	if !ok && !join && b.fitsLocked(need) {
		ok, a.borrowed = true, true
	}
	if ok {
		b.forgetLocked(k)
		b.addLocked(a, need)
		return a, nil
	}
	err := &noRoomError{need: need, budget: b.total}
	if need > share {
		err.share = share
	}
	if join {
		b.enqueueLocked(k, err, now)
	}
	return nil, err
}

// fitsLocked reports whether n bytes are free. A run larger than the budget
// fits an empty coordinator, alone.
func (b *runBudget) fitsLocked(n int64) bool {
	return b.reserved+n <= b.total || (n > b.total && b.reserved == 0)
}

// mayTakeLocked decides whether the namespace ns may take n bytes more, for a
// run or a replica, by the rule at runBudget. A waiting run larger than the
// budget can use nothing that is free, so it makes no namespace active. Each
// waiting run counts for itself, so none that cannot be loaded hides another
// of its namespace, or keeps it out.
func (b *runBudget) mayTakeLocked(ns string, n int64) (ok bool, share int64) {
	active := map[string]bool{ns: true}
	for other := range b.held {
		active[other] = true
	}
	for _, w := range b.waiting {
		if w.err.need <= b.total {
			active[w.key.ns] = true
		}
	}
	share = b.total / int64(len(active))
	switch {
	case !b.fitsLocked(n):
		return false, share
	case b.held[ns]+n <= share:
		return true, share
	}
	claimed := slices.ContainsFunc(b.waiting, func(w *roomWaiter) bool {
		return w.key.ns != ns && b.held[w.key.ns]+w.err.need <= share
	})
	return !claimed, share
}

// enqueueLocked gives k a place in the line or refreshes the one it has. A
// namespace holds at most maxWaitingPerNamespace places. With maxWaiting
// taken, a namespace without any gets the youngest place of the one that
// holds the most. A run without a place is refused like the others and asks
// again; it joins when there is a place.
func (b *runBudget) enqueueLocked(k runKey, err *noRoomError, now time.Time) {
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

// grow reserves n more for the held run of a, for one more working replica;
// false when there is no room for it now (mayTakeLocked).
func (b *runBudget) grow(a *roomAccount, n int64, now time.Time) bool {
	if b.total == 0 || n == 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if a.closed {
		return false
	}
	b.expireLocked(now)
	if ok, _ := b.mayTakeLocked(a.ns, n); !ok {
		return false
	}
	b.addLocked(a, n)
	return true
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
	}
}

func (b *runBudget) addLocked(a *roomAccount, n int64) {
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
	b.waiting = slices.DeleteFunc(b.waiting, func(w *roomWaiter) bool { return now.Sub(w.seen) > roomWaitFor })
}

func (b *runBudget) forgetLocked(k runKey) {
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
	b.waiting = slices.DeleteFunc(b.waiting, func(w *roomWaiter) bool { return gone(w.key) })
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
// executions whose flusher runs, the leases not started or waiting for their
// session to come back, and the sessions between batches whose shim has not
// taken the input queued for it. The caller holds runState.mu.
func (p *parallelNode) workingLocked() (n int) {
	for l := range p.leases {
		if len(p.flushers[execKey{l.c.Start, l.e}]) == 0 {
			n++
		}
	}
	for _, exs := range p.flushers {
		n += len(exs)
	}
	return n + p.undrainedLocked()
}

// undrainedLocked counts the sessions that hold no lease and more than a few
// frames for their shim. The caller holds runState.mu.
func (p *parallelNode) undrainedLocked() (n int) {
	for _, s := range p.sessions {
		if s.rep.lease == nil && s.rep.ex == nil && len(s.out) > outboxFrames/8 {
			n++
		}
	}
	return n
}

// reserveReplicaLocked makes sure that one more execution has its memory
// reserved. The first needs none: the run reserved it when it was loaded, so
// a node always gets on with at least one replica. The caller holds
// runState.mu and adds a lease if it is true.
func (p *parallelNode) reserveReplicaLocked(now time.Time) bool {
	s := p.r.srv
	if s.budget.total == 0 || p.workingLocked() < 1+p.extra {
		return true
	}
	if !s.budget.grow(p.r.room, p.replicaBytes(), now) {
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
