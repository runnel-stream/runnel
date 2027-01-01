package coord

import (
	"iter"
	"maps"
	"math"
	"slices"
	"time"

	"runnel.stream/runnel/internal/stream"
)

// This file is the memory a run uses above what it reserved when it was
// loaded: loans. A run reserves what every stream and reader needs to get on
// at all: small windows and segments, and one segment per reader. A stream
// that is written fast borrows the room for the full window and full segments,
// and a reader the room for a segment fetched ahead, out of what no run has
// reserved. So the sum of reservations and loans never exceeds the budget, and
// what a stream may send is bounded at every moment by what is held for it:
// its WINDOW limit is never above its durable offset by more than that.
//
// A loan is never needed, so nothing waits for one, and nothing can deadlock on
// it: without it a stream goes on with its small window. And it gives way to
// the runs and replicas that wait: what they would be given if nothing were
// lent (wantedLocked) is not lent, and while it is, every borrower gives back
// as soon as what it holds fits in its reservation again. That takes the
// segments buffered to become durable, and depends on no reader and no shim;
// while the object store takes nothing, it takes as long as that. Room that
// nobody who waits can use stays lent.
//
// The namespaces that hold runs share what may be lent. One may have more than
// its share until another is refused a loan that would be within its own. Where
// the share is smaller than one loan, the loans go round: the refused
// namespaces are served in the order they were refused, each by the loans held
// longest, a loanSlice after their first use.

const (
	// floorWindow and floorSegment are the window and the segment size of a
	// stream without a loan.
	floorWindow  = 3 << 20
	floorSegment = 3 << 19
	// loanLinger is how long a stream keeps its loan after it last had a
	// floorSegment buffered, if nobody waits for it.
	loanLinger = time.Second
	// loanRetry is how soon a stream that was refused a loan asks again.
	loanRetry = 250 * time.Millisecond
	// loanRefusal is how long a namespace refused a loan keeps its place
	// before others, if it does not ask again.
	loanRefusal = 2 * time.Second
	// loanSlice is how long a loan is held, from its first use (runBudget.use),
	// before it goes to another namespace, where there are not enough for all.
	// So with a slow store too every turn writes full segments.
	loanSlice = 2 * time.Second
	// recallEvery is how often refusals have all loans looked through, and
	// wantedFor how long wantedLocked's answer is good: both are work for
	// every loan or waiting run, asked for by every busy stream.
	recallEvery = 100 * time.Millisecond
	wantedFor   = 100 * time.Millisecond
	// replicaCall is how long loans give way for a replica with no room for its
	// batch: its node asks again within roomRetry. For one that connects, and
	// for a report, which come back after some seconds, it is roomWaitFor.
	replicaCall = 3 * roomRetry
)

// loan is memory held above a run's reservation. runBudget.mu guards it.
type loan struct {
	a     *roomAccount
	bytes int64
	// used is when the borrower had got something done with it that it could
	// not have done without (runBudget.use); zero: not yet.
	used time.Time
	// back asks the borrower to look whether it should give back (due); it is
	// called on a goroutine of its own.
	back func()
}

// refusal is a namespace that was refused a loan of n bytes, last at at. seq
// orders them.
type refusal struct {
	n   int64
	at  time.Time
	seq uint64
}

// borrow lends the run of a n bytes of what is neither reserved nor wanted, or
// returns nil.
func (b *runBudget) borrow(a *roomAccount, n int64, now time.Time, back func()) *loan {
	b.mu.Lock()
	defer b.mu.Unlock()
	if a.closed {
		return nil
	}
	if b.reserved+b.lent+b.wantedLocked(now)+n > b.total || b.behindLocked(a.ns, n, now) {
		b.refuseLocked(a.ns, n, now)
		return nil
	}
	if f := b.refused[a.ns]; f != nil && n >= f.n {
		delete(b.refused, a.ns)
	}
	l := &loan{a: a, bytes: n, back: back}
	if b.loans == nil {
		b.loans, b.lentTo = map[*loan]struct{}{}, map[string]int64{}
	}
	b.loans[l] = struct{}{}
	b.lentTo[a.ns] += n
	b.lent += n
	return l
}

// refuseLocked gives ns its place among the refused, or keeps the one it has,
// and has the loans looked through. The place is for the largest loan asked
// for; who asks for less does not hold it.
func (b *runBudget) refuseLocked(ns string, n int64, now time.Time) {
	f := b.refused[ns]
	fresh := f == nil || now.Sub(f.at) > loanRefusal
	if fresh {
		if b.refused == nil {
			b.refused = map[string]*refusal{}
		}
		b.refusals++
		f = &refusal{seq: b.refusals}
		b.refused[ns] = f
	}
	if n >= f.n {
		f.n, f.at = n, now
	}
	if fresh || now.Sub(b.recalled) >= recallEvery {
		b.recalled = now
		b.recallLocked(now)
	}
}

// behindLocked reports whether a loan of n to ns must wait for another
// namespace that was refused before: when ns would have more than its share
// with it, or when the other can only have its loan by turns.
func (b *runBudget) behindLocked(ns string, n int64, now time.Time) bool {
	share := b.lendShareLocked(now)
	over := b.lentTo[ns]+n > share
	own := b.refused[ns]
	if own != nil && now.Sub(own.at) > loanRefusal {
		own = nil
	}
	for other, f := range b.entitledLocked(now) {
		if other != ns && (over || f.n > share) && (own == nil || f.seq < own.seq) {
			return true
		}
	}
	return false
}

// entitledLocked is the refusals of loans that are within their namespace's
// share, as one loan always is, and that can be made once others give back.
func (b *runBudget) entitledLocked(now time.Time) iter.Seq2[string, *refusal] {
	return func(yield func(string, *refusal) bool) {
		if len(b.refused) == 0 {
			return
		}
		share, most := b.lendShareLocked(now), b.total-b.reserved-b.wantedLocked(now)
		for ns, f := range b.refused {
			if now.Sub(f.at) > loanRefusal {
				delete(b.refused, ns)
			} else if f.n <= most && b.lentTo[ns]+f.n <= max(share, f.n) && !yield(ns, f) {
				return
			}
		}
	}
}

// lendShareLocked is a namespace's share of what may be lent.
func (b *runBudget) lendShareLocked(now time.Time) int64 {
	return max(b.total-b.reserved-b.wantedLocked(now), 0) / int64(max(len(b.held), 1))
}

// repay ends l; again, or after its run left memory, nothing.
func (b *runBudget) repay(l *loan) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.repayLocked(l)
}

func (b *runBudget) repayLocked(l *loan) {
	if _, ok := b.loans[l]; !ok {
		return
	}
	delete(b.loans, l)
	b.lent -= l.bytes
	if b.lentTo[l.a.ns] -= l.bytes; b.lentTo[l.a.ns] == 0 {
		delete(b.lentTo, l.a.ns)
	}
}

// use notes that l has been of use: a segment was written in the size it
// allows, or fetched.
func (b *runBudget) use(l *loan, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.used.IsZero() {
		l.used = now
	}
}

// due reports whether l's borrower should give it back now.
func (b *runBudget) due(l *loan, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.dueLocked(now)(l)
}

// dueLocked is the test of due, for many loans.
func (b *runBudget) dueLocked(now time.Time) func(*loan) bool {
	wanted := b.wantedLocked(now)
	if b.reserved+b.lent+wanted > b.total {
		return func(*loan) bool { return true }
	}
	share := b.lendShareLocked(now)
	entitled := maps.Collect(b.entitledLocked(now))
	if len(entitled) == 0 {
		return func(*loan) bool { return false }
	}
	// The loans that go round, until there is room for all refused.
	short := b.reserved + b.lent + wanted - b.total
	for _, f := range entitled {
		short += f.n
	}
	var turns []*loan
	if short > 0 {
		for l := range b.loans {
			if l.used.IsZero() || now.Sub(l.used) < loanSlice {
				continue
			}
			for other, f := range entitled {
				if other != l.a.ns && (b.lentTo[l.a.ns] > share || f.n > share) {
					turns = append(turns, l)
					break
				}
			}
		}
		slices.SortFunc(turns, func(x, y *loan) int { return x.used.Compare(y.used) })
		for i, l := range turns {
			if short -= l.bytes; short <= 0 {
				turns = turns[:i+1]
				break
			}
		}
	}
	return func(l *loan) bool {
		if b.lentTo[l.a.ns] > max(share, l.bytes) {
			for other := range entitled {
				if other != l.a.ns {
					return true
				}
			}
		}
		return slices.Contains(turns, l)
	}
}

// wantedLocked is what the runs that wait, and a replica or report that called,
// would be given if nothing were lent: the rule of mayTakeLocked, for one after
// the other. What does not fit beside the reservations, or is held back for
// another namespace, has no use for the room and is not counted.
func (b *runBudget) wantedLocked(now time.Time) int64 {
	if age := now.Sub(b.wantedAt); b.wantedOK && age >= 0 && age < wantedFor {
		return b.wanted
	}
	b.expireLocked(now)
	sum := int64(0)
	for _, c := range b.calls {
		if now.Before(c.until) && b.reserved+c.n <= b.total {
			sum = max(sum, c.n)
		}
	}
	if len(b.waiting) > 0 {
		rule, own := b.ruleLocked(""), map[string]int64{}
		for _, w := range b.waiting {
			// One larger than the budget is loaded when nothing is reserved,
			// and then nothing is lent.
			if ns, n := w.key.ns, w.err.need; n <= b.total && rule.allows(ns, n, sum, own[ns]) {
				own[ns] += n
				sum += n
			}
		}
	}
	b.wanted, b.wantedAt, b.wantedOK = sum, now, true
	return sum
}

// recallLocked asks every borrower whose loan is due to give it back.
func (b *runBudget) recallLocked(now time.Time) {
	if len(b.loans) == 0 {
		return
	}
	due := b.dueLocked(now)
	for l := range b.loans {
		if due(l) {
			go l.back()
		}
	}
}

// callKey is who was refused: the run a report was for, or a held run that
// asked for n more.
type callKey struct {
	run runKey
	a   *roomAccount
	n   int64
}

// roomCall is n bytes asked for again before until, or granted before.
type roomCall struct {
	n     int64
	until time.Time
}

// callLocked has the loans give way to n bytes that were refused because of
// them, until the one refused has asked again, within again. Calls do not add
// up: whoever finds the room taken calls again.
func (b *runBudget) callLocked(k callKey, n int64, now time.Time, again time.Duration) {
	maps.DeleteFunc(b.calls, func(_ callKey, c roomCall) bool { return !now.Before(c.until) })
	if b.calls == nil {
		b.calls = map[callKey]roomCall{}
	}
	b.calls[k], b.wantedOK = roomCall{n, now.Add(again)}, false
	b.recallLocked(now)
}

// floorWindow and floorSegment are what a stream without a loan has.
func (c Config) floorWindow() int64  { return min(int64(c.ProducerWindow), floorWindow) }
func (c Config) floorSegment() int64 { return min(c.segmentBytes(), floorSegment) }

// floorSizes and fullSizes are the sizes of a Log's writer side without a loan
// and with one.
func (c Config) floorSizes() stream.Sizes {
	return stream.Sizes{Segment: int(c.floorSegment()), Buffer: int(c.floorWindow())}
}

func (c Config) fullSizes() stream.Sizes {
	return stream.Sizes{Segment: int(c.segmentBytes()), Buffer: int(min(c.ProducerWindow, math.MaxInt))}
}

// loanBytes is what the full window and full segments of one port take beyond
// the small ones; 0 when those are already all it may have.
func (c Config) loanBytes() int64 {
	return int64(c.ProducerWindow) - c.floorWindow() + segmentCopies*(c.segmentBytes()-c.floorSegment())
}

// windowAt is the WINDOW limit of a port at durable of which next bytes have
// arrived, which may hold window bytes: no more credit than the floor is ever
// out unused, so that a port that goes idle is back within its floor as soon as
// what it sent is durable.
func (c Config) windowAt(durable, next uint64, window int64) uint64 {
	return min(addCap(durable, uint64(window)), addCap(max(next, durable), uint64(c.floorWindow())))
}

func addCap(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// grantStreamLocked is st's WINDOW limit now (grantLocked). The caller holds
// runState.mu.
func (s *Server) grantStreamLocked(st *streamState, durable, released uint64) uint64 {
	window := s.cfg.ProducerWindow
	if s.budget.total > 0 {
		w := s.cfg.floorWindow()
		if st.loan != nil && !st.returning {
			w = int64(window)
		}
		window = s.cfg.windowAt(durable, st.log.Next(), w) - durable
	}
	return st.grantLocked(durable, released, window)
}

// borrowLocked gets st, of which bytes up to end arrive, a loan once it has a
// small segment buffered, and wakes the watcher when it can grant more. The
// caller holds runState.mu.
func (r *runState) borrowLocked(st *streamState, end uint64) {
	s := r.srv
	if s.budget.total == 0 || s.cfg.loanBytes() <= 0 {
		return
	}
	durable := st.log.Durable()
	if st.loan == nil {
		now := time.Now()
		if end < durable+uint64(s.cfg.floorSegment()) || now.Before(st.askAt) {
			return
		}
		st.loan = s.budget.borrow(r.room, s.cfg.loanBytes(), s.cfg.Segment.Now(), func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			st.wakeLocked()
		})
		if st.loan == nil {
			st.askAt = now.Add(loanRetry)
			return
		}
		st.returning, st.idleSince, st.loanFrom = false, time.Time{}, durable
		st.log.SetSizes(s.cfg.fullSizes())
	}
	if !st.returning && st.limit < addCap(durable, s.cfg.ProducerWindow) &&
		st.limit < addCap(end, uint64(s.cfg.floorWindow()/2)) {
		st.wakeLocked()
	}
}

// settleLoanLocked gives st's loan back when it is due or the stream no longer
// needs it, once what the stream holds and may still be sent fits in its
// reservation. It returns when to look again, 0: when the log or a consumer
// changes. The caller holds runState.mu. ended: the stream has no writer.
func (r *runState) settleLoanLocked(st *streamState, ended bool) time.Duration {
	if st.loan == nil {
		return 0
	}
	s := r.srv
	floor := s.cfg.floorSizes()
	durable := st.log.Durable()
	if durable >= addCap(st.loanFrom, uint64(s.cfg.segmentBytes())) {
		s.budget.use(st.loan, s.cfg.Segment.Now())
	}
	if !ended && !s.budget.due(st.loan, s.cfg.Segment.Now()) {
		if st.log.Next() >= durable+uint64(floor.Segment) {
			if st.returning {
				st.returning = false
				st.log.SetSizes(s.cfg.fullSizes())
			}
			st.idleSince = time.Time{}
			return loanLinger
		}
		now := time.Now()
		if st.idleSince.IsZero() {
			st.idleSince = now
		}
		if left := loanLinger - now.Sub(st.idleSince); left > 0 && !st.returning {
			return left
		}
	}
	st.returning = true
	st.log.SetSizes(floor)
	if st.limit > addCap(durable, uint64(floor.Buffer)) || !st.log.Within(floor) {
		return 0
	}
	s.budget.repay(st.loan)
	st.loan, st.returning = nil, false
	return 0
}

// settleEnded gives back the loans of a node whose session has ended, as what
// it sent becomes durable, unless another session takes over.
func (r *runState) settleEnded(n *nodeState) {
	for {
		left := false
		r.mu.Lock()
		if n.sess != nil || r.dropped {
			r.mu.Unlock()
			return // its watchers do it, or the run gives everything back
		}
		for _, st := range n.outputs {
			r.settleLoanLocked(st, true)
			left = left || st.loan != nil
		}
		r.mu.Unlock()
		if !left {
			return
		}
		time.Sleep(loanRetry)
	}
}

// reserveAhead is the ReserveAhead of a run's Logs.
func (r *runState) reserveAhead(n int64, back func()) (fetched, release func(), ok bool) {
	b := &r.srv.budget
	if b.total == 0 {
		return func() {}, func() {}, true
	}
	l := b.borrow(r.room, n, r.srv.cfg.Segment.Now(), back)
	if l == nil {
		return nil, nil, false
	}
	return func() { b.use(l, r.srv.cfg.Segment.Now()) }, func() { b.repay(l) }, true
}
