package coord

import (
	"context"
	"time"

	"runnel.stream/runnel/internal/batch"
)

const (
	// maxSightings bounds parallelNode.seen; older sightings merge, which
	// can only make a short batch come earlier.
	maxSightings    = 64
	storeBackoff    = 100 * time.Millisecond
	storeMaxBackoff = 5 * time.Second
)

// loop is the node's goroutine: it ends leases past the batch time limit,
// stores failure records, reads the node's batches again when that is due,
// releases committed batches in input order, completes the node, hands out
// leases and reads the worst batch's message, then waits for a signal (a
// Ready, a commit, a failure, a session's end, input released, a
// downstream consumer moving, a refresh asked for) or for the next deadline
// (a lease's grace or time limit, the hold-back after a load of a cut,
// uncommitted batch, the batch age, a retry after a store error, the next
// refresh).
func (p *parallelNode) loop() {
	defer p.wg.Done()
	for p.ctx.Err() == nil {
		p.expire()
		p.recordFailures()
		waiters := p.refresh()
		p.release()
		for _, ch := range waiters {
			close(ch)
		}
		p.complete()
		p.assign()
		p.readWorstMessage()
		if !p.wait(p.deadline()) {
			return
		}
	}
}

// wait waits for a signal or until the server's clock reaches deadline
// (zero: none); false when the node stops.
func (p *parallelNode) wait(deadline time.Time) bool {
	return p.r.srv.waitSignal(p.ctx, p.wake, deadline)
}

// waitSignal waits for wake or until the server's clock reaches deadline
// (zero: none); false when ctx ends first.
func (s *Server) waitSignal(ctx context.Context, wake <-chan struct{}, deadline time.Time) bool {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var timer chan struct{}
	if !deadline.IsZero() {
		timer = make(chan struct{})
		go func() {
			if s.waitUntil(wctx, deadline) {
				close(timer)
			}
		}()
	}
	select {
	case <-wake:
		return true
	case <-timer:
		return true
	case <-ctx.Done():
		return false
	}
}

// clockTimer signals C once the server's clock reaches the deadline last
// set by reset; one goroutine serves it for its whole life (until its
// context ends, then done is closed), so a user that waits repeatedly
// builds no context or goroutine per wait. Without an injected
// Config.Sleep it waits on one reused time.Timer, re-reading the clock when
// it fires; with one (tests), it polls the clock with Sleep.
type clockTimer struct {
	srv  *Server
	C    chan struct{}  // signalled (capacity 1) when the deadline is reached
	set  chan time.Time // the newest deadline (capacity 1); zero: none
	done chan struct{}
}

func (s *Server) newClockTimer(ctx context.Context) *clockTimer {
	t := &clockTimer{srv: s, C: make(chan struct{}, 1), set: make(chan time.Time, 1), done: make(chan struct{})}
	go t.run(ctx)
	return t
}

// reset replaces the deadline; zero clears it. A signal for an earlier
// deadline may still be in C.
func (t *clockTimer) reset(deadline time.Time) {
	for {
		select {
		case t.set <- deadline:
			return
		default:
			select {
			case <-t.set:
			default:
			}
		}
	}
}

func (t *clockTimer) run(ctx context.Context) {
	defer close(t.done)
	var (
		deadline time.Time
		rt       *time.Timer
	)
	if t.srv.cfg.Sleep == nil {
		rt = time.NewTimer(time.Hour)
		rt.Stop()
		defer rt.Stop()
	}
	for {
		if deadline.IsZero() {
			select {
			case deadline = <-t.set:
			case <-ctx.Done():
				return
			}
			continue
		}
		d := deadline.Sub(t.srv.cfg.Segment.Now())
		if d <= 0 {
			signal(t.C)
			deadline = time.Time{}
			continue
		}
		if rt != nil {
			rt.Reset(d)
			select {
			case <-rt.C:
			case deadline = <-t.set:
				rt.Stop()
			case <-ctx.Done():
				return
			}
			continue
		}
		if !t.srv.sleep(ctx, d) {
			return
		}
		select {
		case deadline = <-t.set:
		default:
		}
	}
}

// waitUntil waits until the server's clock reaches t, re-reading it after
// each sleep; false if ctx ends first.
func (s *Server) waitUntil(ctx context.Context, t time.Time) bool {
	for {
		d := t.Sub(s.cfg.Segment.Now())
		if d <= 0 {
			return ctx.Err() == nil
		}
		if !s.sleep(ctx, d) {
			return false
		}
	}
}

// deadline is the earliest future moment at which loop has something to
// do without a signal; zero when there is none.
func (p *parallelNode) deadline() time.Time {
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	var d time.Time
	earliest := func(t time.Time) {
		if t.After(now) && (d.IsZero() || t.Before(d)) {
			d = t
		}
	}
	for l := range p.leases {
		if l.sess == nil {
			earliest(l.ended.Add(r.srv.cfg.BatchLeaseGrace))
		}
		if t := p.spec.BatchTimeout; t > 0 {
			earliest(l.since.Add(t))
		}
	}
	for _, c := range p.cuts {
		earliest(c.heldUntil)
	}
	if len(p.waiting) > 0 && len(p.seen) > 0 {
		earliest(p.seen[0].at.Add(r.srv.cfg.BatchAge))
	}
	if p.noRoom {
		earliest(now.Add(roomRetry))
	}
	earliest(p.retryAt)
	earliest(p.refreshDueLocked())
	return d
}

// retryingLocked reports whether store writes wait for retryAt; once it is
// reached it is cleared.
func (p *parallelNode) retryingLocked(now time.Time) bool {
	if p.retryAt.IsZero() {
		return false
	}
	if now.Before(p.retryAt) {
		return true
	}
	p.retryAt = time.Time{}
	return false
}

// storeFailed delays loop's next store write with a growing backoff.
func (p *parallelNode) storeFailed() {
	if p.ctx.Err() != nil {
		return
	}
	r := p.r
	r.mu.Lock()
	defer r.mu.Unlock()
	p.backoff = min(max(2*p.backoff, storeBackoff), storeMaxBackoff)
	p.retryAt = r.srv.cfg.Segment.Now().Add(p.backoff)
}

// assign ends the leases whose grace has passed and hands batches to the
// waiting sessions in order: the oldest cut batch that has no commit and no
// lease, or else a new cut. No new batch is handed out while an output
// port is further ahead of a downstream consumer than that edge's lag
// limit, nor while the memory budget has no room for one more working
// replica, nor ever once the node is exhausted: its waiting sessions wait as
// when there is nothing to lease.
func (p *parallelNode) assign() {
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	p.noRoom = false
	if r.dropped {
		return
	}
	// On a broken or finished node too: it keeps its memory reserved until
	// its leases are gone.
	for l := range p.leases {
		if l.sess == nil && !now.Before(l.ended.Add(r.srv.cfg.BatchLeaseGrace)) {
			l.trace.leaseLapsed(now, l.c.Start)
			p.freeLocked(l)
			p.n.mx.leaseLapsed()
		}
	}
	p.settleLocked()
	if p.broken != nil || p.done || p.exhausted != nil {
		return
	}
	released := p.input.Released()
	p.observeLocked(released, now)
	for len(p.waiting) > 0 {
		s := p.waiting[0]
		if s.isClosing() {
			p.unwaitLocked(s)
			continue
		}
		if p.outputThrottledLocked() {
			return
		}
		c := p.freeCutLocked(now)
		if c == nil {
			rng, ok := p.nextCutLocked(released, now)
			if !ok || p.retryingLocked(now) {
				return
			}
			r.mu.Unlock()
			got, err := batch.Cut(p.ctx, r.srv.cfg.Store, p.key, rng)
			below := false
			if err == nil {
				// Read after the cut: a cut before the node's trim marker
				// is one this process's view had not caught up with (the
				// true one is gone and the create may have won with another
				// end); taking it would let the chain held here diverge
				// from the store's. The node is read again instead.
				below, err = p.belowTrim(p.ctx, got.Start)
			}
			if err != nil {
				p.storeFailed()
			}
			if below {
				p.askRefresh()
			}
			r.mu.Lock()
			if err != nil || below || r.dropped || got.Start != p.cutEnd {
				return
			}
			p.backoff = 0
			c = &cut{Range: got}
			p.cuts = append(p.cuts, c)
			p.byStart[got.Start] = c
			p.cutEnd = got.End
			p.pruneSightingsLocked()
			continue // the waiting list may have changed meanwhile
		}
		if !p.reserveReplicaLocked(now, p.unclaimedLocked(now)) {
			p.noRoom = true
			return
		}
		p.unwaitLocked(s)
		l := &lease{c: c, e: batch.Execution{Slot: s.id.Slot, Attempt: s.id.Attempt, Seq: s.rep.readySeq}, sess: s, since: now}
		c.lease = l
		p.leases[l] = struct{}{}
		p.recordSeqLocked(l.e, c.Start)
		delete(p.empty, slotAttempt{s.id.Slot, s.id.Attempt})
		addExec(&c.execs, l.e)
		s.rep.lease = l
		s.rep.start = &leaseStart{l: l, from: inputFrom(c.Start)}
		signal(s.rep.kick)
	}
}

// freeCutLocked returns the oldest cut batch without commit and lease that
// is not held back: neither waiting for a failure record to be stored nor,
// having been cut before the node was loaded, within its hold-back.
func (p *parallelNode) freeCutLocked(now time.Time) *cut {
	for _, c := range p.cuts {
		if !c.committed && c.lease == nil && len(c.pending) == 0 && !now.Before(c.heldUntil) {
			return c
		}
	}
	return nil
}

// nextCutLocked is the next batch to cut (design section 4): batchBytes
// when that much released input lies beyond the last cut; otherwise up to
// the released offset when the input is sealed or its oldest uncut byte has
// waited BatchAge; otherwise none.
func (p *parallelNode) nextCutLocked(released uint64, now time.Time) (batch.Range, bool) {
	if released <= p.cutEnd {
		return batch.Range{}, false
	}
	if released-p.cutEnd >= p.spec.BatchBytes {
		return batch.Range{Start: p.cutEnd, End: p.cutEnd + p.spec.BatchBytes}, true
	}
	whole := batch.Range{Start: p.cutEnd, End: released}
	if length, sealed := p.input.SealedLength(); sealed && released >= length {
		return whole, true
	}
	if len(p.seen) > 0 && !now.Before(p.seen[0].at.Add(p.r.srv.cfg.BatchAge)) {
		return whole, true
	}
	return batch.Range{}, false
}

// observeLocked records when released input beyond the last cut was first
// seen.
func (p *parallelNode) observeLocked(released uint64, now time.Time) {
	last := p.cutEnd
	if n := len(p.seen); n > 0 {
		last = p.seen[n-1].off
	}
	if released <= last {
		return
	}
	p.seen = append(p.seen, sighting{off: released, at: now})
	if len(p.seen) > maxSightings {
		p.seen[1].at = p.seen[0].at
		p.seen = p.seen[1:]
	}
}

// pruneSightingsLocked forgets sightings the last cut covers; the first
// remaining one dates the oldest uncut byte.
func (p *parallelNode) pruneSightingsLocked() {
	i := 0
	for i < len(p.seen) && p.seen[i].off <= p.cutEnd {
		i++
	}
	p.seen = append(p.seen[:0], p.seen[i:]...)
}

// outputThrottledLocked reports whether some output port's released end
// is more than an unfinished downstream consumer's lag limit ahead of it.
func (p *parallelNode) outputThrottledLocked() bool {
	for i, st := range p.n.outputs {
		if st.throttledLocked(p.outputs[i].End()) {
			return true
		}
	}
	return false
}
