package coord

import (
	"context"
	"sort"
	"time"

	"runnel.stream/runnel/internal/batch"
)

// refresh reads the node's batches from the store again (batch.Refresh)
// when it is due: when this process stored no commit of the node, loaded
// it or read it again for BatchRefresh while the node is not done, or when
// refreshNow asked for it. What it learns, cuts, commits and failure
// records another coordinator stored while it also held the run, is merged
// as loadParallel merges a fresh load (mergeLocked). Its store calls are
// bounded by StoreBound; a failure is logged and the refresh tried again
// BatchRefresh later. It returns the channels of refreshNow callers, for
// loop to close once it has released what the refresh found committed.
func (p *parallelNode) refresh() (waiters []chan struct{}) {
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	waiters, p.refreshWait = p.refreshWait, nil
	every := r.srv.cfg.BatchRefresh
	due := !r.dropped && p.broken == nil && !p.done &&
		(len(waiters) > 0 || (p.refreshAsked && !p.retryingLocked(now)) || (every > 0 && !now.Before(p.quiet.Add(every))))
	st, asked := p.state, p.refreshAsked
	if due {
		p.retainLocked()
		p.listing = true
	}
	r.mu.Unlock()
	if !due {
		return waiters
	}
	ctx, cancel := context.WithTimeout(p.ctx, r.srv.cfg.StoreBound)
	defer cancel()
	changed, err := batch.Refresh(ctx, r.srv.cfg.Store, p.key, st)
	var trimIn, trimBatches uint64
	if err == nil {
		trimIn, trimBatches, err = p.adoptOutputs(ctx, st.TrimStart)
	}
	r.mu.Lock()
	p.quiet = r.srv.cfg.Segment.Now()
	if err == nil && !r.dropped {
		err = p.adoptTrimLocked(trimIn, trimBatches)
		if err == nil {
			p.refreshAsked = false
		}
	}
	if err == nil && changed && !r.dropped {
		p.mergeLocked(st, p.quiet)
	}
	p.listing = false
	clear(p.forgotten)
	p.refreshes++
	p.retained = len(st.Cuts) + len(st.Committed) + len(st.Failures) + len(st.Started) + len(st.Losers)
	r.mu.Unlock()
	if err != nil && p.ctx.Err() == nil {
		r.srv.cfg.Logf("reading the batches of %s/%s/%s again: %v", r.key.ns, r.key.uid, p.n.spec.ID, err)
		if asked {
			p.storeFailed() // an asked refresh is tried again after the backoff
		}
	}
	return waiters
}

// adoptOutputs brings the node's outputs to the store's trim marker when
// st's (stTrim, just refreshed) or one of theirs is beyond the marker this
// process's view begins at, and returns the marker every output has
// adopted (the lowest of theirs, at or above stTrim), with its count of the
// batches before it: the node adopts that one (adoptTrimLocked). An output
// that adopted a newer one refuses to release a batch before it, and the
// node reads the store again.
func (p *parallelNode) adoptOutputs(ctx context.Context, stTrim uint64) (trimIn, batches uint64, err error) {
	r := p.r
	r.mu.Lock()
	known, outs := p.trimStart, p.outputs
	r.mu.Unlock()
	behind := stTrim > known
	for _, o := range outs {
		behind = behind || o.TrimStart() > known
	}
	if !behind {
		return known, 0, nil
	}
	trimIn = ^uint64(0)
	for _, o := range outs {
		if _, err := o.AdoptTrim(ctx); err != nil {
			return 0, 0, err
		}
		if t := o.TrimStart(); t < trimIn {
			trimIn, batches = t, o.TrimBatches()
		}
	}
	if len(outs) == 0 {
		// A node without outputs is never trimmed (batch.Trim refuses it).
		trimIn = stTrim
	}
	return trimIn, batches, nil
}

// retainLocked reduces the retained state to what this process knows: the
// newest released batch, as the cursor, and the cuts not yet released, with
// those it knows committed (its own cuts and commits included). The state
// then grows with the batches not released, not with the run, and the next
// refresh lists only what is newer. Only loop calls it once the node is
// loaded. The caller holds runState.mu.
func (p *parallelNode) retainLocked() {
	cuts := make([]batch.Range, 0, len(p.cuts)+1)
	committed := make(map[uint64]bool, len(p.cuts)+1)
	base := p.releasedEnd
	if p.releasedEnd > 0 && p.lastReleased.End == p.releasedEnd && p.lastReleased.Start < p.lastReleased.End {
		cuts = append(cuts, p.lastReleased)
		committed[p.lastReleased.Start] = true
		base = p.lastReleased.Start
	}
	for _, c := range p.cuts {
		cuts = append(cuts, c.Range)
		if c.committed {
			committed[c.Start] = true
		}
	}
	p.state.Retain(base, cuts, committed, p.outputs...)
	// Retain keeps the newest released batch, as the cursor: its records
	// were known here (and kept or forgotten) and go too. A refresh lists no
	// record of a batch released before now, so what it lists of a batch
	// released while it ran is either in recs, in forgotten (refresh sets
	// listing until its merge is done), or another owner's.
	for e, start := range p.state.FailedExecs {
		if start < p.releasedEnd {
			delete(p.state.FailedExecs, e)
		}
	}
}

// refreshDueLocked is when refresh is next due without being asked; zero
// when never. The caller holds runState.mu.
func (p *parallelNode) refreshDueLocked() time.Time {
	every := p.r.srv.cfg.BatchRefresh
	if every <= 0 || p.done || p.broken != nil {
		return time.Time{}
	}
	return p.quiet.Add(every)
}

// refreshNow asks loop to read the node's batches again at once and waits,
// bounded by StoreBound and ctx, until it has and has released what it
// found committed. A node not loaded is left alone: its load reads the
// store anyway.
func (p *parallelNode) refreshNow(ctx context.Context) {
	r := p.r
	ch := make(chan struct{})
	r.mu.Lock()
	if !p.loaded || r.dropped {
		r.mu.Unlock()
		return
	}
	p.refreshWait = append(p.refreshWait, ch)
	r.mu.Unlock()
	p.kick()
	wctx, cancel := context.WithTimeout(ctx, r.srv.cfg.StoreBound)
	defer cancel()
	select {
	case <-ch:
	case <-wctx.Done():
	case <-p.ctx.Done():
	}
}

// committedHere records that this process stored a commit of the node,
// which puts off the next refresh.
func (p *parallelNode) committedHere() {
	r := p.r
	r.mu.Lock()
	defer r.mu.Unlock()
	p.quiet = r.srv.cfg.Segment.Now()
}

// mergeLocked merges st, the node's batches as just read from the store,
// into the node's state as loadParallel does a fresh load: a cut after the
// last one known is appended (held back for the lease grace when it is not
// committed, for its holder to claim); a batch found committed counts as
// committed, its commit marker read by release, and a lease on it ends,
// its live holder being sent DROP; failure records, executions with parts
// and losers are added, and a batch they bring to MaxFailures exhausts the
// node (exhaustLocked); every failure record of a batch not released here joins recs. Leases of batches still uncommitted stay as they
// are. Batches released here are passed over. The caller holds
// runState.mu.
func (p *parallelNode) mergeLocked(st *batch.State, now time.Time) {
	p.addRecsLocked(st)
	from := sort.Search(len(st.Cuts), func(i int) bool { return st.Cuts[i].End > p.releasedEnd })
	for _, rng := range st.Cuts[from:] {
		c := p.byStart[rng.Start]
		if c == nil {
			if rng.Start != p.cutEnd {
				break // not the next cut: the chain this process holds is not the store's
			}
			c = &cut{Range: rng}
			if !st.Committed[rng.Start] {
				c.heldUntil = now.Add(p.r.srv.cfg.BatchLeaseGrace)
			}
			p.cuts = append(p.cuts, c)
			p.byStart[rng.Start] = c
			p.cutEnd = rng.End
			p.pruneSightingsLocked()
		}
		if st.Committed[rng.Start] && !c.committed {
			c.committed = true
			p.committed++
			p.committedBytes += c.End - c.Start
			if l := c.lease; l != nil {
				p.freeLocked(l)
				if o := l.sess; o != nil {
					o.rep.drop = l // its replicaLoop sends DROP
					signal(o.rep.kick)
				}
			}
		}
		for _, e := range st.Failures[rng.Start] {
			if c.failed[e] == nil {
				if c.failed == nil {
					c.failed = map[batch.Execution]chan struct{}{}
				}
				c.failed[e] = stored
			}
		}
		p.exhaustLocked(c)
		for _, e := range st.Started[rng.Start] {
			addExec(&c.execs, e)
			addExec(&c.started, e)
		}
		for _, e := range st.Losers[rng.Start] {
			addExec(&c.execs, e) // deleted once release has read the winner
		}
	}
	p.kick()
}
