package coord

import (
	"errors"
	"fmt"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/wire"
)

// release releases committed batches in input order, one at a time: for
// every output port in declared order, also a port the batch wrote nothing
// to, Output.Release writes the batch's release record and wakes that
// port's readers. The batch then counts as released, and the node's
// position as a consumer of its input becomes its end. Releasing again what
// a crash left half released is harmless (Output.Release repeats).
func (p *parallelNode) release() {
	r := p.r
	for p.ctx.Err() == nil {
		now := r.srv.cfg.Segment.Now()
		r.mu.Lock()
		// A failure record of the batch is stored first, so it is not lost.
		if r.dropped || p.broken != nil || len(p.cuts) == 0 || !p.cuts[0].committed || len(p.cuts[0].pending) > 0 ||
			p.retryingLocked(now) {
			r.mu.Unlock()
			return
		}
		c, commit, outs := p.cuts[0], p.cuts[0].commit, p.outputs
		r.mu.Unlock()
		if commit == nil { // committed before this process loaded the node
			got, err := batch.LoadCommit(p.ctx, r.srv.cfg.Store, p.key, c.Start)
			if err == nil && (got == nil || r.topo.TrimConsumed) {
				// Read after the commit: a batch before the node's trim
				// marker was released by whoever trimmed, and the commit
				// found for it, if any, is a stale owner's leftover (the trim
				// deleted the true one) that must not be released. Nothing
				// is released; the node is read again and adopts the marker.
				below, terr := p.belowTrim(p.ctx, c.Start)
				if terr != nil {
					p.storeFailed()
					return
				}
				if below {
					p.askRefresh()
					return
				}
			}
			switch {
			case err == nil && got == nil:
				// Listed as committed by batch.Load, yet not there: the store
				// is inconsistent, as for a broken output.
				p.breakNode(fmt.Errorf("batch %d is listed as committed but its commit marker is not found", c.Start))
				return
			case err != nil && permanent(err):
				p.breakNode(err)
				return
			case err != nil:
				p.storeFailed()
				return
			}
			commit = got
			r.mu.Lock()
			c.commit = got
			p.cleanupLocked(c)
			r.mu.Unlock()
		}
		for i, port := range p.n.spec.Outputs {
			// Releasing again what a crash or a failed write left released
			// adds nothing: only the advance of the end is counted.
			before := outs[i].End()
			if err := outs[i].Release(p.ctx, c.Start, commit.Execution, commit.Ports[port]); err != nil {
				if errors.Is(err, batch.ErrBelowTrim) {
					p.askRefresh() // the output adopted a newer trim marker
					return
				}
				p.outputFailed(outs[i], err)
				return
			}
			p.n.outputs[i].mx.released(outs[i].End() - before)
			p.hook("released", i)
		}
		r.mu.Lock()
		p.cuts[0] = nil
		p.cuts = p.cuts[1:]
		delete(p.byStart, c.Start)
		p.releasedEnd, p.lastReleased = c.End, c.Range
		for e := range c.failed {
			p.forgetLocked(e)
		}
		p.n.cons.position = c.End
		p.n.input.wakeLocked()
		p.backoff = 0
		r.mu.Unlock()
	}
}

// complete seals every output port once the input is sealed, the last cut
// ends at its length and every batch is released; the node is then done,
// its input consumed, and every session is told to finish. An exhausted
// node is never done.
func (p *parallelNode) complete() {
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	if r.dropped || p.broken != nil || p.done || p.exhausted != nil || len(p.cuts) > 0 || p.retryingLocked(now) {
		r.mu.Unlock()
		return
	}
	length, sealed := p.input.SealedLength()
	if !sealed || p.cutEnd != length {
		r.mu.Unlock()
		return
	}
	outs := p.outputs
	r.mu.Unlock()
	for i, port := range p.n.spec.Outputs {
		if err := batch.Seal(p.ctx, r.srv.cfg.Store, p.key, port, outs[i]); err != nil {
			p.outputFailed(outs[i], err)
			return
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped {
		return
	}
	p.done = true
	p.n.cons.position, p.n.cons.finished = length, true
	p.n.input.wakeLocked()
	for _, s := range p.waiting {
		s.rep.waiting = false
	}
	p.waiting = nil
	for _, s := range p.sessions {
		s.rep.finish = true
		signal(s.rep.kick)
	}
}

// outputFailed handles a failed release or seal: an inconsistent output
// breaks the node; any other error is retried after a backoff.
func (p *parallelNode) outputFailed(o *batch.Output, err error) {
	if p.ctx.Err() != nil {
		return
	}
	if o.Err() == nil {
		p.storeFailed()
		return
	}
	p.breakNode(err)
}

// breakNode stops the node for good, in this process (an inconsistent
// output or store): the error is kept as its last error, its sessions end with it and nothing more is leased,
// released or sealed. Loading the run again tries afresh.
func (p *parallelNode) breakNode(err error) {
	r := p.r
	emsg := errMsg(wire.KindStore, "store of parallel node %s is inconsistent: %v", p.n.spec.ID, err)
	r.mu.Lock()
	if p.broken != nil || r.dropped {
		r.mu.Unlock()
		return
	}
	p.broken = emsg
	p.n.lastErr = emsg
	sessions := make([]*session, 0, len(p.sessions))
	for _, s := range p.sessions {
		sessions = append(sessions, s)
	}
	for _, s := range p.waiting {
		s.rep.waiting = false
	}
	p.waiting = nil
	r.mu.Unlock()
	for _, s := range sessions {
		s.fail(emsg)
	}
}
