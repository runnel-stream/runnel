package coord

import (
	"maps"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/wire"
)

// dispatchParallel acts on one frame from a replica's shim. Input ACK and
// EOS carry nothing for a parallel node (its consumer position is the end
// of the last released batch) and are ignored; an output EOS is not part
// of its protocol (a batch ends with COMMIT).
func (s *session) dispatchParallel(f wire.Frame) *wire.ErrorMsg {
	m, err := wire.Decode(f)
	if err != nil {
		return errMsg(wire.KindProtocol, "%v", err)
	}
	switch m := m.(type) {
	case *wire.Ready:
		return s.onReady(m)
	case *wire.Data:
		return s.onBatchData(m)
	case *wire.Window:
		return s.onBatchWindow(m)
	case *wire.InputDone:
		return s.onInputDone(m)
	case *wire.Commit:
		return s.onCommit(m)
	case *wire.BatchFailed:
		return s.onBatchFailed(m)
	case *wire.GiveBack:
		return s.onGiveBack(m)
	case *wire.Ack:
		if m.Port != wire.InputPort {
			return errMsg(wire.KindProtocol, "ACK on output port %d", m.Port)
		}
		return nil
	case *wire.EOS:
		if m.Port != wire.InputPort {
			return errMsg(wire.KindProtocol, "EOS on output port %d of a parallel node", m.Port)
		}
		return nil
	case *wire.ErrorMsg:
		s.run.mu.Lock()
		if s.node.par.sessions[s.id.Slot] == s {
			s.node.lastErr = m
		}
		s.run.mu.Unlock()
		s.shimFailed = true
		s.fail(nil)
		return nil
	case *wire.Ping:
		s.enqueue(wire.Frame{Type: wire.TPing})
		return nil
	default:
		return errMsg(wire.KindProtocol, "unexpected frame type %d from a replica", f.Type)
	}
}

// onReady: without Held, the session waits for a batch, as execution
// Ready.Seq, which must exceed every Seq this slot's attempt used, except
// that the newest one may be repeated after a reconnect: it gets the lease
// it names back while that lease waits for its session (the BATCH was lost
// on the way), and DROP when that lease is gone. An older Seq is a
// protocol error. With Held, it claims the batch it still holds. A done node answers
// FINISH.
func (s *session) onReady(m *wire.Ready) *wire.ErrorMsg {
	r, p := s.run, s.node.par
	r.mu.Lock()
	switch {
	case p.done:
		r.mu.Unlock()
		return s.enqueueMsg(&wire.Finish{})
	case p.broken != nil:
		emsg := p.broken
		r.mu.Unlock()
		return emsg
	case s.rep.lease != nil || s.rep.waiting:
		r.mu.Unlock()
		return errMsg(wire.KindProtocol, "READY while holding or awaiting a batch")
	}
	if m.Held != nil {
		r.mu.Unlock()
		return s.claim(m.Held, false)
	}
	sa := slotAttempt{s.id.Slot, s.id.Attempt}
	if last, ok := p.seqs[sa]; ok && m.Seq <= last.seq {
		if m.Seq < last.seq {
			r.mu.Unlock()
			return errMsg(wire.KindProtocol, "READY with execution %d, older than execution %d already used", m.Seq, last.seq)
		}
		e := batch.Execution{Slot: s.id.Slot, Attempt: s.id.Attempt, Seq: m.Seq}
		c := p.byStart[last.start]
		if c != nil && c.lease != nil && c.lease.e == e {
			if c.lease.sess == nil || c.lease.sess.isClosing() {
				r.mu.Unlock()
				return s.claim(&wire.Held{Start: c.Start, End: c.End, Seq: m.Seq, InputReceived: inputFrom(c.Start)}, true)
			}
			r.mu.Unlock()
			return errMsg(wire.KindProtocol, "READY repeats execution %d, which another session holds", m.Seq)
		}
		// The lease of execution m.Seq is gone (freed after its grace,
		// ended by the time limit, committed) or its batch was never
		// handed out: the replica holds nothing and asks again with a
		// newer execution.
		p.idleLocked(sa, m.Seq, false)
		r.mu.Unlock()
		return s.enqueueMsg(&wire.Drop{Seq: m.Seq})
	}
	// The attempt holds nothing now, whatever lease it had before.
	p.idleLocked(sa, 0, true)
	maps.DeleteFunc(p.empty, func(o slotAttempt, _ bool) bool { return o.slot == sa.slot })
	p.empty[sa] = true
	s.rep.waiting, s.rep.readySeq = true, m.Seq
	p.waiting = append(p.waiting, s)
	r.mu.Unlock()
	p.kick()
	return nil
}

// claim restores the lease a reconnecting replica holds: the batch must be
// cut as named, not committed, not leased to another execution, the
// execution not failed (a time limit or a reported pod failure ended it),
// and the Seq not known to belong to another batch; otherwise the answer is
// DROP. A batch held back since the node was loaded is leased at once. A
// cut with another execution's failure record still pending is restored
// all the same, by design: the record bars only its own execution. The
// output durable per port is what the store holds under the execution.
// unseen: the shim never received the lease (a repeated READY), so it can
// have sent no output.
func (s *session) claim(h *wire.Held, unseen bool) *wire.ErrorMsg {
	r, p := s.run, s.node.par
	e := batch.Execution{Slot: s.id.Slot, Attempt: s.id.Attempt, Seq: h.Seq}
	for port := range h.Sent {
		if !s.declaredPort(port) {
			return errMsg(wire.KindProtocol, "HELD names port %q, which the node does not have", port)
		}
	}
	// gone reports why the batch cannot be claimed; the caller holds r.mu.
	gone := func() (*cut, bool) {
		c := p.byStart[h.Start]
		used, known := p.seqs[slotAttempt{e.Slot, e.Attempt}]
		switch {
		case c == nil || c.End != h.End || c.committed:
			return nil, true
		case c.lease != nil && c.lease.e != e:
			return nil, true
		case c.failed[e] != nil:
			return nil, true
		case known && used.seq == e.Seq && used.start != h.Start:
			return nil, true
		}
		return c, false
	}
	r.mu.Lock()
	if used, known := p.seqs[slotAttempt{e.Slot, e.Attempt}]; known && e.Seq < used.seq {
		r.mu.Unlock()
		return errMsg(wire.KindProtocol, "HELD execution %d is older than execution %d of this slot's attempt", e.Seq, used.seq)
	}
	c, drop := gone()
	if drop {
		p.idleLocked(slotAttempt{e.Slot, e.Attempt}, e.Seq, false)
	}
	released := p.input.Released()
	var stale *execution // the execution of the stale session this one replaces
	if !drop && c.lease != nil && c.lease.sess != nil && c.lease.sess != s {
		stale = c.lease.sess.rep.ex
	}
	r.mu.Unlock()
	if drop {
		return s.enqueueMsg(&wire.Drop{Seq: h.Seq})
	}
	if stale != nil {
		// Its session is closing; a part it is still writing must be in the
		// store before the parts are listed.
		<-stale.flushDone
	}
	if h.InputReceived < inputFrom(c.Start) {
		return errMsg(wire.KindProtocol, "HELD input received %d before %d", h.InputReceived, inputFrom(c.Start))
	}
	if h.InputReceived > released {
		// This process's view of the input may be behind what the replica
		// got from another owner (an upstream Log up to a Follow interval
		// behind, or an upstream parallel node's output that is not
		// refreshed): retryable, the shim reconnects and the view catches
		// up. An upstream parallel node is read again first, so that the
		// next claim finds what another owner released.
		if up := r.nodes[s.node.input.key.Node].par; up != nil {
			up.refreshNow(s.ctx)
		}
		return errMsg(wire.KindStore, "HELD input received %d beyond the input released here (%d)", h.InputReceived, released)
	}
	parts := make([][]batch.Part, len(s.node.outputs))
	for i, st := range s.node.outputs {
		var err error
		if parts[i], err = batch.ListParts(s.ctx, s.srv.cfg.Store, p.key, c.Start, e, st.key.Port); err != nil {
			return errMsg(wire.KindStore, "listing parts of %s: %v", e, err)
		}
		var durable uint64
		for _, part := range parts[i] {
			durable += part.Len
		}
		if unseen && durable > 0 {
			return errMsg(wire.KindProtocol, "READY repeats execution %d, which has output", h.Seq)
		}
		if !unseen && h.Sent[st.key.Port] < durable {
			return errMsg(wire.KindProtocol, "HELD says %d bytes sent on port %s, %d are durable", h.Sent[st.key.Port], st.key.Port, durable)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c, drop = gone()
	switch {
	case r.dropped:
		return errMsg(wire.KindNotOwner, "run state dropped")
	case drop:
		p.idleLocked(slotAttempt{e.Slot, e.Attempt}, e.Seq, false)
		return s.enqueueMsg(&wire.Drop{Seq: h.Seq})
	}
	l := c.lease
	if l == nil {
		if !p.reserveReplicaLocked(s.srv.cfg.Segment.Now(), 0) {
			// The shim reconnects and claims again. Once the batch is no
			// longer held back it may go to another replica, and the claim
			// is then answered DROP: work is repeated, nothing fails.
			return errMsg(wire.KindNoRoom, "%s: batch %d cannot go on yet", WaitingForRoom, h.Start)
		}
		l = &lease{c: c, e: e, since: s.srv.cfg.Segment.Now()}
		c.lease = l
		p.leases[l] = struct{}{}
	}
	l.sess = s
	l.releaseTrace() // the session that held it in its grace is done
	p.recordSeqLocked(e, c.Start)
	// The attempt holds this batch again: an earlier DROP of the same
	// claim (lost on the way) marked it idle. Cleared here, not in
	// recordSeqLocked, which endLease also calls when the attempt really
	// let go.
	if u := p.seqs[slotAttempt{e.Slot, e.Attempt}]; u.seq == e.Seq && u.idle {
		u.idle = false
		p.seqs[slotAttempt{e.Slot, e.Attempt}] = u
	}
	c.heldUntil = time.Time{}
	addExec(&c.execs, e)
	for _, ps := range parts {
		if len(ps) > 0 {
			addExec(&c.started, e)
		}
	}
	s.rep.lease = l
	s.rep.start = &leaseStart{l: l, from: h.InputReceived, parts: parts}
	signal(s.rep.kick)
	return nil
}

// replicaLoop starts the leases handed to the session, sends DROP for its
// lease when another execution's commit ended it, and sends FINISH once
// the node is done. Lease frames are sent here, not by loop, so loop
// never waits for a slow peer.
func (s *session) replicaLoop() {
	defer s.wg.Done()
	r := s.run
	for {
		select {
		case <-s.rep.kick:
		case <-s.closing:
			return
		}
		r.mu.Lock()
		ls := s.rep.start
		s.rep.start = nil
		fin := s.rep.finish && !s.rep.finished
		if fin {
			s.rep.finished = true
		}
		dl := s.rep.drop
		s.rep.drop = nil
		r.mu.Unlock()
		if ls != nil {
			s.startLease(ls)
		}
		if dl != nil {
			s.dropLease(dl)
		}
		if fin {
			_ = s.enqueueMsg(&wire.Finish{})
		}
	}
}

// dropLease ends the session's lease l, which another execution's commit
// ended, and sends DROP: serialised with the session's frames (dispatchMu),
// so no frame of the reader acts on the execution meanwhile.
func (s *session) dropLease(l *lease) {
	r := s.run
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
	if s.isClosing() {
		return
	}
	r.mu.Lock()
	held := s.rep.lease == l
	ex := s.rep.ex
	if ex != nil && ex.l != l {
		ex = nil
	}
	if held {
		s.rep.lease = nil
	}
	if ex != nil {
		s.rep.ex = nil
	}
	if held {
		s.rep.dropped, s.rep.droppedSeq = true, l.e.Seq
	}
	r.mu.Unlock()
	if !held {
		return
	}
	if ex != nil {
		ex.stop()
		s.dropCtl()
	}
	_ = s.enqueueMsg(&wire.Drop{Seq: l.e.Seq})
}
