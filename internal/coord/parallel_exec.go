package coord

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// Defaults of stream.Options, which parts follow as segments do.
const (
	defaultPartBytes = 8 << 20
	defaultPartAge   = time.Second
)

// execution is the running lease of a session: the delivery of the batch's
// input and the output it receives, buffered per port and written by its
// flusher as parts of at most one segment (SegmentBytes). As for a
// producer's log, the reader only buffers, so it keeps taking frames while
// a write is retried, and memory is bounded by the WINDOW granted.
type execution struct {
	s     *session
	l     *lease
	start uint64
	e     batch.Execution
	in    *input

	mu       sync.Mutex // guards ports and flushAll; never held across a store call
	ports    []*partBuf
	flushAll bool          // a commit asks for every buffered byte
	wake     chan struct{} // signals the flusher: bytes buffered, or flushAll
	drained  chan struct{} // the flusher wrote a part

	ctx         context.Context // the flusher's
	cancel      context.CancelFunc
	deliverDone chan struct{}
	flushDone   chan struct{}

	starved bool // waiting for unreleased input; guarded by runState.mu
	parted  bool // a part was written; the flusher's goroutine only
	// ended: the flusher has stopped and closed every port's backpressure
	// interval; no new one opens. Guarded by mu.
	ended bool
}

// partBuf is one output port of an execution.
type partBuf struct {
	name    string
	id      uint8
	parts   []batch.Part // durable, numbered from 0
	durable uint64       // their total
	buf     []byte       // received, not yet written
	since   time.Time    // when buf got its oldest byte
	lost    uint64       // received when the flusher had ended: not kept
	granted uint64       // WINDOW limit granted
	// loan is what the port holds beyond the replica's reservation (loan.go),
	// nil: nothing. returning: it is being given back. askAt is when the port
	// may ask for one again, by the wall clock.
	loan      *loan
	returning bool
	askAt     time.Time
	loanFrom  uint64    // durable when loan was made
	mx        *streamMx // the node's port; nil without metrics
	// pressSince is when what the replica sent reached granted, while its
	// parts are not durable (zero: it has credit). See pressLocked.
	pressSince time.Time
}

// received is the end of what the replica sent. ex.mu is held.
func (pb *partBuf) received() uint64 { return pb.durable + uint64(len(pb.buf)) + pb.lost }

// pressLocked opens the port's backpressure interval at now if what the
// replica sent has used up the window granted. A part window is raised
// only by parts becoming durable (grant), never held back for a
// downstream consumer, so its reason is always durability. ex.mu is held.
func (pb *partBuf) pressLocked(now time.Time) {
	if pb.mx != nil && pb.pressSince.IsZero() && pb.received() >= pb.granted {
		pb.pressSince = now
	}
}

// accrueLocked counts the port's backpressure time up to now; with end,
// it also closes the interval, as when the window was raised again or the
// execution ended. ex.mu is held.
func (pb *partBuf) accrueLocked(now time.Time, end bool) {
	if pb.pressSince.IsZero() {
		return
	}
	if now.After(pb.pressSince) {
		pb.mx.backpressure(reasonDurability, now.Sub(pb.pressSince))
		pb.pressSince = now
	}
	if end {
		pb.pressSince = time.Time{}
	}
}

// accrue counts the backpressure time of ex's ports up to now (a scrape).
func (ex *execution) accrue(now time.Time) {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	for _, pb := range ex.ports {
		pb.accrueLocked(now, false)
	}
}

// partBytes is the size of a full part of pb: a small one while there is a
// budget and pb has no loan.
func (s *session) partBytes(pb *partBuf) int {
	if c := s.srv.cfg; s.srv.budget.total > 0 && (pb.loan == nil || pb.returning) {
		return int(c.floorSegment())
	}
	if b := s.srv.cfg.Segment.SegmentBytes; b > 0 {
		return b
	}
	return defaultPartBytes
}

func (s *session) partAge() time.Duration {
	if a := s.srv.cfg.Segment.SegmentAge; a > 0 {
		return a
	}
	return defaultPartAge
}

// bufferLimit is the most pb's array may take; 0 without a budget. ex.mu is
// held.
func (s *session) bufferLimit(pb *partBuf) int {
	switch c := s.srv.cfg; {
	case s.srv.budget.total == 0:
		return 0
	case pb.loan == nil:
		return int(c.floorWindow())
	default:
		return int(min(c.ProducerWindow, math.MaxInt))
	}
}

// grant is pb's WINDOW limit now. ex.mu is held, or pb not shared yet.
func (s *session) grant(pb *partBuf) uint64 {
	c := s.srv.cfg
	if s.srv.budget.total == 0 {
		return addCap(pb.durable, c.ProducerWindow)
	}
	w := c.floorWindow()
	if pb.loan != nil && !pb.returning {
		w = int64(c.ProducerWindow)
	}
	return c.windowAt(pb.durable, pb.received(), w)
}

// grantLocked raises pb's window to what it may have now and reports it to
// the replica. ex.mu is held.
func (ex *execution) grantLocked(pb *partBuf) {
	s := ex.s
	g := s.grant(pb)
	if g <= pb.granted {
		return
	}
	pb.granted = g
	// Closed before the WINDOW is queued: the replica never sees the
	// credit while the interval still runs.
	if !pb.pressSince.IsZero() && pb.received() < g {
		pb.accrueLocked(s.srv.cfg.Segment.Now(), true)
	}
	s.sendCtl(&wire.Window{Port: pb.id, Limit: g})
}

// borrowLocked gets pb, of which bytes up to end arrive, a loan once it has a
// small part buffered. ex.mu is held.
func (ex *execution) borrowLocked(pb *partBuf, end uint64) {
	srv := ex.s.srv
	c := srv.cfg
	if srv.budget.total == 0 || pb.loan != nil || c.loanBytes() <= 0 || end < pb.durable+uint64(c.floorSegment()) {
		return
	}
	now := time.Now()
	if now.Before(pb.askAt) {
		return
	}
	pb.returning = false
	pb.loan = srv.budget.borrow(ex.s.run.room, c.loanBytes(), c.Segment.Now(), func() { signal(ex.wake) })
	pb.loanFrom = pb.durable
	if pb.loan == nil {
		pb.askAt = now.Add(loanRetry)
	}
}

// settleLocked gives pb's loan back when it is due or pb has less than a small
// part buffered, once what pb holds and may still be sent fits in the
// replica's reservation. Only the flusher calls it, between two writes. ex.mu
// is held.
func (ex *execution) settleLocked(pb *partBuf) {
	if pb.loan == nil {
		return
	}
	srv := ex.s.srv
	w := srv.cfg.floorWindow()
	if pb.durable >= addCap(pb.loanFrom, uint64(srv.cfg.segmentBytes())) {
		srv.budget.use(pb.loan, srv.cfg.Segment.Now())
	}
	due := srv.budget.due(pb.loan, srv.cfg.Segment.Now())
	pb.returning = due || int64(len(pb.buf)) < srv.cfg.floorSegment()
	if !pb.returning || pb.granted > addCap(pb.durable, uint64(w)) || int64(len(pb.buf)) > w {
		return
	}
	if int64(cap(pb.buf)) > w {
		pb.buf = append(make([]byte, 0, len(pb.buf)), pb.buf...)
	}
	srv.budget.repay(pb.loan)
	pb.loan, pb.returning = nil, false
}

// startLease starts the lease ls handed to the session: it queues Batch
// and right after it, in order, the WINDOW of every output port (as HELLO
// does after HELLO_ACK), so no control of the execution precedes its Batch;
// then it starts the input delivery and the part flusher. Run by
// replicaLoop.
func (s *session) startLease(ls *leaseStart) {
	r, p := s.run, s.node.par
	p.hook("start", -1)
	c := ls.l.c
	ex := &execution{s: s, l: ls.l, start: c.Start, e: ls.l.e, wake: make(chan struct{}, 1),
		drained: make(chan struct{}, 1), deliverDone: make(chan struct{}), flushDone: make(chan struct{})}
	durable := map[string]uint64{}
	for i, st := range s.node.outputs {
		pb := &partBuf{name: st.key.Port, id: st.id, mx: st.mx}
		if ls.parts != nil {
			pb.parts = ls.parts[i]
			for _, part := range pb.parts {
				pb.durable += part.Len
			}
		}
		pb.granted = s.grant(pb)
		durable[pb.name] = pb.durable
		ex.ports = append(ex.ports, pb)
	}
	ex.ctx, ex.cancel = context.WithCancel(s.ctx)
	ictx, istop := context.WithCancel(s.ctx)
	r.mu.Lock()
	ex.in = &input{st: s.node.input, log: p.input, ctx: ictx, stop: istop, wake: make(chan struct{}, 1), sent: ls.from}
	if r.topo.TrimConsumed {
		// Only a run that trims has a trim point to meet; elsewhere a read
		// below one stays a loss.
		ex.in.trimmed = func(off, at uint64, err error) { s.inputTrimmed(ex, off, at, err) }
	}
	// A batch committed meanwhile is not started (DROP follows): its losers'
	// parts may be being deleted, which must not race a new part.
	if s.isClosing() || r.dropped || s.rep.lease != ls.l || c.committed {
		r.mu.Unlock()
		ex.cancel()
		istop()
		return
	}
	s.rep.ex = ex
	s.rep.dropped = false
	p.registerLocked(ex)
	r.mu.Unlock()
	var last bool // the delivery goroutine's view of ex.starved
	ex.in.starved = func(v bool) {
		if v != last {
			last = v
			s.setStarved(ex, v)
		}
	}
	if emsg := s.enqueueMsg(&wire.Batch{Start: c.Start, End: c.End, Seq: ex.e.Seq, InputFrom: ls.from, Durable: durable}); emsg != nil {
		ex.unregister()
		close(ex.deliverDone)
		close(ex.flushDone)
		s.abort(emsg)
		return
	}
	for _, pb := range ex.ports {
		_ = s.enqueueMsg(&wire.Window{Port: pb.id, Limit: pb.granted})
	}
	s.wg.Add(2)
	go func() {
		s.deliver(ex.in)
		ex.in.starved(false)
		close(ex.deliverDone)
	}()
	go ex.flusher()
}

// stop ends ex's delivery and flusher and waits for them.
func (ex *execution) stop() {
	ex.in.stop()
	ex.cancel()
	<-ex.deliverDone
	<-ex.flushDone
}

// setStarved records whether ex waits for input beyond what is released.
// While any execution of the node does, the node's consumer does not hold
// its producer back (ruling: a long record must not block itself).
func (s *session) setStarved(ex *execution, v bool) {
	r, p := s.run, s.node.par
	r.mu.Lock()
	defer r.mu.Unlock()
	if ex.starved == v {
		return
	}
	ex.starved = v
	if v {
		p.starving[ex] = struct{}{}
	} else {
		delete(p.starving, ex)
	}
	c := s.node.cons
	if was := c.unthrottled; was != (len(p.starving) > 0) {
		c.unthrottled = !was
		s.node.input.wakeLocked()
	}
}

// flusher is the only writer of ex's parts: a whole part as soon as a
// port's buffer holds one, and the rest once its oldest byte is SegmentAge
// old or a commit asks for everything. Ports take turns: the search starts
// after the port written last, so a port that keeps full parts buffered
// does not starve another's aged bytes. It writes without holding ex.mu,
// and waits for the next age deadline on one clockTimer. Transport errors
// are retried while the execution runs; a write that cannot succeed
// (batch.ErrConflict, batch.ErrCorrupt) ends the session with
// ERROR{store}, leaving the lease to its grace.
func (ex *execution) flusher() {
	s := ex.s
	defer s.wg.Done()
	defer close(ex.flushDone)
	defer ex.unregister()
	// Every end of the execution (commit, failure, DROP, the session
	// closing) stops the flusher: no backpressure interval stays open.
	defer func() {
		now := s.srv.cfg.Segment.Now()
		ex.mu.Lock()
		defer ex.mu.Unlock()
		ex.ended = true
		for _, pb := range ex.ports {
			pb.accrueLocked(now, true)
			// Nobody writes what is left: nothing more is kept of the port.
			pb.lost, pb.buf = pb.lost+uint64(len(pb.buf)), nil
			if pb.loan != nil {
				s.srv.budget.repay(pb.loan)
				pb.loan = nil
			}
		}
	}()
	tctx, tcancel := context.WithCancel(ex.ctx)
	timer := s.srv.newClockTimer(tctx)
	defer func() {
		tcancel()
		<-timer.done
	}()
	var armed time.Time // the deadline timer was last set to
	age := s.partAge()
	next := 0 // the port to look at first
	for {
		now := s.srv.cfg.Segment.Now()
		var (
			pb     *partBuf
			at, n  int
			oldest time.Time
		)
		ex.mu.Lock()
		for i := range ex.ports {
			j := (next + i) % len(ex.ports)
			q := ex.ports[j]
			ex.settleLocked(q)
			ex.grantLocked(q) // a loan that is kept after all
			size := s.partBytes(q)
			switch {
			case len(q.buf) == 0:
			case len(q.buf) >= size:
				pb, at, n = q, j, size
			case ex.flushAll || !now.Before(q.since.Add(age)):
				pb, at, n = q, j, len(q.buf)
			case oldest.IsZero() || q.since.Before(oldest):
				oldest = q.since
			}
			if pb != nil {
				break
			}
		}
		var (
			data []byte
			seq  int
		)
		if pb != nil {
			// A copy, which the cache then keeps and nobody modifies. A PUT
			// that read the buffer itself would pin its array while appends
			// grow a second one.
			data, seq = bytes.Clone(pb.buf[:n]), len(pb.parts)
		}
		ex.mu.Unlock()
		if pb == nil {
			var deadline time.Time
			if !oldest.IsZero() {
				deadline = oldest.Add(age)
			}
			if !deadline.Equal(armed) {
				timer.reset(deadline)
				armed = deadline
			}
			select {
			case <-ex.wake:
			case <-timer.C:
				armed = time.Time{}
			case <-ex.ctx.Done():
				return
			}
			continue
		}
		next = (at + 1) % len(ex.ports)
		began := time.Now()
		err := s.retry(ex.ctx, func() error {
			return batch.PutPart(ex.ctx, s.srv.cfg.Store, s.node.par.key, ex.start, ex.e, pb.name, seq, data)
		})
		if err != nil {
			if permanent(err) {
				s.abort(errMsg(wire.KindStore, "writing part %d of port %s of execution %s of batch %d: %v", seq, pb.name, ex.e, ex.start, err))
			}
			return
		}
		s.srv.cfg.Metrics.partWritten(time.Since(began))
		// Should the execution lose, its parts are forgotten when they are
		// deleted (the deleter forgets each key).
		s.srv.cfg.Cache.Add(batch.PartKey(s.node.par.key, ex.start, ex.e, pb.name, seq), data)
		if !ex.parted {
			ex.parted = true
			s.run.mu.Lock()
			addExec(&ex.l.c.started, ex.e)
			s.run.mu.Unlock()
		}
		ex.mu.Lock()
		pb.parts = append(pb.parts, batch.Part{Len: uint64(n), CRC32C: wire.CRC32C(data)})
		pb.durable += uint64(n)
		// The rest moves to the front of the same array, for the next
		// appends to fill it again.
		if pb.buf = pb.buf[:copy(pb.buf, pb.buf[n:])]; len(pb.buf) == 0 {
			pb.buf = nil
		}
		if len(pb.buf) > 0 {
			pb.since = s.srv.cfg.Segment.Now()
		}
		ex.settleLocked(pb)
		ex.grantLocked(pb)
		s.sendCtl(&wire.Ack{Port: pb.id, Durable: pb.durable})
		ex.mu.Unlock()
		signal(ex.drained)
	}
}

// registerLocked records ex's flusher as a writer of its execution's parts.
// The caller holds runState.mu.
func (p *parallelNode) registerLocked(ex *execution) {
	k := execKey{ex.start, ex.e}
	if p.flushers[k] == nil {
		p.flushers[k] = map[*execution]struct{}{}
	}
	p.flushers[k][ex] = struct{}{}
}

// unregister removes ex's flusher from the writers of its execution's
// parts.
func (ex *execution) unregister() {
	p := ex.s.node.par
	ex.s.run.mu.Lock()
	defer ex.s.run.mu.Unlock()
	k := execKey{ex.start, ex.e}
	delete(p.flushers[k], ex)
	if len(p.flushers[k]) == 0 {
		delete(p.flushers, k)
	}
	p.settleLocked()
}

// retry runs f until it succeeds, with the server's backoff, while ctx
// lives. An error that cannot succeed (permanent) is returned at once;
// otherwise the error is ctx's.
func (s *session) retry(ctx context.Context, f func() error) error {
	delay := checkpointBackoff
	for {
		err := f()
		if err == nil || permanent(err) {
			return err
		}
		if !s.srv.sleep(ctx, delay) {
			return context.Canceled
		}
		delay = min(2*delay, checkpointMaxBackoff)
	}
}

// permanent reports whether a store error cannot go away by retrying.
func permanent(err error) bool {
	return errors.Is(err, batch.ErrConflict) || errors.Is(err, batch.ErrCorrupt)
}

// running returns the session's running execution, or nil; dropped
// reports that there is none because the coordinator dropped execution
// droppedSeq, whose frames in flight are then ignored.
func (s *session) running() (ex *execution, dropped bool, droppedSeq uint64) {
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	return s.rep.ex, s.rep.ex == nil && s.rep.dropped, s.rep.droppedSeq
}

// onBatchData takes output DATA of the running execution: on a declared
// port, at exactly the bytes received so far, within the WINDOW.
func (s *session) onBatchData(m *wire.Data) *wire.ErrorMsg {
	ex, dropped, _ := s.running()
	switch {
	case ex == nil && dropped:
		return nil
	case ex == nil:
		return errMsg(wire.KindProtocol, "output DATA on port %d without a batch", m.Port)
	}
	if m.Port == wire.InputPort || int(m.Port) > len(ex.ports) {
		return errMsg(wire.KindProtocol, "no output port %d", m.Port)
	}
	pb := ex.ports[m.Port-1]
	n := uint64(len(m.Bytes))
	ex.mu.Lock()
	defer ex.mu.Unlock()
	received := pb.received()
	switch {
	case m.Offset != received:
		return errMsg(wire.KindProtocol, "DATA at %d on port %d, which holds %d bytes of this execution", m.Offset, m.Port, received)
	case n > math.MaxUint64-received || received+n > pb.granted:
		return errMsg(wire.KindProtocol, "DATA [%d,+%d) on port %d beyond window %d", m.Offset, n, m.Port, pb.granted)
	case n == 0:
		return nil
	}
	if ex.ended {
		pb.lost += n // the session is closing: no COMMIT of it can succeed
		return nil
	}
	if len(pb.buf) == 0 {
		pb.since = s.srv.cfg.Segment.Now()
	}
	ex.borrowLocked(pb, received+n)
	pb.buf = stream.AppendWithin(pb.buf, m.Bytes, s.bufferLimit(pb))
	if pb.loan != nil && !pb.returning && pb.granted-(received+n) <= uint64(s.srv.cfg.floorWindow()/2) {
		ex.grantLocked(pb)
	}
	pb.mx.received(n)
	s.trace.receivedBytes(len(m.Bytes))
	if pb.mx != nil && !ex.ended && received+n >= pb.granted {
		pb.pressLocked(s.srv.cfg.Segment.Now())
	}
	signal(ex.wake)
	return nil
}

// onBatchWindow raises the limit up to which the running batch's input
// may be delivered. Between batches it is ignored.
func (s *session) onBatchWindow(m *wire.Window) *wire.ErrorMsg {
	if m.Port != wire.InputPort {
		return errMsg(wire.KindProtocol, "WINDOW on port %d: only the input port takes it", m.Port)
	}
	ex, _, _ := s.running()
	if ex == nil {
		return nil
	}
	in := ex.in
	in.mu.Lock()
	defer in.mu.Unlock()
	if m.Limit < in.window {
		return errMsg(wire.KindProtocol, "input WINDOW %d below previous %d", m.Limit, in.window)
	}
	in.window = m.Limit
	signal(in.wake)
	return nil
}

// onInputDone stops the running batch's input delivery.
func (s *session) onInputDone(m *wire.InputDone) *wire.ErrorMsg {
	ex, dropped, _ := s.running()
	switch {
	case ex == nil && dropped:
		return nil
	case ex == nil:
		return errMsg(wire.KindProtocol, "INPUT_DONE without a batch")
	}
	ex.in.mu.Lock()
	sent := ex.in.sent
	ex.in.mu.Unlock()
	if m.At > sent {
		return errMsg(wire.KindProtocol, "INPUT_DONE at %d beyond the %d input bytes delivered", m.At, sent)
	}
	ex.in.stop()
	return nil
}

// onCommit commits the running execution: the Seq must be the lease's and
// every port named must be declared; every port's output is written; the
// lengths must equal those received; then the commit marker is created.
// Won or lost, the batch counts as committed and the lease ends. Transport
// errors are retried while the session lives; the reader waits meanwhile,
// as it does for a producer's EOS. A marker that cannot be created
// (batch.ErrConflict, batch.ErrCorrupt) ends the session with
// ERROR{store}, leaving the lease to its grace.
func (s *session) onCommit(m *wire.Commit) *wire.ErrorMsg {
	ex, dropped, seq := s.running()
	switch {
	case dropped && m.Seq == seq:
		return nil
	case ex == nil || m.Seq != ex.e.Seq:
		return errMsg(wire.KindProtocol, "COMMIT of execution %d, which this session does not run", m.Seq)
	}
	for port := range m.Ports {
		if !s.declaredPort(port) {
			return errMsg(wire.KindProtocol, "COMMIT names port %q, which the node does not have", port)
		}
	}
	c := batch.Commit{Execution: ex.e}
	ex.mu.Lock()
	for _, pb := range ex.ports {
		if got, want := pb.received(), m.Ports[pb.name]; got != want {
			ex.mu.Unlock()
			return errMsg(wire.KindProtocol, "COMMIT says %d bytes on port %s, %d were received", want, pb.name, got)
		}
	}
	ex.flushAll = true
	ex.mu.Unlock()
	signal(ex.wake)
	for !ex.flushed() {
		select {
		case <-ex.drained:
		case <-ex.flushDone: // the flusher stopped: the session is closing
			return nil
		case <-s.ctx.Done():
			return nil
		}
	}
	ex.mu.Lock()
	for _, pb := range ex.ports {
		if pb.durable == 0 {
			continue
		}
		o := batch.PortOutput{Bytes: pb.durable, Parts: append([]batch.Part(nil), pb.parts...)}
		for _, part := range pb.parts {
			o.CRC32C = wire.CRC32CCombine(o.CRC32C, part.CRC32C, int64(part.Len))
		}
		if c.Ports == nil {
			c.Ports = map[string]batch.PortOutput{}
		}
		c.Ports[pb.name] = o
	}
	ex.mu.Unlock()
	p := s.node.par
	p.hook("commit", -1)
	var (
		winner batch.Commit
		won    bool
	)
	err := s.retry(s.ctx, func() (err error) {
		winner, won, err = batch.CommitBatch(s.ctx, s.srv.cfg.Store, p.key, ex.start, c)
		return err
	})
	switch {
	case err != nil && errors.Is(err, batch.ErrConflict):
		// The same execution committed other content before: the batch is
		// committed, by that marker, and the execution counts as failed.
		s.endLease(ex, nil, &batch.Failure{Execution: ex.e, Message: commitConflictMessage}, true)
		return errMsg(wire.KindStore, "committing batch %d as %s: %v", ex.start, ex.e, err)
	case err != nil && permanent(err):
		return errMsg(wire.KindStore, "committing batch %d as %s: %v", ex.start, ex.e, err)
	case err != nil:
		return nil // the session is closing
	}
	// Read after the commit: a batch before the node's trim marker was
	// released and trimmed by another owner, and this commit, won or lost,
	// is no commit of it (the trim deleted the true one, or a stale
	// owner's leftover answered): it is not released. The batch counts as
	// committed by an unknown winner (release then finds it trimmed and
	// reads the node again), and the shim is told it lost.
	var below bool
	if err := s.retry(s.ctx, func() (err error) {
		below, err = p.belowTrim(s.ctx, ex.start)
		return err
	}); err != nil {
		return nil // the session is closing
	}
	if below {
		s.srv.cfg.Logf("run %s/%s: parallel node %s: batch %d, committed as %s, lies before the node's trim marker: released by another owner",
			s.id.Namespace, s.id.RunUID, s.id.Node, ex.start, ex.e)
		s.endLease(ex, nil, nil, true)
		return s.enqueueMsg(&wire.Committed{Seq: m.Seq, Won: false})
	}
	p.hook("committed", -1)
	if won {
		p.committedHere()
		// The lease's since is fixed when it is made.
		s.node.mx.batchCommitted(s.srv.cfg.Segment.Now().Sub(ex.l.since))
	}
	s.endLease(ex, &winner, nil, false)
	return s.enqueueMsg(&wire.Committed{Seq: m.Seq, Won: won})
}

// flushed reports whether every received byte is in a part.
func (ex *execution) flushed() bool {
	ex.mu.Lock()
	defer ex.mu.Unlock()
	for _, pb := range ex.ports {
		if len(pb.buf) > 0 || pb.lost > 0 {
			return false
		}
	}
	return true
}

// onBatchFailed ends the running lease without a commit and records the
// failure under its execution; the batch is free again once the record is
// stored. A shim whose HELLO listed names.FeatureFailedAck is answered
// BATCH_FAILED_ACK{Seq} once the execution's record is stored (ackStored):
// for the running execution; for one the coordinator dropped, only if it
// has a record (a time limit charged it); and for a report the shim
// repeats on a new session after losing the one it sent it on
// (repeatedFailure), or DROP{Seq} when nothing names that execution any
// more, and ERROR{not_owner} when the run's state is being dropped. A
// running execution whose batch turned out committed (by another owner) is
// answered DROP{Seq}: nothing is charged. Without the feature, a BATCH_FAILED of an execution the session
// does not run (and did not drop) is a protocol error.
func (s *session) onBatchFailed(m *wire.BatchFailed) *wire.ErrorMsg {
	ex, dropped, seq := s.running()
	e := batch.Execution{Slot: s.id.Slot, Attempt: s.id.Attempt, Seq: m.Seq}
	switch {
	case dropped && m.Seq == seq:
		if s.failedAck {
			s.ackStored(m.Seq, s.node.par.recordOf(e))
		}
		return nil
	case ex != nil && m.Seq == ex.e.Seq:
		done := s.endLease(ex, nil, &batch.Failure{Execution: ex.e, ExitCode: m.ExitCode, Message: m.Message}, false)
		if done == nil && s.failedAck {
			// The batch is committed (another owner's commit, learned by a
			// refresh, ended the lease before its DROP was sent): nothing is
			// charged, and the shim waiting for an answer is told DROP.
			return s.enqueueMsg(&wire.Drop{Seq: m.Seq})
		}
		s.ackStored(m.Seq, done)
		return nil
	case ex == nil && s.failedAck:
		done, dropped := s.repeatedFailure(e, m)
		if dropped {
			// The successor may hold the record: the shim redials the owner.
			return errMsg(wire.KindNotOwner, "run state dropped")
		}
		if done == nil {
			// Nothing names the execution: the shim gives the report up
			// and ends as a pod whose report never arrived.
			return s.enqueueMsg(&wire.Drop{Seq: m.Seq})
		}
		s.ackStored(m.Seq, done)
		return nil
	}
	return errMsg(wire.KindProtocol, "BATCH_FAILED of execution %d, which this session does not run", m.Seq)
}

// onGiveBack ends the session's lease of execution m.Seq without a failure
// record, at the replica's request (told to stop, it cannot finish the
// batch; or its worker failed before it was ready): the batch is free at
// once, without the lease grace and without a hold-back, and the
// execution's parts are deleted as a loser's once the batch commits (the
// execution stays among the batch's executions). Frames of a session are
// acted on in order, so a GIVE_BACK that follows the COMMIT of its
// execution finds the commit marker written and the lease ended, and is
// ignored: it never undoes a commit. So is one of an execution the
// coordinator ended meanwhile (dropped for another's commit, ended by the
// time limit). A lease restored by a claim and not started yet is given
// back as well. One from a session that holds no lease is a no-op. GIVE_BACK
// from a session whose HELLO did not list names.FeatureGiveBack, or of
// another execution than the one the session holds, is a protocol error.
func (s *session) onGiveBack(m *wire.GiveBack) *wire.ErrorMsg {
	if !s.giveBack {
		return errMsg(wire.KindProtocol, "GIVE_BACK of execution %d from a shim that did not list %s", m.Seq, names.FeatureGiveBack)
	}
	r := s.run
	ex, dropped, seq := s.running()
	switch {
	case dropped && m.Seq == seq:
		return nil
	case ex != nil && m.Seq == ex.e.Seq:
		ex.stop()
		s.dropCtl()
		r.mu.Lock()
		defer r.mu.Unlock()
		s.giveBackLocked(ex.l)
		if s.rep.ex == ex {
			s.rep.ex = nil
		}
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if l := s.rep.lease; l != nil && l.e.Seq == m.Seq && s.rep.ex == nil {
		s.giveBackLocked(l)
		s.rep.start = nil
		return nil
	}
	if ex == nil && s.rep.lease == nil {
		// Its lease ended already, or the session never had it (a Held claim
		// answered DROP crossed the shim's stop): there is nothing to give.
		return nil
	}
	return errMsg(wire.KindProtocol, "GIVE_BACK of execution %d, which this session does not run", m.Seq)
}

// giveBackLocked ends the session's lease l as given back: freed at once
// (unless something ended it meanwhile), its batch not held back, and the
// slot's attempt known to hold it no longer. The caller holds runState.mu.
func (s *session) giveBackLocked(l *lease) {
	p := s.node.par
	if _, live := p.leases[l]; live {
		p.freeLocked(l)
		l.c.heldUntil = time.Time{}
		s.node.mx.batchGivenBack()
		p.kick()
	}
	p.recordSeqLocked(l.e, l.c.Start)
	p.idleLocked(slotAttempt{l.e.Slot, l.e.Attempt}, l.e.Seq, false)
	if s.rep.lease == l {
		s.rep.lease = nil
	}
}

// ackStored sends BATCH_FAILED_ACK{seq} once done is closed, to a shim that
// listed names.FeatureFailedAck; nothing when done is nil (no record) or
// the session ends first.
func (s *session) ackStored(seq uint64, done chan struct{}) {
	if !s.failedAck || done == nil {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		select {
		case <-done:
			_ = s.enqueueMsg(&wire.BatchFailedAck{Seq: seq})
		case <-s.ctx.Done():
		}
	}()
}

// repeatedFailure answers a BATCH_FAILED of execution e that the session
// does not run: the shim reports it again after the session it first sent
// it on was lost. A record of e, pending or stored, answers: nothing is
// charged again. Otherwise a lease of e (its first report never arrived, and
// the lease waits out its grace) is charged as the first report would have
// been and ends; or, with no lease (after a restart), an uncommitted batch
// with parts of e is charged. It returns the channel of e's record, or nil
// when nothing names e (the coordinator restarted before the record was
// stored and e wrote no parts, or the lease lapsed and the batch was
// leased again or committed): onBatchFailed then answers DROP{Seq}, and
// the shim exits with the process's failure, as a pod whose report never
// arrived, which the operator counts against the node. dropped: the run's
// state is being dropped here; nothing is decided.
func (s *session) repeatedFailure(e batch.Execution, m *wire.BatchFailed) (done chan struct{}, dropped bool) {
	r, p := s.run, s.node.par
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped {
		return nil, true
	}
	if rec := p.recs[e]; rec != nil {
		return rec.done, false
	}
	f := batch.Failure{Execution: e, ExitCode: m.ExitCode, Message: m.Message}
	for l := range p.leases {
		if l.e != e {
			continue
		}
		// Charged before the lease is freed: a span the lease holds in its
		// grace gets the event before it is exported.
		done := p.chargeLocked(l.c, f, l.holderTrace())
		p.freeLocked(l)
		p.recordSeqLocked(e, l.c.Start)
		switch o := l.sess; {
		case o == s:
			s.rep.lease, s.rep.start = nil, nil
		case o != nil && o.rep.lease == l:
			o.rep.drop = l // its replicaLoop sends DROP
			signal(o.rep.kick)
		}
		p.kick()
		return done, false
	}
	for _, c := range p.cuts {
		if _, ok := c.started[e]; !ok || c.committed {
			continue
		}
		c.heldUntil = time.Time{} // a new record frees a held-back batch, as ReplicaFailed's does
		done := p.chargeLocked(c, f, s.trace)
		p.recordSeqLocked(e, c.Start)
		p.kick()
		return done, false
	}
	return nil, false
}

// endLease ends ex's lease, once its delivery and flusher have stopped and
// their unsent controls are discarded: with winner, the batch is committed
// (by whoever won), any other lease on it ends too, its live holder being
// sent DROP, and the losers this process knows are queued for deletion;
// without, it is free, after failure f, if any, is stored. committed: the
// batch is committed by a marker in the store whose content is not known
// here (a commit conflict), which release reads; f is stored all the same.
// It returns the channel of f's record, closed once stored; nil when f is
// not charged.
func (s *session) endLease(ex *execution, winner *batch.Commit, f *batch.Failure, committed bool) (done chan struct{}) {
	r, p := s.run, s.node.par
	ex.stop()
	s.dropCtl()
	r.mu.Lock()
	defer r.mu.Unlock()
	c := ex.l.c
	if (winner != nil || committed) && !c.committed {
		c.committed, c.commit = true, winner
		p.committed++
		p.committedBytes += c.End - c.Start
		if other := c.lease; other != nil && other != ex.l {
			p.freeLocked(other)
			if o := other.sess; o != nil && o != s {
				o.rep.drop = other // its replicaLoop sends DROP
				signal(o.rep.kick)
			}
		}
		p.cleanupLocked(c)
	}
	if f != nil && (!c.committed || committed) {
		done = p.chargeLocked(c, *f, s.trace)
	}
	p.freeLocked(ex.l)
	p.recordSeqLocked(ex.e, c.Start)
	if s.rep.lease == ex.l {
		s.rep.lease = nil
	}
	if s.rep.ex == ex {
		s.rep.ex = nil
	}
	p.kick()
	return done
}

// dropCtl discards ACK and WINDOW frames not yet written: they belong to
// the execution that ended.
func (s *session) dropCtl() {
	s.ctlMu.Lock()
	defer s.ctlMu.Unlock()
	clear(s.ctl)
	s.ctlOrder = s.ctlOrder[:0]
}

func (s *session) declaredPort(port string) bool {
	for _, st := range s.node.outputs {
		if st.key.Port == port {
			return true
		}
	}
	return false
}
