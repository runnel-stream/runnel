package coord

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/wire"
)

// Errors of ReplicaFailed, which the API maps to its status codes.
var (
	// ErrNotFound: the run, or the node in it, is unknown, or the node is
	// not parallel.
	ErrNotFound = errors.New("coord: not found")
	// ErrInvalid: an argument is out of range.
	ErrInvalid = errors.New("coord: invalid argument")
	// ErrReplicaConnected: the replica reported dead still has a live
	// session.
	ErrReplicaConnected = errors.New("coord: replica still connected")
)

const (
	// sweepInterval paces the deletion of the losers a load found: one
	// batch per interval per node.
	sweepInterval = time.Second
	// commitConflictMessage is the failure recorded when an execution's
	// commit meets a marker of the same execution with other content.
	commitConflictMessage = "commit conflict: the execution committed other output before"
)

// cutMessage cuts a failure message to batch.MaxMessageBytes at a UTF-8
// boundary, as batch.RecordFailure stores it.
func cutMessage(m string) string {
	if len(m) <= batch.MaxMessageBytes {
		return m
	}
	i := batch.MaxMessageBytes
	for i > 0 && !utf8.RuneStart(m[i]) {
		i--
	}
	return m[:i]
}

// chargeLocked counts failure f against batch c, once per execution: the
// record is queued for loop to store, and the batch is not leased until it
// is; tr, the span of the session that held the batch (nil: none), gets
// the event. A failure that brings c to MaxFailures exhausts the node at
// once, before its record is stored (exhaustLocked). An execution that has
// a record already (of this batch or of another one recs holds) is not
// counted again: no metric, no event. It returns a channel closed once the
// record is stored. The caller holds runState.mu.
func (p *parallelNode) chargeLocked(c *cut, f batch.Failure, tr *sessionTrace) chan struct{} {
	if done, ok := c.failed[f.Execution]; ok {
		return done // the first record stands
	}
	if rec := p.recs[f.Execution]; rec != nil {
		return rec.done
	}
	f.Message = cutMessage(f.Message)
	done := make(chan struct{})
	if c.failed == nil {
		c.failed = map[batch.Execution]chan struct{}{}
	}
	c.failed[f.Execution] = done
	p.addRecLocked(f.Execution, &failRec{start: c.Start, done: done, pod: podFlagOf(f.Pod)})
	c.pending = append(c.pending, pendingFailure{f: f, done: done})
	p.exhaustLocked(c)
	p.n.mx.batchFailed()
	tr.batchFailed(p.r.srv.cfg.Segment.Now(), c.Start, f)
	c.message, c.msgRead = f.Message, true
	p.kick()
	return done
}

// addRecsLocked adds the failure records st lists to recs, as stored
// records whose bodies are not read yet, also of a batch released here
// meanwhile: it may be another owner's pod record (the two-owner window),
// which must still answer that pod's report (ruling R1). A record this
// process forgot while the refresh's listing was in flight is passed over:
// it was known here and can decide nothing. The caller holds runState.mu.
func (p *parallelNode) addRecsLocked(st *batch.State) {
	for e, start := range st.FailedExecs {
		if _, forgotten := p.forgotten[e]; p.recs[e] == nil && !forgotten {
			p.addRecLocked(e, &failRec{start: start, done: stored})
		}
	}
}

// addRecLocked adds rec, the record of e, to recs and its pod's index; a
// pod's newest record that it replaces may be forgotten now. The caller
// holds runState.mu.
func (p *parallelNode) addRecLocked(e batch.Execution, rec *failRec) {
	k := slotAttempt{e.Slot, e.Attempt}
	p.recs[e] = rec
	pr := p.recsByPod[k]
	if pr == nil {
		pr = &podRecs{execs: map[batch.Execution]struct{}{}, newest: e}
		p.recsByPod[k] = pr
	}
	pr.execs[e] = struct{}{}
	if e.Seq > pr.newest.Seq {
		old := pr.newest
		pr.newest = e
		p.forgetLocked(old)
	}
}

// forgetLocked drops e's record from recs once it can decide no answer: its
// batch is released, it was not written for a pod's death report (and its
// body was read, or this process wrote it) and it is not its pod's newest.
// The caller holds runState.mu.
func (p *parallelNode) forgetLocked(e batch.Execution) {
	rec := p.recs[e]
	if rec == nil || rec.pod != podNo || rec.start >= p.releasedEnd {
		return
	}
	k := slotAttempt{e.Slot, e.Attempt}
	pr := p.recsByPod[k]
	if pr.newest == e {
		return
	}
	delete(p.recs, e)
	delete(pr.execs, e)
	if p.listing {
		p.forgotten[e] = struct{}{}
	}
}

// recordOf is the channel of execution e's failure record, closed once it
// is stored; nil when e has none.
func (p *parallelNode) recordOf(e batch.Execution) chan struct{} {
	p.r.mu.Lock()
	defer p.r.mu.Unlock()
	if rec := p.recs[e]; rec != nil {
		return rec.done
	}
	return nil
}

// podRecordLocked looks for a failure record of the pod k written for a
// report of its death: rec is it, if known; otherwise unread are the pod's
// records whose bodies were not read yet, newest first. The caller holds
// runState.mu.
func (p *parallelNode) podRecordLocked(k slotAttempt) (rec *failRec, unread []batch.Execution) {
	pr := p.recsByPod[k]
	if pr == nil {
		return nil, nil
	}
	for e := range pr.execs {
		switch r := p.recs[e]; r.pod {
		case podYes:
			return r, nil
		case podUnread:
			unread = append(unread, e)
		}
	}
	slices.SortFunc(unread, func(a, b batch.Execution) int { return compareExecutions(b, a) })
	return nil, unread
}

// readPodFlags reads the bodies of the records of execs, in order, and
// notes in recs whether each was written for a pod's death report, up to
// the first that was. A record not found counts as not.
func (p *parallelNode) readPodFlags(ctx context.Context, execs []batch.Execution) error {
	r := p.r
	ctx, cancel := context.WithTimeout(ctx, r.srv.cfg.StoreBound)
	defer cancel()
	for _, e := range execs {
		r.mu.Lock()
		rec := p.recs[e]
		r.mu.Unlock()
		if rec == nil {
			continue // read and forgotten meanwhile
		}
		f, err := batch.LoadFailure(ctx, r.srv.cfg.Store, p.key, rec.start, e)
		if err != nil {
			return err
		}
		pod := f != nil && f.Pod
		r.mu.Lock()
		rec.pod = podFlagOf(pod)
		p.forgetLocked(e)
		r.mu.Unlock()
		if pod {
			return nil
		}
	}
	return nil
}

// exhaustLocked exhausts the node on c when no batch did before, the node
// has a limit (MaxFailures) and c, not committed, has that many failures,
// stored or pending, of whatever kind (a shim's report, the operator's, a
// time limit, a commit conflict): from then on assign leases no batch and
// complete never seals the node, while batches already held may commit and
// be released. The operator fails the run on it (ParallelStatus.Exhausted).
// The caller holds runState.mu.
func (p *parallelNode) exhaustLocked(c *cut) {
	if lim := p.spec.MaxFailures; lim <= 0 || p.exhausted != nil || c.committed || len(c.failed) < lim {
		return
	}
	p.exhausted = c
}

// expire ends every lease held longer than the node's batch time limit,
// measured from when this process granted or restored it: the failure is
// charged to the batch, and a holder still connected is sent DROP.
func (p *parallelNode) expire() {
	limit := p.spec.BatchTimeout
	if limit <= 0 {
		return
	}
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped {
		return
	}
	for l := range p.leases {
		if now.Before(l.since.Add(limit)) {
			continue
		}
		// Charged before the lease is freed: a span the lease holds in its
		// grace gets the event before it is exported.
		p.chargeLocked(l.c, batch.Failure{Execution: l.e, Message: fmt.Sprintf("batch ran longer than %s", limit)}, l.holderTrace())
		p.freeLocked(l)
		if s := l.sess; s != nil && s.rep.lease == l {
			s.rep.drop = l // its replicaLoop sends DROP
			signal(s.rep.kick)
		}
	}
}

// recordFailures stores the queued failure records, oldest batch first; a
// store error delays the next attempt with loop's backoff.
func (p *parallelNode) recordFailures() {
	r := p.r
	for p.ctx.Err() == nil {
		now := r.srv.cfg.Segment.Now()
		r.mu.Lock()
		if r.dropped || p.retryingLocked(now) {
			r.mu.Unlock()
			return
		}
		var c *cut
		for _, k := range p.cuts {
			if len(k.pending) > 0 {
				c = k
				break
			}
		}
		if c == nil {
			r.mu.Unlock()
			return
		}
		pf := c.pending[0]
		r.mu.Unlock()
		if err := batch.RecordFailure(p.ctx, r.srv.cfg.Store, p.key, c.Start, pf.f); err != nil {
			p.storeFailed()
			return
		}
		r.mu.Lock()
		c.pending = c.pending[1:]
		close(pf.done)
		p.backoff = 0
		r.mu.Unlock()
		p.kick() // the batch may be free now
	}
}

// worstLocked is the uncommitted batch with the most failures, the lowest
// input offset on a tie; nil when no uncommitted batch has one. Failures
// still pending count, so after a crash between a lease's end and the
// record being stored the next owner may show one failure fewer.
func (p *parallelNode) worstLocked() *cut {
	var w *cut
	for _, c := range p.cuts {
		if !c.committed && len(c.failed) > 0 && (w == nil || len(c.failed) > len(w.failed)) {
			w = c
		}
	}
	return w
}

// readWorstMessage reads the message of one failure record of the
// exhausted batch, or else of the worst, when this process knows none (its
// failures were found by loading). A batch counts as read once a GET
// succeeded; a failed GET is retried after loop's backoff.
func (p *parallelNode) readWorstMessage() {
	r := p.r
	now := r.srv.cfg.Segment.Now()
	r.mu.Lock()
	c := p.exhausted
	if c == nil || c.msgRead {
		c = p.worstLocked()
	}
	if c == nil || c.msgRead || p.retryingLocked(now) {
		r.mu.Unlock()
		return
	}
	execs := make([]batch.Execution, 0, len(c.failed))
	for e := range c.failed {
		execs = append(execs, e)
	}
	r.mu.Unlock()
	e := slices.MaxFunc(execs, compareExecutions)
	f, err := batch.LoadFailure(p.ctx, r.srv.cfg.Store, p.key, c.Start, e)
	if err != nil && !permanent(err) {
		p.storeFailed()
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c.msgRead = true
	p.backoff = 0
	if err == nil && f != nil && c.message == "" {
		c.message = f.Message
	}
}

// compareExecutions orders executions by slot, attempt and Seq.
func compareExecutions(a, b batch.Execution) int {
	switch {
	case a.Slot != b.Slot:
		return a.Slot - b.Slot
	case a.Attempt != b.Attempt:
		return a.Attempt - b.Attempt
	case a.Seq < b.Seq:
		return -1
	case a.Seq > b.Seq:
		return 1
	}
	return 0
}

// cleanupLocked queues for deletion every execution this process knows on
// the committed batch c except the winner, once the winner is known. The
// caller holds runState.mu.
func (p *parallelNode) cleanupLocked(c *cut) {
	if c.commit == nil || c.cleaned {
		return
	}
	c.cleaned = true
	for e := range c.execs {
		if e != c.commit.Execution {
			p.cleanQ = append(p.cleanQ, execKey{c.Start, e})
		}
	}
	if len(p.cleanQ) > 0 {
		signal(p.cleanWake)
	}
}

// clean is the node's cleanup goroutine: it deletes the parts of losing
// executions, those of batches committed here at once, those a load found
// one batch per sweepInterval. A deletion waits until no flusher of this
// process writes that execution's parts; the deletions queued behind it
// wait too (head of line), which a flusher's end, soon after its lease
// was dropped, bounds. A failed deletion is logged once per batch and left
// to the next load.
func (p *parallelNode) clean() {
	defer p.wg.Done()
	r := p.r
	logged := map[uint64]bool{}
	for p.ctx.Err() == nil {
		now := r.srv.cfg.Segment.Now()
		var (
			todo     []execKey
			deadline time.Time
		)
		r.mu.Lock()
		switch {
		case len(p.cleanQ) > 0:
			todo = []execKey{p.cleanQ[0]}
			p.cleanQ = p.cleanQ[1:]
		case len(p.sweep) > 0 && !now.Before(p.nextSweep):
			todo = p.sweep[0]
			p.sweep = p.sweep[1:]
			p.nextSweep = now.Add(sweepInterval)
		case len(p.sweep) > 0:
			deadline = p.nextSweep
		}
		r.mu.Unlock()
		if todo == nil {
			if !r.srv.waitSignal(p.ctx, p.cleanWake, deadline) {
				return
			}
			continue
		}
		for _, k := range todo {
			if !p.awaitFlushers(k) {
				return
			}
			if err := p.deleteLoser(k); err != nil {
				if p.ctx.Err() != nil {
					return
				}
				if !logged[k.start] {
					logged[k.start] = true
					r.srv.cfg.Logf("parallel node %s/%s/%s: deleting the parts of execution %s of batch %d: %v",
						r.key.ns, r.key.uid, p.n.spec.ID, k.e, k.start, err)
				}
			}
		}
	}
}

// deleteLoser deletes the parts of k, a losing execution, through the
// process's deleter (counted for reasonLoser; the deleter also drops them
// from the segment cache, where this process's flushers put them), as
// listed just before. Why no live run needs them: the batch has a winner,
// its commit marker names another execution, and only the winner's parts
// are ever released or read; a loser's flusher of this process has ended
// (awaitFlushers).
func (p *parallelNode) deleteLoser(k execKey) error {
	srv := p.r.srv
	objs, err := batch.ExecutionObjects(p.ctx, srv.cfg.Store, p.key, k.start, k.e)
	if err != nil {
		return err
	}
	return srv.deleter.run(p.ctx, reasonLoser, objs)
}

// awaitFlushers waits until no flusher writes parts of k; false when the
// node stops first.
func (p *parallelNode) awaitFlushers(k execKey) bool {
	r := p.r
	for {
		var done chan struct{}
		r.mu.Lock()
		for ex := range p.flushers[k] {
			done = ex.flushDone
			break
		}
		r.mu.Unlock()
		if done == nil {
			return true
		}
		select {
		case <-done:
		case <-p.ctx.Done():
			return false
		}
	}
}

// ReplicaFailed charges a counted failure of the pod (slot, attempt) of the
// parallel node to the batch it held, if any. Repeatable: the failure is
// recorded under the pod's execution, so a repeated report counts once,
// also by another process after a restart or hand-over.
//
// A record of the pod written for such a report (Failure.Pod) answers
// first: if one exists, the answer is charged == true and nothing is
// stored, whatever happened to its batch since (committed, released,
// leased again) and whichever process stored it. recs holds every record
// of the node that may be one (recsByPod indexes them by pod); the bodies
// of the pod's unread records are read, newest first, until one is found,
// and what was read is kept. A record of another kind
// (the shim's own BATCH_FAILED, a time limit, a commit conflict) does not
// answer this way.
//
// Without one, the batch is the one the pod held most recently
// (heldByLocked), and a new record is written with Pod set: of the
// candidates its leases in this process, its failure records, the newest
// execution this process remembers of it and its parts in the store offer,
// the one with the highest Seq; a record or parts of an execution this
// process knows the pod gave up (it moved on to a newer one, or went idle)
// offer nothing. When that execution already has a failure record, the
// report is charged without a new one (a repeat, also after a restart). A
// repeat in this process is answered from p.charges. After a restart
// nothing is known of what the pod gave up, so an older record can still
// answer charged == true, once per attempt per restart. A batch leased
// meanwhile to another execution is not charged through the remembered
// execution (the report then counts on the node); found through a record
// or parts it is charged all the same and that lease goes on. The batch is
// free once the new record is
// stored; ReplicaFailed waits for that. A new record clears the batch's
// hold-back after a load (its claim still works while nobody leased it); a
// repeat clears nothing. When no source knows the batch (its holder stored
// nothing before this process loaded the node), or the pod held none,
// charged is false and the operator counts the failure against the node,
// which bounds a poison batch whose pods die before storing anything.
//
// With start, the pod failed before its worker was ready (exit 93): a
// record of the pod written for a report answers as above; without one,
// whatever the pod still holds is released at once (its leases end without
// grace, the batch it held is not held back), no record is stored, and the
// answer is charged == false, so that the operator counts the failure
// against the node. Such a report never writes a failure record.
//
// The run is loaded if this process owns it and has not loaded it, and there
// is room; the report gives the run no place among those that wait for room,
// which only a HELLO does. Errors wrap ErrNoRoom (no room for the run now:
// the report is to be repeated later, and nothing is wrong with the
// coordinator), ErrNotFound (a run the topology does not know, a node not in
// it, or a node that is not parallel), ErrInvalid (slot outside the node's range,
// attempt below 1), ErrReplicaConnected (a session of that slot and attempt
// is live: the operator reports only pods that are gone) or ErrUnavailable
// (the topology cannot tell now, as the Kubernetes topology answers for a
// run it does not know; the server is shutting down; the run cannot be
// loaded now; or ctx ended before the record was stored).
func (s *Server) ReplicaFailed(ctx context.Context, namespace, runUID, node string, slot, attempt, exitCode int, message string, start bool) (charged bool, err error) {
	if attempt < 1 {
		return false, fmt.Errorf("attempt %d is below 1: %w", attempt, ErrInvalid)
	}
	r, err := s.run(ctx, namespace, runUID, time.Time{})
	switch {
	case errors.Is(err, ErrNoRoom):
		return false, fmt.Errorf("run %s/%s: %w", namespace, runUID, err)
	case errors.Is(err, errMoved) || errors.Is(err, errShutDown) || errors.Is(err, ErrUnavailable):
		return false, fmt.Errorf("%v: %w", err, ErrUnavailable)
	case err != nil:
		return false, fmt.Errorf("run %s/%s: %v: %w", namespace, runUID, err, ErrNotFound)
	}
	if r.room.borrowed {
		// The run may not stay: its memory is above the share of its
		// namespace while another one waits. The last report evicts it, and
		// its next HELLO asks for room like any other.
		r.mu.Lock()
		r.reports++
		r.mu.Unlock()
		defer func() {
			r.mu.Lock()
			r.reports--
			last, dropped := r.reports == 0, r.dropped
			r.mu.Unlock()
			if dropped && errors.Is(err, ErrUnavailable) {
				// It met the eviction after an earlier report.
				charged, err = false, fmt.Errorf("run %s/%s is leaving memory: %w", namespace, runUID, ErrNoRoom)
			}
			if last {
				r.evict(errMsg(wire.KindNotOwner, "the run waits for room"))
			}
		}()
	}
	n := r.nodes[node]
	if n == nil || n.par == nil {
		return false, fmt.Errorf("run %s/%s has no parallel node %q: %w", namespace, runUID, node, ErrNotFound)
	}
	p := n.par
	if slot < 0 || slot >= p.spec.MaxReplicas {
		return false, fmt.Errorf("replica slot %d is outside 0..%d of node %s: %w", slot, p.spec.MaxReplicas-1, node, ErrInvalid)
	}
	// Loading needs only what a session's identity names; this one serves
	// no connection.
	ld := &session{srv: s, run: r, node: n, ctx: ctx,
		id: Identity{Namespace: namespace, RunUID: runUID, Node: node, Attempt: attempt, Slot: slot}}
	if emsg := ld.loadParallel(n); emsg != nil {
		return false, fmt.Errorf("loading node %s: %s: %w", node, emsg.Message, ErrUnavailable)
	}

	k := slotAttempt{slot, attempt}
	var done chan struct{}
	for {
		r.mu.Lock()
		if r.dropped {
			r.mu.Unlock()
			return false, fmt.Errorf("run state dropped: %w", ErrUnavailable)
		}
		if live := p.sessions[slot]; live != nil && live.id.Attempt == attempt && !live.isClosing() {
			r.mu.Unlock()
			return false, fmt.Errorf("attempt %d of slot %d of node %s is connected: %w", attempt, slot, node, ErrReplicaConnected)
		}
		if ch, ok := p.charges[k]; ok {
			done = ch
			break
		}
		rec, unread := p.podRecordLocked(k)
		if rec != nil {
			done = rec.done
			break
		}
		if len(unread) == 0 {
			break
		}
		r.mu.Unlock()
		if err := p.readPodFlags(ctx, unread); err != nil {
			return false, fmt.Errorf("reading the failure records of slot %d attempt %d: %v: %w", slot, attempt, err, ErrUnavailable)
		}
	}
	if done == nil && start {
		// The pod failed before its worker was ready: whatever it holds is
		// released, nothing is charged; the operator counts it against the
		// node.
		if c, _, _ := p.heldByLocked(k); c != nil && !c.committed {
			c.heldUntil = time.Time{}
		}
		p.idleLocked(k, 0, true)
		p.kick()
		r.mu.Unlock()
		return false, nil
	}
	if done == nil {
		// The span of the pod's session, held while heldByLocked frees the
		// lease that names it, gets the event of the charge.
		tr := p.leaseTraceLocked(k)
		tr.hold()
		defer tr.release()
		c, e, recorded := p.heldByLocked(k)
		if c == nil {
			r.mu.Unlock()
			return false, nil
		}
		done = recorded
		if done == nil {
			// Only a new record frees the batch early: a batch whose
			// record was already there was freed by it then, and may since
			// be held back for another holder.
			c.heldUntil = time.Time{}
			done = p.chargeLocked(c, batch.Failure{Execution: e, ExitCode: exitCode, Message: message, Pod: true}, tr)
		}
		p.charges[k] = done
		p.kick()
	}
	r.mu.Unlock()
	select {
	case <-done:
		return true, nil
	case <-ctx.Done():
		return false, fmt.Errorf("storing the failure record: %v: %w", ctx.Err(), ErrUnavailable)
	}
}

// heldByLocked finds the batch the pod k held most recently and its
// execution there, and ends the pod's leases. Every source ReplicaFailed
// lists offers candidates: (i) its leases in this process; (ii) failure
// records of its executions on uncommitted batches, except those of an
// execution the attempt showed it gave up (its own BATCH_FAILED, say, before
// it took and committed another batch: that failure is counted already, and
// its death is not); (iii) the newest execution this process remembers of
// it, unless the attempt showed since that it no longer holds it or the
// batch is leased to another execution now; (iv)
// parts of its executions on uncommitted batches, except those of an
// execution the attempt showed it gave up. The
// candidate with the highest Seq wins: the pod's executions are numbered in
// the order it took batches, so an older one was given up before. Of equal
// Seq, the one with a record wins. recorded is the channel of the winner's
// existing failure record, nil when it has none. A batch its holder had
// stored nothing of when this process loaded the node (nothing remembered,
// no parts, no record) is not found: the report is answered charged ==
// false, the operator counts the pod's failure against the node instead
// (which bounds a poison batch whose pods die before storing anything),
// and the batch waits out its hold-back (see loadParallel). The caller
// holds runState.mu.
func (p *parallelNode) heldByLocked(k slotAttempt) (c *cut, e batch.Execution, recorded chan struct{}) {
	of := func(x batch.Execution) bool { return x.Slot == k.slot && x.Attempt == k.attempt }
	offer := func(b *cut, x batch.Execution, rec chan struct{}) {
		if c == nil || x.Seq > e.Seq || (x.Seq == e.Seq && recorded == nil && rec != nil) {
			c, e, recorded = b, x, rec
		}
	}
	// (i) leases; the pod is dead, so they end without grace.
	for l := range p.leases {
		if of(l.e) {
			offer(l.c, l.e, nil)
			p.freeLocked(l)
		}
	}
	u, known := p.seqs[k]
	gaveUp := func(x batch.Execution) bool {
		return known && (x.Seq < u.seq || (x.Seq == u.seq && u.idle))
	}
	for _, b := range p.cuts {
		if b.committed {
			continue
		}
		// (ii) failure records already there.
		for x, done := range b.failed {
			if of(x) && !gaveUp(x) {
				offer(b, x, done)
			}
		}
		// (iv) parts.
		for x := range b.started {
			if of(x) && !gaveUp(x) {
				offer(b, x, b.failed[x])
			}
		}
	}
	// (iii) the newest execution this process remembers, unless the batch
	// is leased to another execution now ((i) ended the pod's own): the
	// pod's lease lapsed and someone else holds it, so a late report
	// charged here could bring it past MaxFailures; it goes to the node.
	if known && !u.idle {
		if b := p.byStart[u.start]; b != nil && !b.committed && b.lease == nil {
			x := batch.Execution{Slot: k.slot, Attempt: k.attempt, Seq: u.seq}
			offer(b, x, b.failed[x])
		}
	}
	return c, e, recorded
}

// leaseTraceLocked is the span of the session that holds, or held last, a
// lease of the pod k in this process; nil if none. The caller holds
// runState.mu.
func (p *parallelNode) leaseTraceLocked(k slotAttempt) *sessionTrace {
	for l := range p.leases {
		if l.e.Slot == k.slot && l.e.Attempt == k.attempt {
			if t := l.holderTrace(); t != nil {
				return t
			}
		}
	}
	return nil
}
