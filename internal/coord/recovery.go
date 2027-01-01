package coord

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// hello handles the HELLO: it supersedes older sessions, prepares every
// output log for this attempt and the input, replies HELLO_ACK with the
// initial WINDOWs and starts the watchers and the input delivery. The node's
// attempt is committed only once every output's epoch has been started or
// resumed. An attempt older than the newest seen, in memory or in an
// output's epochs, is superseded; a complete node gets a HELLO_ACK saying
// so and nothing more. A node with some outputs sealed is completed or
// failed by sealRemaining before any epoch is started. Outputs sealed by
// different attempts (a mixed node) no longer arise between coordinators
// that seal a node's ports in order (see onEOS); sealRemaining's rule for
// them stays, for streams written before.
func (s *session) hello(h *wire.Hello) *wire.ErrorMsg {
	s.node.helloMu.Lock()
	defer s.node.helloMu.Unlock()
	s.node.helloGen.Add(1)
	defer s.node.helloGen.Add(1)
	return s.bounded(func() *wire.ErrorMsg { return s.helloLocked(h) })
}

// helloLocked is hello under the node's helloMu, its store calls bounded.
func (s *session) helloLocked(h *wire.Hello) *wire.ErrorMsg {
	r, n, a := s.run, s.node, s.id.Attempt
	r.mu.Lock()
	dropped, cur, old := r.dropped, n.attempt, n.sess
	r.mu.Unlock()
	switch {
	case dropped:
		return errMsg(wire.KindNotOwner, "run state dropped")
	case a < cur:
		return errMsg(wire.KindSuperseded, "attempt %d is older than attempt %d", a, cur)
	}
	wasOpen := make([]bool, len(n.outputs))
	for i, st := range n.outputs {
		r.mu.Lock()
		opened := st.log != nil
		r.mu.Unlock()
		wasOpen[i] = opened
		l, emsg := s.openLog(st)
		if emsg != nil {
			return emsg
		}
		// A log opened earlier, for a reader or by an earlier session, may
		// be behind the store: another coordinator that also believed it
		// owned the run may have written the stream meanwhile, also while
		// a session of this node still looks live here (its TCP end not yet
		// noticed). Every decision below reads the log, so it is brought up
		// to date first. Refresh leaves a log with a write in flight alone;
		// a live session that is idle and truly the only writer leaves the
		// store as this log has it, so nothing changes.
		if opened {
			// An unconfirmed epoch start (a write of an earlier HELLO got no
			// answer) of this attempt or an earlier one is settled first,
			// against the store: its predecessor's successor key says
			// whether it happened (it is then applied, its marker written
			// if missing) or not (it is dropped and the store's view
			// adopted). Until then Refresh leaves the log alone, so every
			// check below would read a view from before the start: a
			// reconnect of an attempt another coordinator served meanwhile
			// would be refused for good, and a node with a sealed port
			// would fail on the pending start at every HELLO. An earlier
			// attempt's start is never retried by anyone else. This
			// attempt's, if it did not happen, is started again below by
			// startEpoch's branches, from the refreshed view, when this is
			// its first HELLO; a reconnect of it is refused by
			// reconnectEpoch (the store does not show its epoch, so nobody
			// acknowledged the attempt). A store that
			// cannot be read leaves it pending and answers retryably. A
			// newer attempt's pending start is left for that attempt.
			if err := l.SettleStart(s.storeCtx(), a); err != nil {
				return s.logErr(err)
			}
			// With no session of the node live, a write token held now is
			// the flusher's last flush of an ended session (no write begins
			// after it): wait for it rather than skip, so the checks below
			// never read a view the store has moved past. A live session
			// may keep writing, so Refresh does not wait for it; the
			// refresh after superseding it does (refreshAfterSupersede).
			// Both are bounded by the log's refresh timeout.
			refresh := l.Refresh
			if old == nil {
				refresh = l.RefreshAfterWrites
			}
			if err := refresh(s.storeCtx()); err != nil {
				return s.logErr(err)
			}
		}
		if e := l.MaxEpoch(); a < e {
			return errMsg(wire.KindSuperseded, "attempt %d is older than epoch %d of %s", a, e, st.key.Port)
		}
	}
	if emsg := s.settleSeals(); emsg != nil {
		return emsg
	}
	if emsg := s.sealRemaining(old, cur); emsg != nil {
		return emsg
	}
	r.mu.Lock()
	complete := s.completeLocked()
	r.mu.Unlock()
	if complete {
		return s.complete(old, cur)
	}
	newAttempt := !h.Reconnect
	// Reject what can be rejected before disturbing the node. With an older
	// session here the view may be stale (see below), so the reconnect's
	// epoch check waits for the refresh after it is superseded.
	if emsg := s.precheck(newAttempt, cur, old != nil); emsg != nil {
		return emsg
	}
	if n.spec.Mode == stream.ModeCheckpoint {
		// Before anything lists checkpoints to choose where this attempt
		// resumes (latestCheckpoint below; openInput's inputSource reads a
		// checkpoint-mode producer's, by the same rule): an attempt that
		// started is never outranked by a checkpoint of an older one
		// stored later (stream.LatestValidCheckpoint). A reconnect finds
		// its record. A HELLO failing after this leaves the record: the
		// attempt did start in the sense the rule needs.
		if err := stream.RecordAttempt(s.storeCtx(), s.srv.cfg.Store, s.srv.cfg.Prefix, s.id.Namespace, s.id.RunUID,
			n.spec.ID, a); err != nil {
			return errMsg(wire.KindStore, "recording attempt %d of %s: %v", a, n.spec.ID, err)
		}
	}
	var in *input
	if n.input != nil {
		var emsg *wire.ErrorMsg
		if in, emsg = s.openInput(h); emsg != nil {
			return emsg
		}
	}
	if old != nil {
		s.supersede(old, cur)
		// Closing it may have interrupted its seal of an output, which may
		// complete the node.
		if emsg := s.settleSeals(); emsg != nil {
			if in != nil {
				in.stop()
			}
			return emsg
		}
		// The refresh above skipped a log on which old had a write in flight
		// (bytes buffered), and every decision below is taken once: the new
		// session is then a live writer and nothing refreshes its log again.
		// Old is closed now, so its bytes are flushed (StartEpoch would
		// flush them first anyway; a conflicting write fences the run), the
		// log is refreshed and the checks that read its epochs are repeated.
		// precheck's "already producing" check is not: it is about this
		// process's own epoch, not the store's. The flush must not make an
		// older start's waiting checkpoint storable, so those are dropped
		// first.
		if newAttempt || a > cur {
			s.dropStaleCheckpoints()
		}
		if emsg := s.refreshAfterSupersede(wasOpen, newAttempt, cur); emsg != nil {
			if in != nil {
				in.stop()
			}
			return emsg
		}
		if emsg := s.sealRemaining(nil, cur); emsg != nil {
			if in != nil {
				in.stop()
			}
			return emsg
		}
		r.mu.Lock()
		complete := s.completeLocked()
		r.mu.Unlock()
		if complete {
			if in != nil {
				in.stop()
			}
			return s.complete(nil, cur)
		}
	}
	if newAttempt || a > cur {
		s.dropStaleCheckpoints()
	}

	var (
		ck      *stream.Checkpoint
		highest uint64
	)
	if n.spec.Mode == stream.ModeCheckpoint {
		// A reconnect may have stored checkpoints of its own: it chooses as
		// the attempt after it would (see stream.LatestValidCheckpoint).
		choosing := a
		if !newAttempt {
			choosing = a + 1
		}
		var (
			emsg   *wire.ErrorMsg
			newest int
		)
		if ck, highest, newest, emsg = s.latestCheckpoint(n, choosing); emsg != nil {
			return emsg
		}
		// A newer attempt is recorded (this one recorded itself above, so
		// newest >= a when anything is listed): the operator started it,
		// and this attempt is superseded wherever it runs. Refused before
		// anything is resumed or released: its reconnect, or a retried
		// first HELLO, would otherwise release its own checkpoint, which
		// may be one the newer attempt did not see (a zombie's, stored
		// after the newer one chose, still in the store after the fence)
		// while the newer attempt's epoch is not in this view. No extra
		// request: the records were listed with the checkpoints.
		if newest > a {
			return errMsg(wire.KindSuperseded, "attempt %d of %s is older than attempt %d recorded in the store", a, n.spec.ID, newest)
		}
		if highest == math.MaxUint64 {
			return errMsg(wire.KindStore, "stored checkpoint sequence number %d leaves no next sequence", highest)
		}
	}
	ack := &wire.HelloAck{Mode: string(n.spec.Mode), Epoch: a, HasInput: n.spec.Input != nil, NextCheckpointSeq: 1,
		Features: helloFeatures()}
	if newAttempt && ck != nil {
		ack.InputStart, ack.State = ck.In, ck.State
	}
	if !newAttempt {
		ack.InputStart = h.InputReceived
	}
	if in != nil {
		// By the trimming rules (design B3) no attempt resumes below its
		// input's trim point: a consumer's safe offset bounds the trim, and
		// every later attempt resumes there or later. Should one be asked
		// for all the same (a defect, or objects changed by hand), the node
		// fails for good, both offsets named, before any output is
		// touched; it is never served a gap.
		if at := trimPoint(in.log); ack.InputStart < at {
			in.stop()
			return s.lostMsgOn(s.inputName(), "input start %d is below trim point %d of %s/%s: those bytes are deleted",
				ack.InputStart, at, in.st.key.Node, in.st.key.Port)
		}
	}
	for _, st := range n.outputs {
		l, emsg := s.openLog(st)
		if emsg != nil {
			return emsg
		}
		var ps wire.PortState
		if newAttempt {
			ps, emsg = s.startEpoch(st, l, ck)
		} else {
			ps, emsg = s.resumeEpoch(st, l, ck)
		}
		if emsg != nil {
			return emsg
		}
		ack.Outputs = append(ack.Outputs, ps)
	}
	if in != nil {
		in.sent, in.consumed = ack.InputStart, ack.InputStart
	}

	limits := make([]uint64, len(n.outputs))
	r.mu.Lock()
	if r.dropped {
		r.mu.Unlock()
		return errMsg(wire.KindNotOwner, "run state dropped")
	}
	if in != nil {
		s.attachInputLocked(in, newAttempt || a > cur)
	}
	if a > cur {
		n.attempt, n.lastErr = a, nil
	}
	n.ended = false
	if n.spec.Mode == stream.ModeCheckpoint {
		if n.ckpt == nil {
			n.ckpt = s.newCheckpoints(ck, highest)
		}
		ack.NextCheckpointSeq = n.ckpt.last + 1
	}
	for i, st := range n.outputs {
		limits[i] = s.srv.grantStreamLocked(st, st.log.Durable(), st.log.Released())
	}
	n.sess = s
	r.mu.Unlock()

	f, err := wire.Encode(ack)
	if err != nil {
		return errMsg(wire.KindProtocol, "encoding HELLO_ACK: %v", err)
	}
	s.enqueue(f)
	for i, st := range n.outputs {
		w, _ := wire.Encode(&wire.Window{Port: st.id, Limit: limits[i]})
		s.enqueue(w)
	}
	for i, st := range n.outputs {
		s.wg.Add(1)
		go s.watch(st, ack.Outputs[i].Durable, limits[i])
	}
	if in != nil && !in.finished {
		s.wg.Add(1)
		go s.deliver(in)
	}
	return nil
}

// dropStaleCheckpoints stops the checkpoints of an earlier start of the
// node: they must not be stored once this one may have truncated (or, in
// refreshAfterSupersede, flushed) their output.
func (s *session) dropStaleCheckpoints() {
	r, n := s.run, s.node
	r.mu.Lock()
	stale := n.ckpt
	n.ckpt = nil
	r.mu.Unlock()
	if stale != nil {
		stale.stop()
	}
}

// precheck rejects, before any session or checkpoint of the node is
// disturbed, a repeated first HELLO of the newest attempt that has already
// produced or consumed in this process, and a reconnect of an attempt that
// is not the epoch of an open stream.
//
// With deferEpoch the reconnect's epoch check is left to
// refreshAfterSupersede, which runs it on a refreshed view.
func (s *session) precheck(newAttempt bool, cur int, deferEpoch bool) *wire.ErrorMsg {
	a := s.id.Attempt
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	if c := s.node.cons; c != nil && newAttempt && a == cur && (c.finished || c.position != c.start) {
		return errMsg(wire.KindProtocol, "attempt %d already consumed its input", a)
	}
	for _, st := range s.node.outputs {
		switch {
		case newAttempt && a == cur && st.liveEpoch == a && (!st.started || st.log.Next() != st.startedAt):
			return errMsg(wire.KindProtocol, "attempt %d already producing on %s", a, st.key.Port)
		case !deferEpoch && !newAttempt && a > cur && st.log != nil:
			if emsg := s.reconnectEpoch(st.log, st); emsg != nil {
				return emsg
			}
		}
	}
	return nil
}

// reconnectEpoch rejects a reconnect of this attempt to an unsealed stream
// whose highest epoch is another. The log's view is the store's: a pending
// start of this attempt's epoch was settled and the log refreshed before
// (helloLocked), so an epoch another coordinator started for this attempt
// is seen, and one nobody started is not (nobody acknowledged the attempt,
// and the refusal is right).
func (s *session) reconnectEpoch(l *stream.Log, st *streamState) *wire.ErrorMsg {
	a := s.id.Attempt
	if sealed, _ := l.Sealed(); !sealed && l.MaxEpoch() != a {
		return errMsg(wire.KindProtocol, "reconnect of attempt %d, stream %s is at epoch %d", a, st.key.Port, l.MaxEpoch())
	}
	return nil
}

// refreshAfterSupersede brings the node's output logs that were open before
// this HELLO up to the store once the older session is closed: it flushes
// what that session left buffered, so that the refresh is not skipped for
// it, refreshes (waiting for a flush of the older session still in
// flight), and repeats the checks that read the logs' epochs (an
// attempt older than a stored epoch is superseded; a reconnect of a newer
// attempt than cur must find its epoch).
func (s *session) refreshAfterSupersede(wasOpen []bool, newAttempt bool, cur int) *wire.ErrorMsg {
	a := s.id.Attempt
	for i, st := range s.node.outputs {
		if !wasOpen[i] {
			continue
		}
		s.run.mu.Lock()
		l := st.log
		s.run.mu.Unlock()
		// Bounded: this runs under the node's helloMu (a deadline is
		// answered with the retryable store error, see logErr).
		ctx, cancel := context.WithTimeout(s.storeCtx(), s.srv.cfg.writeTimeout)
		err := l.Flush(ctx)
		cancel()
		if err != nil {
			return s.logErr(err)
		}
		if h := s.srv.cfg.supersedeHook; h != nil {
			h()
		}
		// Old's own last flush (flushOutputs) may take the write token
		// between the flush above and this refresh; a Refresh would then
		// skip and leave the epoch check below on a stale view. Old is
		// closed, so no write begins after that one: wait for it (bounded
		// by the log's refresh timeout) instead.
		if err := l.RefreshAfterWrites(s.storeCtx()); err != nil {
			return s.logErr(err)
		}
		if e := l.MaxEpoch(); a < e {
			return errMsg(wire.KindSuperseded, "attempt %d is older than epoch %d of %s", a, e, st.key.Port)
		}
	}
	if !newAttempt && a > cur {
		for _, st := range s.node.outputs {
			s.run.mu.Lock()
			l := st.log
			s.run.mu.Unlock()
			if l == nil {
				continue
			}
			if emsg := s.reconnectEpoch(l, st); emsg != nil {
				return emsg
			}
		}
	}
	return nil
}

// latestCheckpoint returns the stored checkpoint n resumes from (nil: none
// is valid; see stream.LatestValidCheckpoint), as chosen for attempt (the
// attempt saying HELLO, which recorded itself first; 0: what the next
// attempt would choose), and the highest stored sequence number, valid or
// not, and the newest recorded attempt of n (0: none, or no checkpoint
// stored). It opens n's output logs, whose epoch starts decide validity (an
// unconfirmed start counts: it may have landed). Every recovery and
// release decision uses it.
func (s *session) latestCheckpoint(n *nodeState, attempt int) (*stream.Checkpoint, uint64, int, *wire.ErrorMsg) {
	logs := map[string]*stream.Log{}
	for _, st := range n.outputs {
		l, emsg := s.openLog(st)
		if emsg != nil {
			return nil, 0, 0, emsg
		}
		logs[st.key.Port] = l
	}
	startsAbove := func(port string, epoch int) []uint64 {
		if l := logs[port]; l != nil {
			return l.EpochStartsAbove(epoch)
		}
		return nil
	}
	// The node's memo spares reads of checkpoints seen before: a walk the
	// HELLO's bound cut short gets further at the next HELLO.
	ck, highest, newest, err := stream.LatestValidCheckpointRecorded(s.storeCtx(), s.srv.cfg.Store, s.srv.cfg.Prefix,
		s.id.Namespace, s.id.RunUID, n.spec.ID, attempt, startsAbove, s.run.janitor.memo(n.spec.ID))
	if err != nil {
		return nil, 0, 0, errMsg(wire.KindStore, "loading checkpoint of %s: %v", n.spec.ID, err)
	}
	return ck, highest, newest, nil
}

// settleSeals retries every unconfirmed seal of the node's outputs: one
// whose session was closed while sealing. The EOS that asked for it was
// checked against the stream, so completing it is what the shim wanted;
// until then the log refuses everything but Seal.
func (s *session) settleSeals() *wire.ErrorMsg {
	for _, st := range s.node.outputs {
		s.run.mu.Lock()
		l := st.log
		s.run.mu.Unlock()
		if l.SealPending() {
			if err := l.Seal(s.storeCtx()); err != nil {
				return s.logErr(err)
			}
		}
	}
	return nil
}

// sealRemaining applies the end-of-output rule to a node some of whose
// outputs are sealed. Neither the shim nor the coordinator seals an output
// before every output of the attempt is durable (see onEOS), so when every
// output is at the epoch that sealed one, each unsealed output's durable
// content is that epoch's whole output: it is sealed at its durable length,
// after old, the node's older session, if any, is closed, and the node is
// then complete. The outputs are sealed in the order of the pipeline's
// spec, as onEOS seals them, each at the newest epoch its log knows (no
// writer of this node is live here: SealNewest).
//
// Outputs at different epochs mix attempts: a replay node proceeds (the
// shim verifies its sealed ports against their streams); a checkpoint or
// atomic node fails for good, and the error, naming each output's epoch, is
// recorded as the node's last error. Between coordinators that seal a
// node's ports in order this state no longer arises: the first port's
// successor key decides between a seal and a newer attempt's start for the
// whole node. The rule stays for streams from before. The output logs are
// open.
func (s *session) sealRemaining(old *session, cur int) *wire.ErrorMsg {
	r, n := s.run, s.node
	logs := make([]*stream.Log, len(n.outputs))
	r.mu.Lock()
	for i, st := range n.outputs {
		logs[i] = st.log
	}
	r.mu.Unlock()
	var (
		anySealed, allSealed = false, true
		mixed                bool
		states               []string
	)
	for i, l := range logs {
		sealed, _ := l.Sealed()
		anySealed, allSealed = anySealed || sealed, allSealed && sealed
		e := l.MaxEpoch()
		mixed = mixed || e != logs[0].MaxEpoch()
		if sealed {
			states = append(states, fmt.Sprintf("%s sealed by epoch %d", n.outputs[i].key.Port, e))
		} else {
			states = append(states, fmt.Sprintf("%s at epoch %d", n.outputs[i].key.Port, e))
		}
	}
	switch {
	case !anySealed || allSealed:
		return nil
	case mixed && n.spec.Mode == stream.ModeReplay:
		return nil
	case mixed:
		return s.failNode(old, cur, errMsg(wire.KindProtocol,
			"outputs of node %s were written by different attempts (%s): its output cannot be completed consistently",
			n.spec.ID, strings.Join(states, ", ")))
	}
	if old != nil {
		s.supersede(old, cur)
		if emsg := s.settleSeals(); emsg != nil {
			return emsg
		}
	}
	for _, l := range logs {
		if err := l.SealNewest(s.storeCtx()); err != nil {
			return s.logErr(err)
		}
	}
	return nil
}

// failNode records emsg, a permanent failure of the node found by this
// attempt's HELLO, as the node's last error, making this attempt the newest
// unless an equal one is: old, the session of cur, the newest attempt so
// far, is superseded.
func (s *session) failNode(old *session, cur int, emsg *wire.ErrorMsg) *wire.ErrorMsg {
	r, n, a := s.run, s.node, s.id.Attempt
	if old != nil && a > cur {
		s.supersede(old, cur)
	}
	r.mu.Lock()
	var stale *checkpoints
	if a > cur {
		n.attempt = a
		stale, n.ckpt = n.ckpt, nil
	}
	if a >= cur {
		n.lastErr = emsg
	}
	r.mu.Unlock()
	if stale != nil {
		stale.stop()
	}
	return emsg
}

// supersede closes old, the node's session of cur, the newest attempt so
// far: superseded when this attempt is newer, quietly when old is a stale
// connection of this attempt.
func (s *session) supersede(old *session, cur int) {
	if a := s.id.Attempt; a > cur {
		old.quiesce(errMsg(wire.KindSuperseded, "superseded by attempt %d", a))
	} else {
		old.quiesce(nil)
	}
}

// completeLocked reports whether the node is complete: every output is
// sealed or, for a node without outputs, its consumer has finished. The
// output logs are open. The caller holds runState.mu.
func (s *session) completeLocked() bool {
	n := s.node
	if len(n.outputs) == 0 {
		return n.cons.finished
	}
	for _, st := range n.outputs {
		if sealed, _ := st.log.Sealed(); !sealed {
			return false
		}
	}
	return true
}

// complete answers the HELLO of an attempt of a complete node, not older
// than cur, the newest seen: it closes the older session, records the
// attempt as having ended cleanly with its input finished, and replies
// HELLO_ACK{Complete}. Nothing is started; the session ignores what the
// shim sends afterwards.
func (s *session) complete(old *session, cur int) *wire.ErrorMsg {
	r, n, a := s.run, s.node, s.id.Attempt
	if old != nil {
		s.supersede(old, cur)
	}
	r.mu.Lock()
	if r.dropped {
		r.mu.Unlock()
		return errMsg(wire.KindNotOwner, "run state dropped")
	}
	var stale *checkpoints
	if a > cur {
		n.attempt, n.lastErr = a, nil
		stale, n.ckpt = n.ckpt, nil
	}
	if c := n.cons; c != nil && !c.finished {
		c.finished = true
		n.input.wakeLocked()
	}
	n.sess, n.ended, n.cleanEnd = nil, true, true
	s.completed = true
	r.mu.Unlock()
	if stale != nil {
		stale.stop()
	}
	f, err := wire.Encode(&wire.HelloAck{Mode: string(n.spec.Mode), Epoch: a, HasInput: n.spec.Input != nil, Complete: true,
		Features: helloFeatures()})
	if err != nil {
		return errMsg(wire.KindProtocol, "encoding HELLO_ACK: %v", err)
	}
	s.enqueue(f)
	return nil
}

// sealedPort is the state of a replay node's port whose stream an earlier
// attempt sealed (see sealRemaining): the attempt leaves its log alone and
// the shim verifies what the process routes to it against its segments.
func (s *session) sealedPort(st *streamState, l *stream.Log, length uint64) (wire.PortState, *wire.ErrorMsg) {
	ps := wire.PortState{Name: st.key.Port, ID: st.id, Sealed: true, Released: length, Durable: length}
	segs, err := l.ReleasedSegments(s.storeCtx())
	if err != nil {
		return ps, errMsg(wire.KindStore, "listing released segments of %s: %v", st.key.Port, err)
	}
	ps.Segments = segs
	return ps, nil
}

// openLog returns st's log, opening it on first use. The producer's and
// the consumers' sessions share it: whoever opens it second gets the first
// one's Log.
func (s *session) openLog(st *streamState) (*stream.Log, *wire.ErrorMsg) {
	r := s.run
	r.mu.Lock()
	l := st.log
	r.mu.Unlock()
	if l != nil {
		if err := l.Lost(); err != nil {
			return nil, s.lostMsgOn(st.key.Node+"/"+st.key.Port, "%v", err) // final: see stream.ErrContradicted
		}
		return l, nil
	}
	opts := s.srv.cfg.Segment
	opts.OnRelease = st.mx.onRelease()
	opts.ReserveAhead = r.reserveAhead
	l, err := stream.Open(s.storeCtx(), s.srv.cfg.Store, s.srv.cfg.Prefix, st.key, st.mode, opts)
	if err != nil {
		if errors.Is(err, stream.ErrContradicted) {
			return nil, s.lostMsgOn(st.key.Node+"/"+st.key.Port, "%v (opening %s/%s)", err, st.key.Node, st.key.Port)
		}
		// Any other reason the stream does not open is retried (see logErr).
		return nil, errMsg(wire.KindStore, "opening %s/%s: %v", st.key.Node, st.key.Port, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.dropped:
		_ = l.Close()
		return nil, errMsg(wire.KindNotOwner, "run state dropped")
	case st.log != nil:
		_ = l.Close() // opened concurrently; it has written nothing
		return st.log, nil
	}
	if s.srv.budget.total > 0 {
		l.SetSizes(s.srv.cfg.floorSizes())
	}
	st.log = l
	// A stream opened: its dead segments, if any, are looked for.
	r.janitor.kick()
	// While no session of the producer is live here, another coordinator
	// may be writing the stream (both believed they owned the run): the
	// log then follows the store for its readers.
	prod := r.nodes[st.key.Node]
	l.Follow(func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return !r.dropped && prod.sess == nil
	})
	return l, nil
}

// startEpoch starts this attempt's epoch on st per the node's mode and
// returns the port's recovery state. Retrying after a failure recomputes the
// same arguments, as the log requires.
//
// Its store calls are bounded by the write timeout: they run under the
// node's helloMu, and a stalled store must not hold that (a deadline is
// answered with the retryable store error).
func (s *session) startEpoch(st *streamState, l *stream.Log, ck *stream.Checkpoint) (wire.PortState, *wire.ErrorMsg) {
	r, a, mode := s.run, s.id.Attempt, s.node.spec.Mode
	if sealed, length := l.Sealed(); sealed {
		return s.sealedPort(st, l, length)
	}
	ctx, cancel := context.WithTimeout(s.storeCtx(), s.srv.cfg.writeTimeout)
	defer cancel()
	ps := wire.PortState{Name: st.key.Port, ID: st.id}
	r.mu.Lock()
	live, started, startedAt := st.liveEpoch, st.started, st.startedAt
	r.mu.Unlock()

	var at uint64
	switch maxEpoch := l.MaxEpoch(); {
	case live == a:
		// A repeated first HELLO (its HELLO_ACK was lost): fine as long as
		// nothing was produced since.
		if !started || l.Next() != startedAt {
			return ps, errMsg(wire.KindProtocol, "attempt %d already producing on %s", a, st.key.Port)
		}
		at = startedAt
	case a < maxEpoch:
		return ps, errMsg(wire.KindSuperseded, "attempt %d is older than epoch %d of %s", a, maxEpoch, st.key.Port)
	case a == maxEpoch:
		// The epoch was started before this process restarted: a retried
		// first HELLO, fine as long as the epoch has written nothing.
		start, ok := l.EpochStart(a)
		if !ok || l.Durable() != start {
			return ps, errMsg(wire.KindProtocol, "attempt %d already producing on %s", a, st.key.Port)
		}
		if err := l.ResumeEpoch(ctx, a); err != nil {
			return ps, s.epochErr(err, "resuming", st)
		}
		at = start
		if mode == stream.ModeCheckpoint && ck != nil {
			l.Release(stream.CheckpointRelease(ck, st.key.Port))
		}
		s.epochLive(st, at, true)
	default:
		switch mode {
		case stream.ModeReplay:
			if err := l.Flush(ctx); err != nil {
				return ps, s.logErr(err)
			}
			at = l.Durable()
		case stream.ModeCheckpoint:
			at = stream.CheckpointRelease(ck, st.key.Port)
			l.Release(at)
		case stream.ModeAtomic:
			at = 0
		}
		if err := l.StartEpoch(ctx, a, at); err != nil {
			if errors.Is(err, stream.ErrTrimmed) {
				// By the trimming rules (the producer's bound, trimUpTo) no
				// attempt starts its epoch below the trim point; should one
				// be asked to all the same (a defect, or objects changed by
				// hand), the node fails for good, both offsets first.
				return ps, s.lostMsgOn(st.key.Node+"/"+st.key.Port, "epoch %d start %d below trim point %d of %s/%s: those bytes are deleted",
					a, at, l.TrimPoint(), st.key.Node, st.key.Port)
			}
			if errors.Is(err, stream.ErrFenced) || errors.Is(err, stream.ErrSealed) || errors.Is(err, stream.ErrContradicted) {
				return ps, s.logErr(err)
			}
			return ps, errMsg(wire.KindStore, "starting epoch %d on %s: %v", a, st.key.Port, err)
		}
		s.epochLive(st, at, true)
		// The epoch start is durable: what it cut off is dead.
		r.janitor.kick()
	}
	ps.Durable, ps.Released = at, at
	if mode == stream.ModeReplay {
		segs, err := l.ReleasedSegments(ctx)
		if err != nil {
			return ps, errMsg(wire.KindStore, "listing released segments of %s: %v", st.key.Port, err)
		}
		ps.Segments = segs
	}
	return ps, nil
}

// resumeEpoch continues this attempt's epoch on st and returns the port's
// state for a reconnecting shim. Bounded like startEpoch.
func (s *session) resumeEpoch(st *streamState, l *stream.Log, ck *stream.Checkpoint) (wire.PortState, *wire.ErrorMsg) {
	r, a := s.run, s.id.Attempt
	ctx, cancel := context.WithTimeout(s.storeCtx(), s.srv.cfg.writeTimeout)
	defer cancel()
	ps := wire.PortState{Name: st.key.Port, ID: st.id}
	r.mu.Lock()
	live := st.liveEpoch
	r.mu.Unlock()
	if sealed, _ := l.Sealed(); live != a && !sealed {
		// This process has no live epoch on the stream (it restarted).
		if err := l.ResumeEpoch(ctx, a); err != nil {
			return ps, s.epochErr(err, "resuming", st)
		}
		if s.node.spec.Mode == stream.ModeCheckpoint && ck != nil {
			l.Release(stream.CheckpointRelease(ck, st.key.Port))
		}
		s.epochLive(st, 0, false)
	}
	ps.Durable, ps.Released = l.Durable(), l.Released()
	ps.Sealed, _ = l.Sealed()
	return ps, nil
}

// epochLive records that this process now has the session's attempt live on
// st, started at at (started) or resumed, and resets st's window to that
// epoch.
func (s *session) epochLive(st *streamState, at uint64, started bool) {
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	st.liveEpoch, st.started, st.startedAt = s.id.Attempt, started, at
	st.granted = false
}

// epochErr maps a ResumeEpoch failure: fencing fences the run; a context
// error (the bound on the wait for the write token, or the session ending)
// is the retryable store error; anything else is a permanent protocol
// error (the stream's epoch is not this attempt).
func (s *session) epochErr(err error, what string, st *streamState) *wire.ErrorMsg {
	if errors.Is(err, stream.ErrFenced) || errors.Is(err, stream.ErrContradicted) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return s.logErr(err)
	}
	return errMsg(wire.KindProtocol, "%s attempt %d on %s: %v", what, s.id.Attempt, st.key.Port, err)
}
