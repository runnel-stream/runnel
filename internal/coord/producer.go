package coord

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"sync"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const (
	checkpointBackoff    = 100 * time.Millisecond
	checkpointMaxBackoff = 5 * time.Second
)

// errCheckpointConflict means a checkpoint object with our sequence number
// but different content exists: another writer owns the node.
var errCheckpointConflict = errors.New("coord: checkpoint written by another writer")

// dispatch acts on one frame from the shim.
func (s *session) dispatch(f wire.Frame) *wire.ErrorMsg {
	m, err := wire.Decode(f)
	if err != nil {
		return errMsg(wire.KindProtocol, "%v", err)
	}
	if s.completed {
		if _, ok := m.(*wire.Ping); ok {
			s.enqueue(wire.Frame{Type: wire.TPing})
		}
		return nil
	}
	switch m := m.(type) {
	case *wire.Data:
		return s.onData(m)
	case *wire.EOS:
		if m.Port == wire.InputPort {
			return s.onInputEOS(m)
		}
		return s.onEOS(m)
	case *wire.Window:
		return s.onInputWindow(m)
	case *wire.Ack:
		return s.onInputAck(m)
	case *wire.Checkpoint:
		return s.onCheckpoint(m)
	case *wire.ErrorMsg:
		s.run.mu.Lock()
		if s.node.attempt == s.id.Attempt {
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
		return errMsg(wire.KindProtocol, "unexpected frame type %d from shim", f.Type)
	}
}

// output returns the output stream of port and its log.
func (s *session) output(port uint8) (*streamState, *stream.Log, *wire.ErrorMsg) {
	if port == wire.InputPort || int(port) > len(s.node.outputs) {
		return nil, nil, errMsg(wire.KindProtocol, "no output port %d", port)
	}
	st := s.node.outputs[port-1]
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	return st, st.log, nil
}

func (s *session) onData(m *wire.Data) *wire.ErrorMsg {
	st, l, emsg := s.output(m.Port)
	if emsg != nil {
		return emsg
	}
	if s.outputEnded {
		return errMsg(wire.KindProtocol, "DATA on port %d after an output EOS", m.Port)
	}
	n := uint64(len(m.Bytes))
	s.run.mu.Lock()
	limit := st.limit
	if m.Offset <= limit && n <= limit-m.Offset {
		s.run.borrowLocked(st, m.Offset+n)
	}
	s.run.mu.Unlock()
	if m.Offset > math.MaxUint64-n || m.Offset+n > limit {
		return errMsg(wire.KindProtocol, "DATA [%d,+%d) on port %d beyond window %d", m.Offset, n, m.Port, limit)
	}
	var next uint64
	if st.mx != nil {
		next = l.Next() // Append skips a resend below it: only bytes beyond count
	}
	if err := l.Append(m.Offset, m.Bytes); err != nil {
		return s.logErr(err)
	}
	s.trace.receivedBytes(len(m.Bytes))
	if st.mx == nil {
		return nil
	}
	if end := m.Offset + n; end > next {
		st.mx.received(end - next)
	}
	if m.Offset+n >= limit {
		// The window is used up: no credit until the watcher grants more.
		now := s.srv.cfg.Segment.Now()
		s.run.mu.Lock()
		if !s.isClosing() {
			st.pressLocked(st.pressureLocked(l.Next(), l.Released(), st.limit), now)
		}
		s.run.mu.Unlock()
	}
	return nil
}

// onEOS seals an output port. The first output EOS ends the attempt's
// output on every port: from then on DATA is refused, and every output is
// made durable before the port is sealed, so that once any output is sealed
// each other output's durable content is the sealing attempt's whole output
// (see sealRemaining).
//
// The node's ports are sealed in the order of the pipeline's spec, as a
// HELLO starts their epochs: the EOS of a port first seals every port
// before it, at its durable length (which is that port's whole output, by
// the above), then the port itself. Each seal and each newer attempt's
// epoch start claim the same successor key of their port, so the first
// port decides for the node: a seal refused there seals nothing, and a
// start that loses there starts nothing. A seal and a newer attempt's start
// can therefore no longer each win a different port (a mixed node that a
// checkpoint or atomic node could never complete). Only this port's EOS is
// echoed; the shim's own EOS of a port sealed here meets the repeated case
// below.
func (s *session) onEOS(m *wire.EOS) *wire.ErrorMsg {
	_, l, emsg := s.output(m.Port)
	if emsg != nil {
		return emsg
	}
	if sealed, length := l.Sealed(); sealed {
		// Repeated on the session that sealed it.
		if m.Bytes != length {
			return errMsg(wire.KindProtocol, "EOS on port %d at %d, stream sealed at %d", m.Port, m.Bytes, length)
		}
		return s.echoEOS(m)
	}
	if next := l.Next(); m.Bytes != next {
		return errMsg(wire.KindProtocol, "EOS on port %d at %d, stream holds %d", m.Port, m.Bytes, next)
	}
	s.outputEnded = true
	s.run.mu.Lock()
	logs := make([]*stream.Log, len(s.node.outputs))
	for i, st := range s.node.outputs {
		logs[i] = st.log
	}
	s.run.mu.Unlock()
	for _, ol := range logs {
		if err := ol.Flush(s.ctx); err != nil {
			return s.logErr(err)
		}
	}
	// logs[m.Port-1] is l: the ports before it, then the port itself. A port
	// already sealed is skipped by Seal's idempotence.
	for _, ol := range logs[:m.Port] {
		if err := ol.Seal(s.ctx); err != nil {
			return s.logErr(err)
		}
	}
	return s.echoEOS(m)
}

// echoEOS acknowledges an EOS the shim sent once it has taken effect: the
// output stream is sealed or the input EOS recorded.
func (s *session) echoEOS(m *wire.EOS) *wire.ErrorMsg {
	f, err := wire.Encode(&wire.EOS{Port: m.Port, Bytes: m.Bytes})
	if err != nil {
		return errMsg(wire.KindProtocol, "encoding EOS echo: %v", err)
	}
	s.enqueue(f)
	return nil
}

// watch sends WINDOW when st's limit changes and ACK when its durable
// offset changes, WINDOW first, so a peer that has seen an ACK has also seen
// the window granted at that durability. acked and granted are what HELLO
// already announced. A fenced log fences the run.
func (s *session) watch(st *streamState, acked, granted uint64) {
	defer s.wg.Done()
	r := s.run
	r.mu.Lock()
	l := st.log
	r.mu.Unlock()
	logCh, unsubLog := l.Subscribe()
	defer unsubLog()
	consCh, unsubCons := r.subscribeConsumers(st)
	defer unsubCons()
	var timer *time.Timer // the next look at the stream's loan
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if l.Fenced() {
			if err := l.Lost(); err != nil {
				// Final, for this node; the run is not fenced (see logErr).
				s.abortLost(st.key.Node+"/"+st.key.Port, "%v", err)
				return
			}
			r.fence()
			return
		}
		durable, released := l.Durable(), l.Released()
		if h := s.srv.cfg.watchHook; h != nil {
			h(s.id.Attempt)
		}
		r.mu.Lock()
		if s.isClosing() {
			// Superseded: a new epoch may already have reset the window, and
			// durable may predate its truncation. closing is closed before the
			// superseding HELLO takes r.mu to reset the grant, so a grant
			// computed after that reset always sees it.
			r.mu.Unlock()
			return
		}
		again := r.settleLoanLocked(st, false)
		limit := s.srv.grantStreamLocked(st, durable, released)
		if st.mx != nil {
			st.pressLocked(st.pressureLocked(l.Next(), released, limit), s.srv.cfg.Segment.Now())
		}
		r.mu.Unlock()
		if limit != granted {
			s.sendCtl(&wire.Window{Port: st.id, Limit: limit})
			granted = limit
		}
		if durable != acked {
			s.sendCtl(&wire.Ack{Port: st.id, Durable: durable})
			acked = durable
		}
		var look <-chan time.Time
		if again > 0 {
			if timer == nil {
				timer = time.NewTimer(again)
			} else {
				timer.Reset(again)
			}
			look = timer.C
		}
		select {
		case <-logCh:
		case <-consCh:
		case <-look:
		case <-s.closing:
			return
		}
	}
}

// endPressure ends the backpressure of the node's outputs once the session
// has ended, counting its time up to now, unless a newer session of the
// node has taken over (its watchers then decide).
func (s *session) endPressure() {
	if s.run.mx == nil {
		return
	}
	now := s.srv.cfg.Segment.Now()
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	if s.node.sess != s && s.node.sess != nil {
		return
	}
	for _, st := range s.node.outputs {
		st.pressLocked("", now)
	}
}

// maxCheckpointSeqJump bounds how far a checkpoint's Seq may exceed the last
// accepted one, so sequence numbers cannot be driven to the top of the range.
const maxCheckpointSeqJump = 1 << 20

// checkpoints tracks the checkpoints accepted from a node attempt and saves
// them once their output is durable. Checkpoints are cumulative, so at most
// two are held: the one the worker took and awaits or saves, which it always
// finishes, and one pending, which a newer accepted checkpoint replaces.
// Stored sequence numbers may therefore skip. last, in and out are guarded
// by runState.mu.
type checkpoints struct {
	last uint64            // Seq of the last accepted (or stored) checkpoint; 0 none
	in   uint64            // In of the last accepted checkpoint
	out  map[string]uint64 // Out of the last accepted checkpoint

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	pending *stream.Checkpoint
	wake    chan struct{}
}

// newCheckpoints starts the checkpoint worker of the session's attempt,
// continuing from latest, the latest valid stored checkpoint (nil: none),
// with sequence numbers after highest, the highest stored one, which must
// be below math.MaxUint64. The caller holds runState.mu.
func (s *session) newCheckpoints(latest *stream.Checkpoint, highest uint64) *checkpoints {
	ctx, cancel := context.WithCancel(context.Background())
	c := &checkpoints{last: highest, out: map[string]uint64{}, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), wake: make(chan struct{}, 1)}
	if latest != nil {
		c.in, c.out = latest.In, maps.Clone(latest.Out)
	}
	logs := map[string]*stream.Log{}
	for _, st := range s.node.outputs {
		logs[st.key.Port] = st.log
	}
	go s.srv.saveCheckpoints(s.run, s.id, c, logs)
	return c
}

// stop discards the held checkpoints and waits for the worker to exit.
func (c *checkpoints) stop() {
	c.cancel()
	<-c.done
}

// put makes ck the pending checkpoint, replacing any older pending one.
func (c *checkpoints) put(ck *stream.Checkpoint) {
	c.mu.Lock()
	c.pending = ck
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// take waits for the pending checkpoint and removes it from the slot; nil
// when the worker stops.
func (c *checkpoints) take() *stream.Checkpoint {
	for {
		c.mu.Lock()
		ck := c.pending
		c.pending = nil
		c.mu.Unlock()
		if ck != nil {
			return ck
		}
		select {
		case <-c.wake:
		case <-c.ctx.Done():
			return nil
		}
	}
}

func (s *session) onCheckpoint(m *wire.Checkpoint) *wire.ErrorMsg {
	n := s.node
	if n.spec.Mode != stream.ModeCheckpoint {
		return errMsg(wire.KindBadControl, "checkpoint from a %s-mode node", n.spec.Mode)
	}
	if len(m.State) > stream.MaxStateBytes {
		return errMsg(wire.KindBadControl, "checkpoint state of %d bytes exceeds %d", len(m.State), stream.MaxStateBytes)
	}
	if len(m.Out) != len(n.outputs) {
		return errMsg(wire.KindBadControl, "checkpoint names %d ports, node has %d", len(m.Out), len(n.outputs))
	}
	var delivered uint64 // input delivered to the attempt; 0 without input
	if in := s.in; in != nil {
		in.mu.Lock()
		delivered = in.sent
		in.mu.Unlock()
	}
	if m.In > delivered {
		return errMsg(wire.KindBadControl, "checkpoint in %d beyond the %d input bytes delivered", m.In, delivered)
	}
	s.run.mu.Lock()
	defer s.run.mu.Unlock()
	c := n.ckpt
	switch {
	case c == nil:
		return errMsg(wire.KindBadControl, "no checkpoint sequence for this attempt")
	case m.Seq <= c.last || m.Seq-c.last > maxCheckpointSeqJump || m.Seq == math.MaxUint64:
		return errMsg(wire.KindBadControl, "checkpoint seq %d must exceed the last accepted %d by 1 to %d", m.Seq, c.last, maxCheckpointSeqJump)
	case m.In < c.in:
		return errMsg(wire.KindBadControl, "checkpoint in %d below previous %d", m.In, c.in)
	}
	for _, st := range n.outputs {
		port := st.key.Port
		v, ok := m.Out[port]
		if sealed, length := st.log.Sealed(); sealed {
			// Sealed by this attempt's EOS (a checkpoint node with a port
			// sealed by an earlier attempt never starts): named at its
			// length, and its log is left alone.
			if !ok || v != length {
				return errMsg(wire.KindBadControl, "checkpoint out[%s] %d, stream sealed at %d", port, v, length)
			}
			continue
		}
		switch {
		case !ok:
			return errMsg(wire.KindBadControl, "checkpoint lacks port %s", port)
		case v < c.out[port]:
			return errMsg(wire.KindBadControl, "checkpoint out[%s] %d below previous %d", port, v, c.out[port])
		case v > st.log.Next():
			return errMsg(wire.KindBadControl, "checkpoint out[%s] %d beyond next %d", port, v, st.log.Next())
		}
	}
	c.last, c.in, c.out = m.Seq, m.In, maps.Clone(m.Out)
	c.put(&stream.Checkpoint{Seq: m.Seq, Epoch: s.id.Attempt, In: m.In, Out: maps.Clone(m.Out), State: m.State}) // State is a copy the decoder made
	return nil
}

// saveCheckpoints is the checkpoint worker: it takes the pending checkpoint,
// waits until its output is durable, stores it and releases its output, then
// moves on to whatever is pending by then.
func (s *Server) saveCheckpoints(r *runState, id Identity, c *checkpoints, logs map[string]*stream.Log) {
	defer close(c.done)
	for {
		ck := c.take()
		if ck == nil {
			return
		}
		for port, l := range logs {
			if sealed, _ := l.Sealed(); sealed {
				continue
			}
			switch awaitDurable(c.ctx, l, ck.Out[port]) {
			case errFencedWait:
				if l.Lost() == nil { // a lost stream fails its node, not the run (watch)
					r.fence()
				}
				return
			case errStopped:
				return
			}
		}
		saved := *ck
		saved.Time = s.cfg.Segment.Now()
		err := s.saveCheckpoint(c.ctx, id, saved)
		if errors.Is(err, errCheckpointConflict) {
			r.fence()
			return
		}
		if err != nil {
			return // stopped
		}
		r.mu.Lock()
		if n := r.nodes[id.Node]; n != nil {
			n.lastCkpt = saved.Time
		}
		r.mu.Unlock()
		r.janitor.checkpointStored(id.Node, stream.CheckpointKey(s.cfg.Prefix, id.Namespace, id.RunUID, id.Node, saved.Seq),
			&saved)
		var open []*stream.Log
		for _, l := range logs {
			if sealed, _ := l.Sealed(); !sealed {
				open = append(open, l)
			}
		}
		if len(open) == 0 {
			continue // nothing to release
		}
		switch s.supersededAfterSave(r, id, c) {
		case errStopped:
			return
		case errSuperseded:
			return // nothing released; the run is fenced unless the hand-over is here
		}
		for port, l := range logs {
			if sealed, _ := l.Sealed(); !sealed {
				l.Release(ck.Out[port])
			}
		}
	}
}

var errSuperseded = errors.New("coord: attempt superseded")

// supersededAfterSave lists the node's attempt records after one of
// id.Attempt's checkpoints was stored and before it releases anything:
// errSuperseded when a newer attempt is recorded (see
// runState.supersededHere: nothing is released, and the run is fenced
// unless that attempt is served here), errStopped when the worker stops
// first, nil otherwise. Failures are retried with backoff.
//
// Why a listing after the store suffices. An attempt records itself
// (stream.RecordAttempt, in its HELLO) before it lists the node's
// checkpoints to choose where it resumes, and before it starts its epoch.
// When this listing, begun after the checkpoint was stored, shows no
// attempt newer than id.Attempt, any newer attempt's record completes after
// it, so that attempt's listing of checkpoints sees this one: it resumes
// from it or from a greater one by (attempt, sequence number) (stream.
// LatestValidCheckpoint), whose outs are no lower, so it starts its epoch
// at or above this checkpoint's outs and never replaces what is released
// here. When the listing does show a newer attempt, it may have chosen
// before this checkpoint was stored and cut the stream below its outs: a
// release could hand readers bytes the store no longer holds, so none is
// made. (A zombie: this attempt's pod still alive beside a coordinator
// that no longer owns the run, while the newer attempt runs elsewhere.
// Nothing on its write path notices: its segments and checkpoints are
// conditional creates of keys the newer attempt never writes.)
//
// Cost: one LIST of the node's attempt records (a handful of keys) per
// stored checkpoint, after the worker has coalesced what was pending: per
// object stored, not per CHECKPOINT the shim sent. It cannot be skipped:
// nothing else this process reads tells it of an attempt that started
// elsewhere, and a listing taken before the store proves nothing (the
// newer attempt may record and choose between it and the store). A node
// whose ports are all sealed, or that has none, releases nothing and lists
// nothing.
func (s *Server) supersededAfterSave(r *runState, id Identity, c *checkpoints) error {
	delay := checkpointBackoff
	for {
		attempts, err := stream.ListAttempts(c.ctx, s.cfg.Store, s.cfg.Prefix, id.Namespace, id.RunUID, id.Node)
		if err == nil {
			if len(attempts) == 0 || attempts[len(attempts)-1] <= id.Attempt {
				return nil
			}
			r.mu.Lock()
			n := r.nodes[id.Node]
			r.mu.Unlock()
			if n != nil {
				r.supersededHere(n, id.Attempt, attempts[len(attempts)-1], "the release of its stored checkpoint")
			}
			return errSuperseded
		}
		if !s.sleep(c.ctx, delay) {
			return errStopped
		}
		delay = min(delay*2, checkpointMaxBackoff)
	}
}

var (
	errFencedWait = errors.New("coord: log fenced")
	errStopped    = errors.New("coord: checkpoint worker stopped")
)

// awaitDurable waits until l.Durable() >= at. It returns errFencedWait when
// the log is fenced and errStopped when ctx ends first.
func awaitDurable(ctx context.Context, l *stream.Log, at uint64) error {
	ch, cancel := l.Subscribe()
	defer cancel()
	for {
		switch {
		case l.Fenced():
			return errFencedWait
		case l.Durable() >= at:
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return errStopped
		}
	}
}

// saveCheckpoint stores ck, retrying failures with backoff until ctx ends.
// An existing object with the same sequence number is success when it holds
// the same checkpoint and errCheckpointConflict otherwise.
func (s *Server) saveCheckpoint(ctx context.Context, id Identity, ck stream.Checkpoint) error {
	delay := checkpointBackoff
	for {
		err := stream.SaveCheckpoint(ctx, s.cfg.Store, s.cfg.Prefix, id.Namespace, id.RunUID, id.Node, ck)
		if err == nil {
			return nil
		}
		if errors.Is(err, objstore.ErrExists) {
			same, lerr := s.sameCheckpoint(ctx, id, ck)
			if lerr == nil {
				if same {
					return nil
				}
				return errCheckpointConflict
			}
		}
		if !s.sleep(ctx, delay) {
			return ctx.Err()
		}
		delay = min(delay*2, checkpointMaxBackoff)
	}
}

// sameCheckpoint reports whether the stored checkpoint with ck's sequence
// number matches ck in everything but its time.
func (s *Server) sameCheckpoint(ctx context.Context, id Identity, ck stream.Checkpoint) (bool, error) {
	key := stream.CheckpointKey(s.cfg.Prefix, id.Namespace, id.RunUID, id.Node, ck.Seq)
	data, _, err := s.cfg.Store.Get(ctx, key)
	if err != nil {
		return false, err
	}
	var got stream.Checkpoint
	if err := json.Unmarshal(data, &got); err != nil {
		return false, err
	}
	return got.Seq == ck.Seq && got.Epoch == ck.Epoch && got.In == ck.In &&
		maps.Equal(got.Out, ck.Out) && sameJSON(got.State, ck.State), nil
}

// sameJSON compares two raw JSON values ignoring insignificant whitespace.
func sameJSON(a, b json.RawMessage) bool {
	var ca, cb bytes.Buffer
	if len(a) == 0 || len(b) == 0 {
		return len(a) == len(b)
	}
	if json.Compact(&ca, a) != nil || json.Compact(&cb, b) != nil {
		return false
	}
	return bytes.Equal(ca.Bytes(), cb.Bytes())
}
