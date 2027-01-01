package coord

import (
	"context"
	"errors"
	"sync"
	"time"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// deliveryChunk caps the bytes of one DATA frame sent to a consumer.
const deliveryChunk = 256 << 10

const (
	readBackoff    = 100 * time.Millisecond
	readMaxBackoff = 5 * time.Second
)

// input is a consumer session's view of the stream its node reads. Fields
// below mu are guarded by it.
type input struct {
	st  *streamState
	log stream.Source
	ctx context.Context // ends when the consumer finishes or the session closes
	// stop ends ctx.
	stop context.CancelFunc
	wake chan struct{} // signalled when window rises

	mu       sync.Mutex
	window   uint64 // newest WINDOW limit from the shim
	sent     uint64 // end of the bytes queued for the shim
	consumed uint64 // newest consumed offset the shim reported
	finished bool   // the shim sent its input EOS

	// starved, if set, is told before each read whether delivery waits for
	// input not yet released (a parallel node's batch); delivery's goroutine
	// only.
	starved func(bool)
	// trimmed, if set (a parallel node's lease), is told of a read at off
	// below the input's trim point (at, as the source knows it) instead of
	// failing the node at once: see session.inputTrimmed.
	trimmed func(off, at uint64, err error)
}

// openInput opens the stream the session's node reads. A reconnect's
// Hello.InputReceived must not exceed what is released. It runs before the
// node is disturbed; HELLO sets where delivery starts once it knows.
func (s *session) openInput(h *wire.Hello) (*input, *wire.ErrorMsg) {
	st := s.node.input
	l, emsg := s.inputSource(st)
	if emsg != nil {
		return nil, emsg
	}
	if released := l.Released(); h.Reconnect && h.InputReceived > released {
		return nil, errMsg(wire.KindProtocol, "input received %d beyond released %d of %s/%s", h.InputReceived, released, st.key.Node, st.key.Port)
	}
	ctx, stop := context.WithCancel(s.ctx)
	return &input{st: st, log: l, ctx: ctx, stop: stop, wake: make(chan struct{}, 1)}, nil
}

// attachInputLocked makes in the session's input and sets the consumer's
// position: a new attempt (reset) starts unfinished at in's start; a
// reconnect continues at it unless the attempt has already finished. The
// caller holds runState.mu.
func (s *session) attachInputLocked(in *input, reset bool) {
	c := s.node.cons
	c.readErr = ""
	switch {
	case reset:
		c.position, c.finished, c.start = in.sent, false, in.sent
	case c.finished:
		in.finished, in.consumed = true, c.position
		in.stop()
	default:
		c.position = in.sent
	}
	in.st.wakeLocked()
	s.in = in
}

// deliver sends the input's released bytes from in.sent within the shim's
// window, then EOS at the sealed end. It holds at most one chunk.
func (s *session) deliver(in *input) {
	defer s.wg.Done()
	defer in.stop()
	logCh, unsub := in.log.Subscribe()
	defer unsub()
	// The delivery's own reader keeps the object it reads, so that a
	// cold segment or part is fetched once however small the chunks.
	rd := in.log.NewReader()
	defer rd.Close()
	in.mu.Lock()
	off := in.sent
	in.mu.Unlock()
	delay, failing := readBackoff, false
	// A place among the chunks queued is taken before one is read, and given
	// back by the writer.
	place := false
	defer func() {
		if place {
			<-s.chunks
		}
	}()
	for {
		if in.log.Fenced() {
			if err := lostOf(in.log); err != nil {
				s.setReadErr(err.Error())
				s.abortLost(s.inputName(), "%v (reading the input at offset %d)", err, off)
				return
			}
			s.run.fence()
			return
		}
		if length, sealed := in.log.SealedLength(); sealed && off >= length {
			f, err := wire.Encode(&wire.EOS{Port: wire.InputPort, Bytes: length})
			if err != nil {
				s.abort(errMsg(wire.KindProtocol, "encoding input EOS: %v", err))
				return
			}
			s.enqueue(f)
			return
		}
		in.mu.Lock()
		window := in.window
		in.mu.Unlock()
		if window <= off {
			in.setStarved(false)
			select {
			case <-in.wake:
			case <-logCh:
			case <-in.ctx.Done():
				return
			}
			continue
		}
		if !place {
			select {
			case s.chunks <- struct{}{}:
				place = true
			case <-in.ctx.Done():
				return
			}
		}
		if in.starved != nil {
			in.starved(off >= in.log.Released())
		}
		data, err := rd.ReadAt(in.ctx, off, int(min(window-off, deliveryChunk)))
		switch {
		case in.ctx.Err() != nil:
			return
		case errors.Is(err, stream.ErrFenced):
			s.run.fence()
			return
		case errors.Is(err, stream.ErrEOF):
			continue // sent above
		case errors.Is(err, stream.ErrTrimmed) && in.trimmed != nil:
			in.trimmed(off, trimPoint(in.log), err)
			return
		case errors.Is(err, stream.ErrSegmentLost), errors.Is(err, stream.ErrTrimmed), errors.Is(err, stream.ErrContradicted):
			// Retrying cannot bring it back: the attempt stops for good
			// (the shim exits fatally), and the node fails. Below the trim
			// point (the error names both offsets) is checked by the read
			// before anything else, so it is never taken for a loss.
			s.setReadErr(err.Error())
			s.abortLost(s.inputName(), "%v (reading the input at offset %d)", err, off)
			return
		case err != nil:
			// Most likely a cold read the store failed: retry while the
			// session lives.
			s.setReadErr(err.Error())
			failing = true
			if !s.srv.sleep(in.ctx, delay) {
				return
			}
			delay = min(2*delay, readMaxBackoff)
			continue
		}
		delay = readBackoff
		if failing {
			s.setReadErr("")
			failing = false
		}
		f, err := wire.Encode(&wire.Data{Port: wire.InputPort, Offset: off, Bytes: data})
		if err != nil {
			s.abort(errMsg(wire.KindProtocol, "encoding input DATA: %v", err))
			return
		}
		off += uint64(len(data))
		// Recorded before the frame is queued, so an ACK of it is never
		// mistaken for one beyond what was delivered.
		in.mu.Lock()
		in.sent = off
		in.mu.Unlock()
		if s.enqueue(f) {
			place = false
			s.node.cons.mx.delivered(len(data))
			s.trace.deliveredBytes(len(data))
		}
	}
}

func (in *input) setStarved(v bool) {
	if in.starved != nil {
		in.starved(v)
	}
}

// inputOf returns the session's input for a control frame on port.
func (s *session) inputOf(port uint8, what string) (*input, *wire.ErrorMsg) {
	if port != wire.InputPort {
		return nil, errMsg(wire.KindProtocol, "%s on port %d: only the input port takes it", what, port)
	}
	if s.in == nil {
		return nil, errMsg(wire.KindProtocol, "%s on the input port of a node without input", what)
	}
	return s.in, nil
}

// onInputWindow raises the limit up to which the input may be delivered.
func (s *session) onInputWindow(m *wire.Window) *wire.ErrorMsg {
	in, emsg := s.inputOf(m.Port, "WINDOW")
	if emsg != nil {
		return emsg
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if m.Limit < in.window {
		return errMsg(wire.KindProtocol, "input WINDOW %d below previous %d", m.Limit, in.window)
	}
	in.window = m.Limit
	select {
	case in.wake <- struct{}{}:
	default:
	}
	return nil
}

// onInputAck records the offset below which the process consumed its input
// as the consumer's position.
func (s *session) onInputAck(m *wire.Ack) *wire.ErrorMsg {
	in, emsg := s.inputOf(m.Port, "ACK")
	if emsg != nil {
		return emsg
	}
	consumed := m.Durable
	in.mu.Lock()
	switch {
	case in.finished:
		in.mu.Unlock()
		return errMsg(wire.KindProtocol, "input ACK after input EOS")
	case consumed < in.consumed || consumed > in.sent:
		prev, sent := in.consumed, in.sent
		in.mu.Unlock()
		return errMsg(wire.KindProtocol, "input ACK %d outside [%d, %d] (previous ACK, delivered)", consumed, prev, sent)
	}
	in.consumed = consumed
	in.mu.Unlock()
	s.setPosition(consumed, false)
	return nil
}

// onInputEOS marks the consumer finished at n: it stops delivery and drops
// out of the lag calculation.
func (s *session) onInputEOS(m *wire.EOS) *wire.ErrorMsg {
	in, emsg := s.inputOf(m.Port, "EOS")
	if emsg != nil {
		return emsg
	}
	n := m.Bytes
	in.mu.Lock()
	switch {
	case in.finished:
		prev := in.consumed
		in.mu.Unlock()
		if n == prev {
			return s.echoEOS(m) // repeated after a reconnect
		}
		return errMsg(wire.KindProtocol, "input EOS at %d, already finished at %d", n, prev)
	case n < in.consumed || n > in.sent:
		prev, sent := in.consumed, in.sent
		in.mu.Unlock()
		return errMsg(wire.KindProtocol, "input EOS at %d outside [%d, %d] (previous ACK, delivered)", n, prev, sent)
	}
	in.finished, in.consumed = true, n
	in.mu.Unlock()
	in.stop()
	s.setPosition(n, true)
	return s.echoEOS(m)
}

// setReadErr records the newest input read error of the live session.
func (s *session) setReadErr(msg string) {
	r := s.run
	r.mu.Lock()
	defer r.mu.Unlock()
	if !s.isClosing() {
		s.node.cons.readErr = msg
	}
}

// setPosition records the consumer's position, unless the session is
// already being superseded, and re-evaluates the producer's window.
func (s *session) setPosition(pos uint64, finished bool) {
	r := s.run
	r.mu.Lock()
	defer r.mu.Unlock()
	if s.isClosing() {
		return
	}
	c := s.node.cons
	c.position, c.finished = pos, finished
	s.node.input.wakeLocked()
}

// lostOf is why src is lost (a Log whose trim marker is contradicted:
// stream.ErrContradicted), or nil.
func lostOf(src stream.Source) error {
	if l, ok := src.(interface{ Lost() error }); ok {
		return l.Lost()
	}
	return nil
}

// trimPoint is where src begins: a Log's or a parallel node's output's trim
// point.
func trimPoint(src stream.Source) uint64 {
	if t, ok := src.(interface{ TrimPoint() uint64 }); ok {
		return t.TrimPoint()
	}
	return 0
}

// lostMsg is the ERROR for data the node needs that is gone from the
// store (lost, or below the trim point): KindLost to a shim that
// understands it, KindProtocol (final in every shim version) to one that
// does not.
func (s *session) lostMsgOn(stream, format string, args ...any) *wire.ErrorMsg {
	s.lostStream.CompareAndSwap(nil, stream)
	return s.lostMsg(format, args...)
}

// inputName names the node's input stream, <node>/<port>.
func (s *session) inputName() string {
	if in := s.node.spec.Input; in != nil {
		return in.Node + "/" + in.Port
	}
	return "unknown"
}

// lostMsg is lostMsgOn for a site that does not know the stream.
func (s *session) lostMsg(format string, args ...any) *wire.ErrorMsg {
	kind := wire.KindProtocol
	if s.lostOn {
		kind = wire.KindLost
	}
	m := errMsg(kind, format, args...)
	s.lostMsgs.Store(m, struct{}{})
	return m
}
