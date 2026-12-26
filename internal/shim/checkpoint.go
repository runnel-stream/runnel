package shim

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"runnel.stream/runnel/internal/wire"
)

// errBadCheckpoint wraps every checkpoint the shim cannot translate.
func errBadCheckpoint(format string, args ...any) error {
	return fmt.Errorf("%w: checkpoint: %s", ErrBadControl, fmt.Sprintf(format, args...))
}

// checkpointer translates the process's checkpoint control messages, whose
// counts are relative to this process instance, into Checkpoint frames with
// stream offsets. A checkpoint is sent only once the DATA it covers on every
// port has been queued before it, on a live connection. Owned by the shim's
// event loop.
//
// Checkpoints coalesce: they are cumulative, so while one cannot be sent yet
// (no connection, no credit, stdout not read or not claimed), a newer one
// replaces it and at most one is held. Seq advances only for checkpoints
// actually sent; the coordinator accepts gaps. Router and LineIndex history
// is forgotten only below a checkpoint queued on the connection, never below
// one that was replaced.
//
// A checkpoint queued on a connection that is lost before it is written is
// dropped, not resent. That is safe: checkpoints only mark recovery points,
// so recovery then starts from the previous stored checkpoint (re-reading a
// little more input), the output data is resent from Durable regardless,
// and the process's next checkpoint supersedes it. Forgetting history below
// it is safe too: a later checkpoint of the process never lies below it.
type checkpointer struct {
	nextSeq uint64
	pending *Control  // the newest checkpoint not yet sent
	stdout  LineIndex // over the process's stdout as read
	// The counts of the previous checkpoint line, per unit, so a line going
	// backwards fails even if coalescing replaces it before it is sent.
	lastIn, lastOut counts
	// stallFrom is since when the pending checkpoint's out has been beyond
	// the stdout read while a stdout read was outstanding without data.
	stallFrom time.Time
}

// counts are the newest byte and line counts seen for one stream.
type counts struct{ bytes, lines uint64 }

// advance checks that c does not go below the previous count of its unit
// and records it.
func (k *counts) advance(c *Count, what string) error {
	if c == nil {
		return nil
	}
	cur, n, unit := &k.bytes, c.Bytes, "bytes"
	if c.Lines != nil {
		cur, n, unit = &k.lines, c.Lines, "lines"
	}
	if *n < *cur {
		return errBadCheckpoint("%s.%s %d below the previous checkpoint's %d", what, unit, *n, *cur)
	}
	*cur = *n
	return nil
}

// addCheckpoint takes a new checkpoint from the process, replacing an
// unsent one. What can be decided already is checked now, so a bad
// checkpoint fails the node even if a newer one would replace it: counts
// going backwards, and an input count beyond what was handed to the
// process's stdin.
func (s *shim) addCheckpoint(ctl Control) error {
	if err := s.ckpt.lastIn.advance(ctl.In, "in"); err != nil {
		return err
	}
	if err := s.ckpt.lastOut.advance(ctl.Out, "out"); err != nil {
		return err
	}
	if c := ctl.In; c != nil {
		// Upper bounds of what the process can have read.
		var handedBytes, handedLines uint64
		if in := s.in; in != nil {
			handedBytes = in.written + uint64(len(in.inflight))
			if in.lines != nil {
				// +1: an unterminated last line once stdin closes.
				handedLines = in.lines.Lines() + uint64(bytes.Count(in.inflight, []byte("\n"))) + 1
			}
		}
		switch {
		case c.Bytes != nil && *c.Bytes > handedBytes:
			return errBadCheckpoint("in.bytes %d beyond the %d bytes handed to stdin", *c.Bytes, handedBytes)
		case c.Lines != nil && *c.Lines > 0 && *c.Lines > handedLines:
			return errBadCheckpoint("in.lines %d beyond the lines handed to stdin", *c.Lines)
		}
	}
	if s.ckpt.pending == nil {
		s.ckpt.stallFrom = time.Now()
	}
	s.ckpt.pending = &ctl
	return nil
}

// progress is what the translation of a checkpoint may wait for.
type progress struct {
	// final: the process has ended and all its stdout and control lines
	// were taken; what is still missing will never come.
	final bool
	// exited: the process has ended (it reads no more input).
	exited bool
}

// nextCheckpoint translates the pending checkpoint and returns it
// with the process stdout offset it covers. It returns ok false while it
// must wait, and an error wrapping ErrBadControl when it never can be sent.
func (s *shim) nextCheckpoint(p progress) (wire.Checkpoint, uint64, bool, error) {
	c := *s.ckpt.pending
	ck, stdoutOff, ok, err := s.translate(c, p)
	if !ok || err != nil || s.conn == nil {
		return wire.Checkpoint{}, 0, false, err
	}
	return ck, stdoutOff, true, nil
}

func (s *shim) translate(c Control, p progress) (wire.Checkpoint, uint64, bool, error) {
	in, ok, err := s.checkpointIn(c.In, p)
	if !ok || err != nil {
		return wire.Checkpoint{}, 0, false, err
	}
	stdoutOff, ok, err := s.checkpointStdout(*c.Out, p)
	if !ok || err != nil {
		return wire.Checkpoint{}, 0, false, err
	}
	out := map[string]uint64{}
	if len(s.ports) > 0 {
		var claimed uint64
		for _, port := range s.ports {
			claimed += s.router.PortOffset(port.name)
		}
		if stdoutOff > claimed {
			if p.final {
				return wire.Checkpoint{}, 0, false, errBadCheckpoint("stdout offset %d is not claimed for any port", stdoutOff)
			}
			return wire.Checkpoint{}, 0, false, nil
		}
		offs, ok := s.router.OffsetsAt(stdoutOff)
		if !ok {
			return wire.Checkpoint{}, 0, false, errBadCheckpoint("stdout offset %d is below a previous checkpoint or no longer tracked", stdoutOff)
		}
		for _, port := range s.ports {
			at := port.base + offs[port.name]
			if port.sent < at {
				return wire.Checkpoint{}, 0, false, nil // its DATA goes first
			}
			out[port.name] = at
		}
	}
	state := c.State
	if bytes.Equal(bytes.TrimSpace(state), []byte("null")) {
		state = nil
	}
	return wire.Checkpoint{In: in, Out: out, State: json.RawMessage(state)}, stdoutOff, true, nil
}

// checkpointIn translates the input count to a stream offset. It may refer
// only to bytes written to the child's stdin.
func (s *shim) checkpointIn(c *Count, p progress) (uint64, bool, error) {
	in := s.in
	if in == nil {
		if c != nil && ((c.Bytes != nil && *c.Bytes > 0) || (c.Lines != nil && *c.Lines > 0)) {
			return 0, false, errBadCheckpoint("in on a node without input")
		}
		return 0, true, nil
	}
	if c == nil {
		return 0, false, errBadCheckpoint("in is required on a node with input")
	}
	// Waiting helps only while a write the process may have read is still
	// to be reported.
	canWait := in.inflight != nil || (!p.exited && !in.closed && !in.idle())
	if c.Bytes != nil {
		switch {
		case *c.Bytes <= in.written:
			return in.base + *c.Bytes, true, nil
		case canWait:
			return 0, false, nil
		}
		return 0, false, errBadCheckpoint("in.bytes %d beyond the %d bytes written to stdin", *c.Bytes, in.written)
	}
	off, ok := in.lines.OffsetOfLine(*c.Lines)
	switch {
	case ok:
		return in.base + off, true, nil
	case *c.Lines <= in.lines.Lines():
		return 0, false, errBadCheckpoint("in.lines %d no longer tracked", *c.Lines)
	case canWait:
		return 0, false, nil
	}
	return 0, false, errBadCheckpoint("in.lines %d beyond the %d lines written to stdin", *c.Lines, in.lines.Lines())
}

// checkpointStdout translates the output count to a process stdout offset,
// waiting for stdout not read yet.
func (s *shim) checkpointStdout(c Count, p progress) (uint64, bool, error) {
	x := &s.ckpt.stdout
	if c.Bytes != nil {
		switch {
		case *c.Bytes <= x.Bytes():
			return *c.Bytes, true, nil
		case p.final:
			return 0, false, errBadCheckpoint("out.bytes %d beyond the %d bytes written to stdout", *c.Bytes, x.Bytes())
		}
		return 0, false, nil
	}
	off, ok := x.OffsetOfLine(*c.Lines)
	switch {
	case ok:
		return off, true, nil
	case *c.Lines <= x.Lines():
		return 0, false, errBadCheckpoint("out.lines %d no longer tracked", *c.Lines)
	case p.final:
		return 0, false, errBadCheckpoint("out.lines %d beyond the %d lines written to stdout", *c.Lines, x.Lines())
	}
	return 0, false, nil
}

// checkStdoutStall fails the node when the pending checkpoint's out has
// lain beyond the stdout read for Options.stdoutStall while a stdout read
// was outstanding and no stdout arrived: the process will most likely never
// write it, as when it reports cumulative counts. The clock restarts
// whenever stdout arrives or the shim is not reading.
func (s *shim) checkStdoutStall(now time.Time) error {
	c := s.ckpt.pending
	if c == nil || !s.reading || s.stdoutEOF || !s.outBeyondStdout(*c.Out) {
		s.ckpt.stallFrom = now
		return nil
	}
	if now.Sub(s.ckpt.stallFrom) < s.o.stdoutStall {
		return nil
	}
	x := &s.ckpt.stdout
	unit, n, have := "bytes", c.Out.Bytes, x.Bytes()
	if c.Out.Lines != nil {
		unit, n, have = "lines", c.Out.Lines, x.Lines()
	}
	return errBadCheckpoint("out.%s %d beyond the %d written to stdout, and no stdout for %v; "+
		"counts in control messages are relative to the current process instance", unit, *n, have, s.o.stdoutStall)
}

// outBeyondStdout reports whether out lies beyond the stdout read so far.
func (s *shim) outBeyondStdout(out Count) bool {
	x := &s.ckpt.stdout
	if out.Bytes != nil {
		return *out.Bytes > x.Bytes()
	}
	return *out.Lines > x.Lines()
}

// sendCheckpoints sends the pending checkpoint if it can be sent now and
// forgets the line and claim history below it.
func (s *shim) sendCheckpoints(p progress) error {
	if s.ckpt.pending != nil {
		ck, stdoutOff, ok, err := s.nextCheckpoint(p)
		if err != nil || !ok {
			return err
		}
		c := *s.ckpt.pending
		s.ckpt.pending = nil
		ck.Seq = s.ckpt.nextSeq
		s.ckpt.nextSeq++
		s.conn.send(&ck)
		if c.Out.Lines != nil {
			s.ckpt.stdout.Forget(*c.Out.Lines)
		}
		if c.In != nil && c.In.Lines != nil && s.in != nil {
			s.in.lines.Forget(*c.In.Lines)
		}
		if s.router != nil {
			s.router.ForgetBelow(stdoutOff)
		}
	}
	return nil
}
