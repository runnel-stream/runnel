package shim

import "time"

// defaultDrain bounds the second phase of draining a failed process:
// waiting for what it wrote to be durable. The first, reading what is left
// of its output, is bounded by Options.PipeGrace.
const defaultDrain = 5 * time.Second

// startDrain holds back x, the end of a process that exited non-zero or
// was told to stop, until what the process wrote before it exited has been
// read and is durable, so that the progress the attempt made counts (R41).
// The event loop keeps running meanwhile; drained says when to report x.
func (s *shim) startDrain(x *exitErr) {
	s.failed = x
	s.drainUntil = time.Now().Add(s.o.PipeGrace)
	s.drainTimer = time.NewTimer(s.o.PipeGrace)
}

// drainDue fires when a phase of the drain times out; nil when not
// draining.
func (s *shim) drainDue() <-chan time.Time {
	if s.drainTimer == nil {
		return nil
	}
	return s.drainTimer.C
}

// drained reports whether the drain of a failed process is over: its
// stdout and stderr were read to EOF, or the first bound (PipeGrace)
// passed, which kills the process's group, and then every byte produced is
// acknowledged durable, or the second bound passed. The output read is
// forwarded under the normal rules meanwhile.
func (s *shim) drained(now time.Time) bool {
	if !s.drainAcking {
		if !(s.stdoutEOF && s.stderrEOF) {
			if now.Before(s.drainUntil) {
				return false
			}
			s.logf("the failed process's output is still open %v after it exited; killing its process group and reporting the failure without the rest", s.o.PipeGrace)
			killGroup(s.child)
			if !s.stderrEOF || s.reading {
				// Held open, not merely unread for want of credit.
				leftOpenAlso(s.failed, s.o.PipeGrace)
			}
		}
		s.drainAcking = true // no more stdout reads
		s.drainUntil = now.Add(s.o.drain)
		s.drainTimer.Reset(s.o.drain)
	}
	for _, p := range s.ports {
		if !p.done() {
			if now.Before(s.drainUntil) {
				return false
			}
			s.logf("the failed process's output is not all durable %v after it was read; reporting the failure", s.o.drain)
			break
		}
	}
	s.drainTimer.Stop()
	return true
}
