package shim

import (
	"fmt"

	"runnel.stream/runnel/internal/names"
)

// With Options.StartAfterInput the node's process is held back until the
// node's input has ended, and is given none of it: its stdin is /dev/null.
// The input only says when to start, which is how a Pipeline orders a node
// that reads nothing (a dbt run, a query) after the node that feeds it.
//
// While it holds, the shim takes the input as any node does and drops it:
// a writer that writes nowhere stands in for the process's stdin, so the
// credit, the acknowledgements and the end are accounted as for a process
// that reads everything. The input's end closes that stdin, and the process
// starts. A reconnect while holding continues where it was; a new attempt
// takes the input from its start again, which costs its transfer and
// nothing else. A stop while holding ends the attempt with ExitTerminated
// and no report (onStop).

// hold makes the shim wait for the input's end before it starts the
// process.
func (s *shim) hold() {
	s.held = true
	ch := make(chan []byte, 1)
	s.in.ch = ch
	go dropInput(ch, s.events, s.done)
	s.note("startAfterInput: the process starts when the node's input has ended; waiting")
}

// inputEnded reports whether the held input is over: its end was reached
// and every byte before it accounted.
func (s *shim) inputEnded() bool { return s.in.closed && s.in.inflight == nil }

// release starts the process once the input has ended.
func (s *shim) release() *exitErr {
	s.held = false
	s.note(fmt.Sprintf("startAfterInput: the input ended after %d bytes; starting the process", s.in.pos()))
	return s.startChild()
}

// note logs msg and keeps it for the run's history, where whoever asks why
// the node has no output yet finds it among the process's lines.
func (s *shim) note(msg string) {
	s.logf("%s", msg)
	if s.historyOn {
		s.hist.add(s.o.now(), "", []byte(names.Product+"-shim: "+msg))
	}
}

// dropInput stands in for stdinWriter while the process is held: every
// chunk counts as written.
func dropInput(ch <-chan []byte, events chan<- any, done <-chan struct{}) {
	for {
		select {
		case b := <-ch:
			if !send(events, done, stdinWritten{n: len(b)}) {
				return
			}
		case <-done:
			return
		}
	}
}
