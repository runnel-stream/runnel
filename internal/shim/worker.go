package shim

import (
	"bytes"
	"fmt"
	"os"
	"syscall"
	"time"

	"runnel.stream/runnel/internal/wire"
)

// Worker mode: a replica of a parallel node with process: worker keeps one
// process for the life of the pod, started when the first batch arrives
// (with the node's command and environment, no state file). The loop of
// batch.go runs unchanged around it (asking, held, commitSent, pause,
// stop); what differs is the batch's life:
//
//   - Input: the batch's records are written to the worker's stdin, which
//     stays open. A last record without an LF (at the sealed end of the
//     input) gets one. Nothing of the next batch is written before this one
//     is committed or dropped: the next READY waits for that.
//   - Output: stdout is read and forwarded while the batch takes output (a
//     record of it was queued, and it is not acknowledged yet); what is
//     read at other times waits in carry for the next batch with a record.
//   - Acknowledgement: {"runnel":"batch","in":…,"out":…} on stderr, counts
//     from the start of the process. Once every record of the batch is
//     written and in covers all of them, the batch's output is stdout from
//     the previous accepted out up to this out: when that has been read,
//     and claimed on a node with several ports, the batch is acknowledged
//     (acked) and COMMIT follows once its output is sent. An
//     acknowledgement covering less is progress. A batch without a record
//     is acknowledged at once with empty output.
//   - Failures: the worker exits (any status) or misbehaves while it holds
//     a batch (a record of it was written and it is not acknowledged):
//     BATCH_FAILED, the worker is ended and the shim exits ExitReplace
//     once the session closed in order, or with the process's failure when
//     the report cannot be delivered. A coordinator that lists
//     names.FeatureFailedAck answers it with BATCH_FAILED_ACK once the
//     record is stored: ExitReplace follows that answer; a session lost
//     before it is established again and the report repeated, and with no
//     session for reportWithin the shim exits with the process's failure. While it holds none: the node's
//     ordinary failure (ERROR{exit}, the process's code).
//   - DROP of the batch it holds: the worker has read the batch and cannot
//     forget it, so it is ended and the shim exits ExitReplace. FINISH:
//     stdin is closed and the worker has the drain time to exit (at most
//     workerShutdown once told to stop); the shim exits 0. A stop: the
//     batch may finish within the drain time (batch.go), then stdin is
//     closed and the worker has workerShutdown to exit, the signal to its
//     group coming stopGrace before the end of it. Every signal goes to the
//     worker's process group (procgroup.go). Stdout the worker wrote and
//     never acknowledged is logged with its size when it is dropped.
//   - Readiness (Options.AnnouncesReady, which the pipeline declares): the
//     worker is ready once it says {"runnel":"ready"} or once an
//     acknowledgement of it is accepted, whichever comes first. A worker
//     that ends non-zero, or by a signal the shim did not send, before it
//     is ready has failed to start: the batch it holds is given back
//     (GIVE_BACK, to a coordinator that lists names.FeatureGiveBack),
//     nothing is reported as failed, the session closes in order and the
//     shim exits ExitStartFailed, which the operator counts against the
//     node. One that exits 0 before it is ready takes workerEarlyExit's
//     path. Without AnnouncesReady a ready message is ignored and every
//     failure takes the paths above.

// worker is the long-lived process of a worker-mode replica and its
// stream accounting, owned by the event loop.
type worker struct {
	pr      *procRun      // nil until the first batch starts it
	stdin   *os.File      // the worker's stdin, shared by every batch's inputSide; nil once closed
	stdinCh chan<- []byte // to its writer goroutine
	router  *Router       // over the process's stdout; nil without output ports
	index   map[string]int

	stdout           LineIndex // over the stdout read
	inBytes, inLines uint64    // written to stdin since the start, appended LFs included

	pending   *Control  // the newest acknowledgement not decided yet
	stallFrom time.Time // since when pending's out has been beyond the stdout read
	accOut    uint64    // stdout offset of the last accepted acknowledgement
	accCounts counts    // its counts, per unit

	carry     [][]byte // per port: output routed while no batch takes output
	carryFrom []uint64 // per port: the process's port offset of carry[i][0]

	ready    bool     // said ready, or an acknowledgement was accepted (Options.AnnouncesReady)
	exitDue  bool     // the wait for the last stderr line after the exit is over
	exitDone bool     // the exit was classified
	idleFail *exitErr // a failure while holding no batch: the node's end

	reported  *batchRun // its BATCH_FAILED was queued on a live session
	failAcked bool      // and acknowledged (names.FeatureFailedAck): it is stored
	// reportDue is the end of the time to report a failed batch: from the
	// failure, or, once reported to a coordinator that acks, from the loss
	// of the session it was reported on; none while such a session lives.
	reportDue <-chan time.Time
}

// newWorker prepares worker mode: the process is started with the first
// batch.
func (s *shim) newWorker() {
	r := s.rep
	w := &worker{index: map[string]int{}, carry: make([][]byte, len(r.names)), carryFrom: make([]uint64, len(r.names))}
	for i, name := range r.names {
		w.index[name] = i
	}
	if len(r.names) > 0 {
		w.router = NewRouter(r.names, s.workerEmit)
	}
	r.w = w
}

// errBadAck wraps every acknowledgement the shim cannot accept.
func errBadAck(format string, args ...any) error {
	return fmt.Errorf("%w: batch: %s", ErrBadControl, fmt.Sprintf(format, args...))
}

// workerEarlyExit is the failure of a worker that exited 0 before its
// stdin ended: reported as exit code 1.
func workerEarlyExit(status string) *exitErr {
	text := fmt.Sprintf("process exited: %s before its input ended; a worker exits only at stdin EOF, reported as exit code 1", status)
	return &exitErr{code: 1, msg: &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: 1, Message: text}, err: fmt.Errorf("%s", text)}
}

// closeStdin closes the worker's stdin.
func (w *worker) closeStdin() {
	if w.stdin != nil {
		_ = w.stdin.Close()
		w.stdin = nil
	}
}

// terminateRecord ends the batch's last record with an LF when the input
// ended without one: a worker's stdin stays open, so nothing else would end
// the record. The LF is not a stream byte: base moves back by one so that
// pos stays a stream offset once it is written. ACK and InputReceived are
// unaffected: ACK reports consumed() = max(pos, ackFloor), which is one
// short of the stream's end until the LF is written and never goes beyond
// it (an ACK only grows, so the dip is never sent), and InputReceived is
// recv, which this does not touch.
func (in *inputSide) terminateRecord() {
	if !in.splitting || in.tail == '\n' || in.closed {
		return
	}
	in.queue = append(in.queue, []byte{'\n'})
	in.tail = '\n'
	in.base--
}

// startWorkerBatch takes the lease m: a fresh input side and fresh ports
// over the worker's process, started now if this is the first batch.
func (s *shim) startWorkerBatch(m *wire.Batch) *exitErr {
	r, w := s.rep, s.rep.w
	b := &batchRun{lease: *m, split: NewSplitter(m.Start, m.End), inAt: w.inBytes}
	b.in = &inputSide{base: m.InputFrom, recv: m.InputFrom, buffer: uint64(s.o.StdinBuffer), split: b.split, shared: true}
	for _, ps := range r.ports {
		b.ports = append(b.ports, &outPort{name: ps.Name, id: ps.ID})
	}
	if w.pr == nil {
		r.gens++
		pr := &procRun{gen: r.gens, pdone: make(chan struct{}), ignored: map[string]bool{}}
		events := make(chan any)
		// No work ID: the worker serves every batch of this pod.
		p, x := s.spawn(s.childEnv(""), b.in, events, pr.pdone)
		if x != nil {
			return x
		}
		pr.p = p
		w.pr, w.stdin, w.stdinCh = pr, b.in.f, b.in.ch
		go forwardProc(pr.gen, events, pr.pdone, s.done, s.events)
	} else {
		b.in.f, b.in.ch = w.stdin, w.stdinCh
		if w.stdin == nil {
			b.in.closed = true // the worker has ended; its exit decides
		}
	}
	b.procRun = w.pr
	r.b = b
	s.creditInput(b.in, true)
	return nil
}

// workerEmit takes output the router assigned to port: the batch's if it
// takes output, else kept for the next batch with a record.
func (s *shim) workerEmit(port string, data []byte) error {
	r, w := s.rep, s.rep.w
	i := w.index[port]
	if b := r.b; b != nil && b.open && !b.acked && b.failure == nil {
		return b.ports[i].emit(data)
	}
	w.carry[i] = append(w.carry[i], data...)
	return nil
}

// workerHolds reports whether the worker holds b: a record of it was
// written, or is being written (the worker may have read part of it), and
// it is not acknowledged.
func (s *shim) workerHolds(b *batchRun) bool {
	return b != nil && b.failure == nil && !b.acked && (s.rep.w.inBytes > b.inAt || b.in.inflight != nil)
}

// workerFailure fails the batch the worker holds with x, or, holding none,
// makes x the node's end.
func (s *shim) workerFailure(x *exitErr) {
	r, w := s.rep, s.rep.w
	if s.workerHolds(r.b) {
		s.failBatch(r.b, x)
		return
	}
	if r.b != nil && r.b.failure != nil {
		return // already failing
	}
	if w.idleFail == nil {
		w.idleFail = x
	}
}

// workerStep moves worker mode forward: the batch opens, an empty batch is
// acknowledged, the exit is classified, the pending acknowledgement
// decided. It returns the node's end after a failure while holding no
// batch.
func (s *shim) workerStep() *exitErr {
	r, w := s.rep, s.rep.w
	b := r.b
	if b != nil && b.failure == nil && !b.retired {
		switch {
		case !b.open && b.in.splitting:
			b.open = true
			b.from = make([]uint64, len(b.ports))
			for i, p := range b.ports {
				b.from[i] = w.carryFrom[i]
				if err := p.emit(w.carry[i]); err != nil {
					s.failBatch(b, localFailure(err))
				}
				w.carry[i] = nil
			}
		case !b.open && !b.acked && b.in.splitDone:
			b.acked = true // no record: empty output, nothing to wait for
		}
	}
	if pr := w.pr; pr != nil && pr.exited && !w.exitDone && (pr.stderrEOF || w.exitDue) {
		w.exitDone = true
		// Classified without stderr's EOF: PipeGrace passed after the
		// exit, and something the worker left holds its stderr.
		leftOpen := !pr.stderrEOF
		switch {
		case s.o.AnnouncesReady && !w.ready && pr.exitCode != 0 && (b == nil || b.failure == nil):
			return s.workerStartFailed(pr)
		case s.workerHolds(b):
			s.exitFailure(b, leftOpen)
		case b != nil && b.failure != nil:
		case pr.exitCode == 0 && leftOpen:
			w.idleFail = outputLeftOpen(pr.exitStatus, s.o.PipeGrace)
		case pr.exitCode == 0:
			w.idleFail = workerEarlyExit(pr.exitStatus)
		default:
			w.idleFail = processFailed(pr.exitCode, "exited: "+pr.exitStatus)
			if leftOpen {
				leftOpenAlso(w.idleFail, s.o.PipeGrace)
			}
		}
	}
	if err := s.workerAck(); err != nil {
		s.workerFailure(localFailure(err))
	}
	b = r.b
	if w.idleFail != nil && (b == nil || !b.acked || b.failure != nil) {
		// A batch acknowledged before is committed first.
		return w.idleFail
	}
	return nil
}

// onWorkerProc acts on an event of the worker's process.
func (s *shim) onWorkerProc(ev any) *exitErr {
	r, w := s.rep, s.rep.w
	pr := w.pr
	switch ev := ev.(type) {
	case stdoutData:
		pr.reading = false
		w.stdout.Write(ev.p)
		w.stallFrom = time.Now()
		if w.router == nil {
			s.workerFailure(localFailure(fmt.Errorf("%w: %d bytes of stdout on a node without outputs", ErrUnclaimedOverflow, len(ev.p))))
			return nil
		}
		if err := w.router.Stdout(ev.p); err != nil {
			s.workerFailure(localFailure(err))
		}
	case stdoutEnd:
		pr.reading, pr.stdoutEOF = false, true
		w.stdout.CloseTail()
	case stderrLines:
		for _, l := range ev {
			if pr.retired {
				break // as for the events of a retired process
			}
			s.onWorkerStderr(l)
		}
	case stderrEnd:
		pr.stderrEOF = true
	case stdinWritten:
		if b := r.b; b != nil && b.in.inflight != nil {
			chunk := b.in.inflight[:ev.n]
			w.inBytes += uint64(len(chunk))
			w.inLines += uint64(bytes.Count(chunk, []byte{'\n'}))
			b.in.wrote(ev)
			if !b.held {
				s.creditInput(b.in, false)
			}
		}
	case childExit:
		pr.exited = true
		if ev.err != nil {
			return &exitErr{code: ExitFatal, err: fmt.Errorf("waiting for the worker: %w", ev.err)}
		}
		pr.exitCode, pr.exitStatus = exitCode(ev.state), ev.state.String()
		w.closeStdin()
		if b := r.b; b != nil {
			b.in.close()
		}
		pr.failDue = time.After(s.o.PipeGrace) // the last stderr line, if it comes
	}
	return nil
}

// onWorkerStderr acts on a stderr line of the worker.
func (s *shim) onWorkerStderr(ev stderrLine) {
	w := s.rep.w
	if ev.err != nil {
		s.workerFailure(localFailure(ev.err))
		return
	}
	if !ev.isCtl || ev.ctl.Kind == KindLog || ev.ctl.Kind == KindMetric {
		s.passOn(ev)
		w.pr.lastLine = bytes.Clone(ev.raw)
		return
	}
	switch ev.ctl.Kind {
	case KindRoute:
		if w.router == nil {
			s.workerFailure(localFailure(fmt.Errorf("%w: %q: the node has no outputs", ErrUnknownPort, ev.ctl.Port)))
			return
		}
		if err := w.router.Claim(ev.ctl.Port, ev.ctl.Count); err != nil {
			s.workerFailure(localFailure(err))
		}
	case KindReady:
		w.ready = true // a second one changes nothing; without Options.AnnouncesReady it is not read
	case KindCheckpoint:
		if !w.pr.ignored[ev.ctl.Kind] {
			w.pr.ignored[ev.ctl.Kind] = true
			s.logf("ignoring %s control messages of a worker", ev.ctl.Kind)
		}
	case KindBatch:
		if w.pending == nil {
			w.stallFrom = time.Now()
		}
		c := ev.ctl
		w.pending = &c
	}
}

// workerAck decides the pending acknowledgement, if it can be decided:
// accepted (the batch is acked), progress (dropped), or an error wrapping
// ErrBadControl or ErrUnclaimedOverflow.
func (s *shim) workerAck() error {
	r, w := s.rep, s.rep.w
	c := w.pending
	if c == nil {
		return nil
	}
	b := r.b
	var inflight []byte
	if b != nil {
		inflight = b.in.inflight
	}
	var n, written, handed uint64
	unit := "bytes"
	if c.In.Bytes != nil {
		n, written, handed = *c.In.Bytes, w.inBytes, w.inBytes+uint64(len(inflight))
	} else {
		n, written, handed, unit = *c.In.Lines, w.inLines, w.inLines+uint64(bytes.Count(inflight, []byte{'\n'})), "lines"
	}
	switch {
	case n > handed:
		return errBadAck("in.%s %d beyond the %d written to stdin", unit, n, written)
	case n > written:
		return nil // the write it covers is still to be reported
	}
	if err := w.accCounts.check(c.Out); err != nil {
		return err
	}
	complete := b != nil && b.open && !b.acked && b.failure == nil && b.in.splitDone && b.in.idle() && b.in.eosAt != nil && b.in.pos() >= *b.in.eosAt
	if !complete || n < written {
		w.pending = nil // progress
		return nil
	}
	off, ok, err := w.stdoutOffset(*c.Out)
	if err != nil || !ok {
		return err
	}
	if off < w.accOut {
		return errBadAck("out at stdout offset %d below the %d of an earlier acknowledgement", off, w.accOut)
	}
	ends := make([]uint64, len(b.ports)) // the process's port offsets at off
	if w.router != nil {
		offs, ok := w.router.OffsetsAt(off)
		if !ok {
			return fmt.Errorf("%w: stdout below offset %d is not all claimed when batch %d is acknowledged", ErrUnclaimedOverflow, off, b.lease.Seq)
		}
		for i, p := range b.ports {
			ends[i] = offs[p.name]
		}
	}
	for i, p := range b.ports {
		rel := ends[i] - b.from[i]
		if p.end() > rel {
			// Read beyond the acknowledged out: the next batch's.
			if p.sent > rel {
				return errBadAck("stdout of port %s beyond the acknowledged out was sent before the acknowledgement", p.name)
			}
			w.carry[i] = append(p.buf.copyFrom(rel), w.carry[i]...)
			p.buf.truncate(rel)
		}
		w.carryFrom[i] = ends[i]
	}
	_ = w.accCounts.advance(c.Out, "out")
	w.accOut, w.pending, b.acked = off, nil, true
	w.ready = true // an accepted acknowledgement shows the worker works
	if w.router != nil {
		w.router.ForgetBelow(off)
	}
	if c.Out.Lines != nil && *c.Out.Lines > 0 {
		w.stdout.Forget(*c.Out.Lines - 1)
	}
	return nil
}

// check reports an error when c lies below the count of its unit.
func (k *counts) check(c *Count) error {
	cur, n, unit := k.bytes, c.Bytes, "bytes"
	if c.Lines != nil {
		cur, n, unit = k.lines, c.Lines, "lines"
	}
	if *n < cur {
		return errBadAck("out.%s %d below the %d of an earlier acknowledgement", unit, *n, cur)
	}
	return nil
}

// stdoutOffset translates out to a stdout offset of the process. ok is
// false while the stdout it names is still to be read.
func (w *worker) stdoutOffset(out Count) (uint64, bool, error) {
	x, final := &w.stdout, w.pr.stdoutEOF
	if out.Bytes != nil {
		switch {
		case *out.Bytes <= x.Bytes():
			return *out.Bytes, true, nil
		case final:
			return 0, false, errBadAck("out.bytes %d beyond the %d bytes written to stdout", *out.Bytes, x.Bytes())
		}
		return 0, false, nil
	}
	off, ok := x.OffsetOfLine(*out.Lines)
	switch {
	case ok:
		return off, true, nil
	case *out.Lines <= x.Lines():
		return 0, false, errBadAck("out.lines %d no longer tracked", *out.Lines)
	case final:
		return 0, false, errBadAck("out.lines %d beyond the %d lines written to stdout", *out.Lines, x.Lines())
	}
	return 0, false, nil
}

// workerStall fails when the pending acknowledgement's out has lain beyond
// the stdout read for Options.stdoutStall while a stdout read was
// outstanding and no stdout arrived, as for a checkpoint.
func (s *shim) workerStall(now time.Time) error {
	w := s.rep.w
	c := w.pending
	if c == nil || w.pr == nil || !w.pr.reading || w.pr.stdoutEOF || !w.outBeyondStdout(*c.Out) {
		w.stallFrom = now
		return nil
	}
	if now.Sub(w.stallFrom) < s.o.stdoutStall {
		return nil
	}
	unit, n, have := "bytes", c.Out.Bytes, w.stdout.Bytes()
	if c.Out.Lines != nil {
		unit, n, have = "lines", c.Out.Lines, w.stdout.Lines()
	}
	return errBadAck("out.%s %d beyond the %d written to stdout, and no stdout for %v; "+
		"counts in batch messages are from the start of the process", unit, *n, have, s.o.stdoutStall)
}

func (w *worker) outBeyondStdout(out Count) bool {
	if out.Bytes != nil {
		return *out.Bytes > w.stdout.Bytes()
	}
	return *out.Lines > w.stdout.Lines()
}

// workerStartFailed ends the shim whose worker pr failed before it was
// ready: the batch it holds is given back, not reported as failed, and the
// shim exits ExitStartFailed once the session closed in order
// (endReplica), with the worker's status and last stderr line in the
// message.
func (s *shim) workerStartFailed(pr *procRun) *exitErr {
	text := "the worker failed before it was ready: " + pr.exitStatus
	if len(pr.lastLine) > 0 {
		line := pr.lastLine
		if len(line) > maxFailureLine {
			line = line[:maxFailureLine]
		}
		text += "; last stderr line: " + string(line)
	}
	if b := s.rep.b; b != nil && !s.giveBack(b) {
		text += fmt.Sprintf("; batch %d not given back (no session, or the coordinator does not take it back)", b.lease.Seq)
	}
	return &exitErr{code: ExitStartFailed, err: fmt.Errorf("%s; exiting %d", text, ExitStartFailed)}
}

// giveBack sends GIVE_BACK for b, a batch the replica leaves unfinished,
// on the live session when its coordinator listed names.FeatureGiveBack,
// unless b failed (its failure is reported instead) or its COMMIT was
// sent. It reports whether it was sent.
func (s *shim) giveBack(b *batchRun) bool {
	if b == nil || s.conn == nil || !s.giveBackOn || b.failure != nil || b.commitSent {
		return false
	}
	s.conn.send(&wire.GiveBack{Seq: b.lease.Seq})
	s.logf("gave batch %d back", b.lease.Seq)
	return true
}

// workerReported ends the shim once the failure of b is queued on a live
// session: ExitReplace, if the session then closes in order (endReplica).
func (s *shim) workerReported(b *batchRun) *exitErr {
	s.rep.w.reported = b
	return &exitErr{code: ExitReplace, err: fmt.Errorf("batch %d failed and was reported; the worker is gone; exiting %d so that the pod is replaced", b.lease.Seq, ExitReplace)}
}

// unreported ends a shim whose batch failed but whose report could not be
// delivered: with the process's failure, so that the pod is counted.
func (s *shim) unreported() *exitErr {
	b := s.rep.b
	if b == nil || b.failX == nil {
		return &exitErr{code: 1, err: fmt.Errorf("the failure of a batch could not be reported within %v", s.o.reportWithin)}
	}
	return &exitErr{code: b.failX.code, err: fmt.Errorf("the failure of batch %d could not be reported within %v: %s; exiting %d, the process's failure",
		b.lease.Seq, s.o.reportWithin, b.failure.Message, b.failX.code)}
}

// workerDrop acts on DROP of the batch b. A batch the worker acknowledged
// whole, or of which nothing was written to it, leaves the worker nothing
// to forget: the batch ends and the worker lives on. A batch it has read in
// part or whole without acknowledging cannot be taken back: the worker is
// ended and the shim exits ExitReplace without reporting. A batch whose
// failure was never delivered ends the shim with the process's failure
// (unreported), so that the pod is counted.
func (s *shim) workerDrop(b *batchRun) *exitErr {
	if b.failure == nil && (b.acked || !s.workerHolds(b)) {
		s.endBatch()
		return nil
	}
	if b.failure != nil {
		return s.unreported()
	}
	status := s.endWorker(syscall.SIGTERM)
	return &exitErr{code: ExitReplace, err: fmt.Errorf("batch %d was dropped while the worker held it; worker %s; exiting %d so that the pod is replaced",
		b.lease.Seq, status, ExitReplace)}
}

// endWorker ends the worker: sig to its group, stopGrace to exit, then
// SIGKILL to its group. It returns how the worker ended.
func (s *shim) endWorker(sig os.Signal) string {
	pr := s.rep.w.pr
	switch {
	case pr == nil:
		return "never started"
	case pr.retired:
		return "had ended"
	case pr.exited:
		return "had exited: " + pr.exitStatus
	}
	signalGroup(pr.p.child, sig)
	status := "did not exit and was killed"
	if st, ok := s.awaitExit(pr, stopGrace, nil); ok {
		status = fmt.Sprintf("exited on %s: %s", signalName(sig), st)
	}
	s.retireProc(pr)
	return status
}

// stopWorker ends the worker of a stopping shim within workerShutdown:
// stdin is closed and it has workerShutdown - stopGrace to exit, then its
// group gets sig and stopGrace, then SIGKILL. It returns how the worker
// ended.
func (s *shim) stopWorker(sig os.Signal) string {
	w := s.rep.w
	pr := w.pr
	switch {
	case pr == nil:
		return "never started"
	case pr.retired:
		return "had ended"
	case pr.exited:
		return "had exited: " + pr.exitStatus
	}
	w.closeStdin()
	if st, ok := s.awaitExit(pr, workerShutdown-stopGrace, s.rep.sigs); ok {
		s.retireProc(pr)
		return "exited after its input ended: " + st.String()
	}
	if s.rep.interrupted {
		s.retireProc(pr)
		return "was killed on a second signal"
	}
	return s.endWorker(sig)
}

// finishWorker ends the worker of a complete node: stdin is closed and the
// worker has the drain time (at least stopGrace; at most workerShutdown
// when the shim was told to stop) to exit. A worker that exits non-zero or
// not in time is logged; the node's output is complete and committed all
// the same.
func (s *shim) finishWorker() {
	w := s.rep.w
	pr := w.pr
	if pr == nil || pr.retired || pr.exited {
		return
	}
	w.closeStdin()
	wait := max(time.Duration(s.o.DrainSeconds)*time.Second, stopGrace)
	if s.rep.stopSig != nil {
		wait = workerShutdown
	}
	st, ok := s.awaitExit(pr, wait, s.rep.sigs)
	switch {
	case !ok && s.rep.interrupted:
		s.logf("told to stop while the worker finishes; killing it (the node's output is complete)")
	case !ok:
		s.logf("the worker did not exit within %v of its input's end; killing it (the node's output is complete)", wait)
	case exitCode(st) != 0:
		s.logf("the worker exited after its input ended: %s (the node's output is complete)", st)
	}
	s.retireProc(pr)
}
