package shim

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// A replica of a parallel node (HelloAck.Parallel) takes batches of the
// node's input from the coordinator instead of the whole stream. In batch
// mode it loops: READY, a BATCH, one process for it fed the batch's
// records, its output forwarded, COMMIT, COMMITTED; then READY again, until
// FINISH. The loop's states:
//
//   - idle: no batch, nothing asked; READY{seq+1} is sent as soon as the
//     shim is connected, not pausing after a failure and not told to stop.
//   - asking: READY{seq} is outstanding; BATCH (or FINISH) answers it. A
//     reconnect repeats it with the same seq.
//   - running: the shim holds a batch (r.b): its process, its input
//     (inputSide with a Splitter) and its output (fresh outPorts and
//     Router). The process starts when the splitter delivers the batch's
//     first record byte; a batch in which no record begins starts none and
//     commits empty output. When the process has exited 0, every byte of
//     stdout is sent and nothing is unclaimed, COMMIT is sent (commitSent)
//     and COMMITTED ends the batch; DROP ends it at any time; a failure sends
//     BATCH_FAILED, ends it and pauses before the next READY, which, from a
//     coordinator that lists names.FeatureFailedAck, also waits for the
//     BATCH_FAILED_ACK (or a DROP of that execution; see unacked).
//   - held: after a reconnect the batch is offered back with READY{Held};
//     nothing of it is sent until BATCH (resume output from its Durable) or
//     DROP answers.
//
// In worker mode (worker.go) the same loop runs with one long-lived
// process that every batch shares (its procRun), started at the first
// batch: a batch's records are written to its stdin, which stays open, and
// the batch's end is the process's acknowledgement on stderr instead of its
// exit.

const (
	minBatchBackoff = time.Second
	maxBatchBackoff = 30 * time.Second
	// stopGrace bounds the wait for a process given the stop signal once
	// the drain time is over.
	stopGrace = time.Second
	// workerShutdown bounds a worker's shutdown once a stopping replica's
	// batch is over, and sessionClose the session's close after it: both
	// fit into names.DrainMarginSeconds, what the pod's termination grace
	// period adds to the drain time.
	workerShutdown = 5 * time.Second
	sessionClose   = 5 * time.Second
	// maxFailureLine caps the last stderr line in a BATCH_FAILED message.
	maxFailureLine = 1 << 10
)

// unackedFailure is a batch-mode failure reported and not acknowledged:
// the frame, repeated on a new session, and the process's failure code,
// the shim's end if it cannot be reported.
type unackedFailure struct {
	f    *wire.BatchFailed
	code int
	// repeated: f was sent again on a later connection than the first;
	// a DROP of it there means the coordinator cannot place it.
	repeated bool
}

// procEvent is an event of the process of batch generation gen.
type procEvent struct {
	gen int
	ev  any
}

// replica is the state of a replica's loop, owned by the event loop.
type replica struct {
	process string           // names.ProcessBatch or names.ProcessWorker
	ports   []wire.PortState // the declared output ports, by ID
	names   []string
	w       *worker // worker mode only

	seq    uint64 // the newest execution number used in a READY
	asking bool   // READY{seq} without Held is outstanding
	b      *batchRun
	gens   int // processes started

	// unacked is the failure of a batch-mode batch reported to a
	// coordinator that listed names.FeatureFailedAck and not acknowledged
	// yet: the next READY waits for its ack (or a DROP of it). ackDue ends
	// the wait reportWithin after its session was lost.
	unacked *unackedFailure
	ackDue  <-chan time.Time

	backoff time.Duration    // the pause after the next failure
	pause   <-chan time.Time // a pause after a failure is running
	stopSig os.Signal        // told to stop
	stopT   *time.Timer      // the end of the time a running batch is given
	stopHad bool             // a batch was held when the stop came
	after   func(time.Duration) <-chan time.Time

	// stopGave is the execution of a worker's batch given back unstarted
	// at the stop; 0: none.
	stopGave uint64

	// errStreak counts retryable ERRORs since the last BATCH or
	// COMMITTED: the redial after one waits redirectBackoff(errStreak).
	errStreak int

	sigs        <-chan os.Signal // the stop signals, for the waits on a worker's exit
	interrupted bool             // a signal ended such a wait
}

// procRun is one process of a replica and what the loop knows of it: in
// batch mode the process of one batch, in worker mode the worker that
// every batch shares.
type procRun struct {
	gen   int
	p     *proc
	pdone chan struct{} // closed when the process is retired

	retired                       bool // killed if it ran; its events ignored
	reading, stdoutEOF, stderrEOF bool
	exited                        bool
	exitCode                      int
	exitStatus                    string
	lastLine                      []byte
	failDue                       <-chan time.Time // exited non-zero: report at stderr EOF or then (PipeGrace)
	pipe                          pipeClock        // batch mode, exited 0: the pipe grace (procgroup.go)
	ignored                       map[string]bool  // control kinds ignored, logged once
}

// batchRun is the batch the replica holds and its process.
type batchRun struct {
	*procRun
	lease  wire.Batch
	split  *Splitter
	in     *inputSide
	ports  []*outPort
	router *Router // batch mode, nil without output ports

	failure      *wire.BatchFailed
	failX        *exitErr // the failure as the node's own end
	routerClosed bool     // batch mode: exited 0 and every claim met

	// Worker mode.
	open  bool     // a record was queued: the batch takes output
	acked bool     // acknowledged and every claim met: its output is complete
	from  []uint64 // per port: the process's port offset where the batch's output begins
	inAt  uint64   // the worker's stdin bytes written before the batch

	// failSent: BATCH_FAILED was sent on this connection to a coordinator
	// that listed names.FeatureFailedAck, and its ack is awaited;
	// failSentBefore: it was sent on some connection.
	failSent, failSentBefore bool

	held       bool // READY{Held} sent; the answer is pending
	inputDone  bool // INPUT_DONE sent on this connection
	commitSent bool // COMMIT sent on this connection
}

func (b *batchRun) port(id uint8) *outPort {
	if id == wire.InputPort || int(id) > len(b.ports) {
		return nil
	}
	return b.ports[id-1]
}

// protocolFailure is the end of a shim whose coordinator broke the
// replica protocol.
func protocolFailure(format string, args ...any) *exitErr {
	err := fmt.Errorf(format, args...)
	return &exitErr{code: ExitFatal, msg: &wire.ErrorMsg{Kind: wire.KindProtocol, Message: err.Error()}, err: err}
}

// runReplica runs the replica loop on the first connection nc, whose
// HELLO_ACK was ack, until the node is finished, the shim is told to stop
// or it fails.
func (s *shim) runReplica(nc net.Conn, ack *wire.HelloAck, sigs <-chan os.Signal) int {
	switch ack.Parallel.Process {
	case names.ProcessBatch, names.ProcessWorker:
	default:
		_ = nc.Close()
		return s.fail(ExitFatal, "unknown process mode %q of a parallel node", ack.Parallel.Process)
	}
	if !ack.HasInput {
		_ = nc.Close()
		return s.fail(ExitFatal, "a parallel node without an input")
	}
	r := &replica{process: ack.Parallel.Process, backoff: minBatchBackoff, after: s.o.after, sigs: sigs}
	for i, ps := range ack.Outputs {
		if int(ps.ID) != i+1 {
			_ = nc.Close()
			return s.fail(ExitFatal, "output %s has ID %d, want %d", ps.Name, ps.ID, i+1)
		}
		r.ports = append(r.ports, wire.PortState{Name: ps.Name, ID: ps.ID})
		r.names = append(r.names, ps.Name)
	}
	s.rep = r
	if r.process == names.ProcessWorker {
		s.newWorker()
	}
	s.attach(nc, ack)
	defer s.forget()

	tick := time.NewTicker(ackInterval)
	defer tick.Stop()
	for {
		if x := s.replicaStep(); x != nil {
			return s.endReplica(x)
		}
		var (
			writable  <-chan struct{}
			pipeDue   <-chan time.Time
			failDue   <-chan time.Time
			stopDue   <-chan time.Time
			reportDue <-chan time.Time
			ackDue    = r.ackDue
		)
		if s.conn != nil {
			writable = s.conn.writable
		}
		switch {
		case r.w != nil:
			if r.w.pr != nil {
				failDue = r.w.pr.failDue
			}
			reportDue = r.w.reportDue
		case r.b != nil:
			failDue = r.b.failDue
			r.b.pipe.set(s.batchPipeCounting(r.b), s.o.PipeGrace, time.Now())
			pipeDue = r.b.pipe.due()
		}
		if r.stopT != nil {
			stopDue = r.stopT.C
		}
		var x *exitErr
		select {
		case <-writable:
		case ev := <-s.events:
			x = s.replicaHandle(ev)
		case now := <-tick.C:
			if r.b != nil && !r.b.held {
				s.creditInput(r.b.in, true)
			}
			s.statsTick()
			s.historyTick()
			s.reap.reap(now)
			if r.w != nil {
				if err := s.workerStall(now); err != nil {
					s.workerFailure(localFailure(err))
				}
			}
		case <-r.pause:
			r.pause = nil
		case <-failDue:
			if r.w != nil {
				r.w.pr.failDue, r.w.exitDue = nil, true
				break
			}
			s.pipesExpired(r.b)
		case now := <-pipeDue:
			r.b.pipe.fired(now)
			if s.batchPipeCounting(r.b) {
				s.exitFailure(r.b, true)
			}
		case <-reportDue:
			x = s.unreported()
		case <-ackDue:
			x = s.unackedLost()
		case <-stopDue:
			s.logf("batch %d did not finish within the drain time", r.b.lease.Seq)
			x = s.abandonBatch(r.stopSig)
		case sig := <-sigs:
			x = s.replicaStop(sig)
		case <-s.ctx.Done():
			s.forget()
			s.abandon()
			return ExitFatal
		}
		if x != nil {
			return s.endReplica(x)
		}
	}
}

// endReplica ends Run with x, retiring the batch's process first.
func (s *shim) endReplica(x *exitErr) int {
	s.forget()
	if t := s.rep.stopT; t != nil {
		t.Stop()
	}
	if x.code != 0 && x.code != ExitTerminated && x.code != ExitReplace && x.code != ExitStartFailed {
		return s.terminate(x)
	}
	// Finished, told to stop, to be replaced, or a worker that failed to
	// start: no error to report, and no redial to report one; queued frames
	// (a GIVE_BACK among them) are delivered and the connection closed.
	s.logf("%v", x.err)
	if s.dialStop != nil {
		s.dialStop()
	}
	inOrder := false
	if s.conn != nil {
		bound := s.closeBound()
		bound -= s.closeHistory(bound / 2)
		s.sendStats()
		inOrder = s.conn.shutdown(bound)
	}
	if w := s.rep.w; x.code == ExitReplace && w != nil && w.reported != nil && !inOrder && !w.failAcked {
		// BATCH_FAILED was queued, but the coordinator may not have it:
		// the operator is to count this pod instead.
		f := w.reported
		s.logf("the failure of batch %d could not be reported in order; exiting %d, the process's failure", f.lease.Seq, f.failX.code)
		return f.failX.code
	}
	return x.code
}

// replicaStep moves everything forward that can move without a new event.
func (s *shim) replicaStep() *exitErr {
	r := s.rep
	if r.w != nil {
		if x := s.workerStep(); x != nil {
			return x
		}
	}
	if b := r.b; b != nil {
		if r.w == nil && b.p == nil && !b.retired && b.failure == nil && !b.routerClosed {
			switch {
			case b.in.splitting:
				// The batch's first record byte is delivered: its process
				// starts now.
				if x := s.startProc(b); x != nil {
					return x
				}
			case b.in.splitDone:
				// No record begins in the batch (design §4): it commits
				// empty output on every port, and no process is started.
				b.routerClosed = true
			}
		}
		if !b.retired && b.p != nil {
			b.in.feed()
		}
		if r.w == nil && b.failure == nil && !b.retired && b.exited && b.exitCode != 0 && b.stderrEOF {
			s.exitFailure(b, false)
		}
		if r.w == nil && b.failure == nil && !b.retired && !b.routerClosed && b.exited && b.exitCode == 0 && b.stdoutEOF && b.stderrEOF {
			b.routerClosed = true
			if b.router != nil {
				if err := b.router.CloseStdout(); err != nil {
					s.failBatch(b, localFailure(err))
				}
			}
		}
		live := s.conn != nil && !b.held
		switch {
		case !live:
		case b.failure != nil && s.ackOn:
			// The coordinator acks once the record is stored: a worker exits
			// 92 then, a batch-mode replica asks for its next batch.
			if !b.failSent {
				s.conn.send(b.failure)
				s.logf("batch %d failed: exit code %d: %s", b.lease.Seq, b.failure.ExitCode, b.failure.Message)
				b.failSent, b.failSentBefore = true, true
				if r.w != nil {
					r.w.reported, r.w.reportDue = b, nil // on a live session the ack has no deadline
				} else {
					r.unacked = &unackedFailure{f: b.failure, code: b.failX.code}
					s.forget()
					s.startPause()
				}
			}
		case b.failure != nil:
			s.conn.send(b.failure)
			s.logf("batch %d failed: exit code %d: %s", b.lease.Seq, b.failure.ExitCode, b.failure.Message)
			if r.w != nil {
				return s.workerReported(b)
			}
			s.forget()
			s.startPause()
		case b.commitSent:
		default:
			s.pumpPorts(b.ports)
			if b.in.splitDone && !b.inputDone {
				s.conn.send(&wire.InputDone{At: b.split.Consumed()})
				b.inputDone = true
			}
			if (b.routerClosed || b.acked) && allSent(b.ports) {
				ports := make(map[string]uint64, len(b.ports))
				for _, p := range b.ports {
					ports[p.name] = p.end()
				}
				s.conn.send(&wire.Commit{Seq: b.lease.Seq, Ports: ports})
				b.commitSent = true
			}
		}
		if b := r.b; b != nil {
			if !b.held {
				s.creditInput(b.in, false)
			}
			// A worker's stdout is read while the batch takes output.
			takes := r.w == nil || (b.open && !b.acked)
			if takes && b.p != nil && !b.retired && b.failure == nil && !b.reading && !b.stdoutEOF && canRead(b.ports) {
				b.reading = true
				b.p.grant <- struct{}{}
			}
		}
	}
	if r.b != nil {
		return nil
	}
	if r.stopSig != nil {
		why := "no batch was running"
		switch {
		case r.stopGave != 0:
			why = fmt.Sprintf("batch %d had not started and was given back", r.stopGave)
		case r.stopHad:
			why = "its batch ended first"
		}
		if r.w != nil {
			why += "; worker " + s.stopWorker(r.stopSig)
		}
		return &exitErr{code: ExitTerminated, err: fmt.Errorf("stopped by %s; %s; no batch abandoned", signalName(r.stopSig), why)}
	}
	if !r.asking && r.pause == nil && s.conn != nil && r.unacked == nil {
		r.seq++
		r.asking = true
		s.conn.send(&wire.Ready{Seq: r.seq})
	}
	return nil
}

// allSent reports whether every byte produced on ports was sent.
func allSent(ports []*outPort) bool {
	for _, p := range ports {
		if p.sent != p.end() {
			return false
		}
	}
	return true
}

// startPause starts the wait after a failed batch: minBatchBackoff
// doubling to maxBatchBackoff, reset by a committed batch.
func (s *shim) startPause() {
	r := s.rep
	r.pause = r.after(r.backoff)
	r.backoff = min(2*r.backoff, maxBatchBackoff)
}

// failBatch records x as the failure of b, retires its process and
// discards its output.
func (s *shim) failBatch(b *batchRun, x *exitErr) {
	if b.failure != nil {
		return
	}
	msg := x.err.Error()
	if x.msg != nil {
		msg = x.msg.Message
	}
	b.failure = &wire.BatchFailed{Seq: b.lease.Seq, ExitCode: x.code, Message: msg}
	b.failX = x
	if w := s.rep.w; w != nil {
		w.reportDue = time.After(s.o.reportWithin)
	}
	s.retire(b)
	for _, p := range b.ports {
		p.buf.trim(p.buf.end)
	}
}

// exitFailure fails b, whose process exited non-zero on its own, or 0
// while it holds output open (leftOpen: stdout or stderr was still open
// PipeGrace after the exit) or as a worker, with the message of a node
// failure and its last stderr line.
func (s *shim) exitFailure(b *batchRun, leftOpen bool) {
	x := processFailed(b.exitCode, "exited: "+b.exitStatus)
	switch {
	case b.exitCode == 0 && leftOpen:
		x = outputLeftOpen(b.exitStatus, s.o.PipeGrace)
	case b.exitCode == 0 && s.rep.w != nil:
		x = workerEarlyExit(b.exitStatus)
	case leftOpen:
		leftOpenAlso(x, s.o.PipeGrace)
	}
	if len(b.lastLine) > 0 {
		line := b.lastLine
		if len(line) > maxFailureLine {
			line = line[:maxFailureLine]
		}
		x.msg.Message += "; last stderr line: " + string(line)
	}
	s.failBatch(b, x)
}

// pipesExpired acts on the end of PipeGrace after b's process exited
// non-zero: it fails now, without waiting further for its last stderr
// line, which something it left holds open. Failing retires the process,
// which kills its group.
func (s *shim) pipesExpired(b *batchRun) {
	b.failDue = nil
	if b.failure != nil || b.retired {
		return
	}
	s.exitFailure(b, !b.stderrEOF)
}

// batchPipeCounting reports whether the pipe grace of b's process (batch
// mode) counts now: it exited 0, its output is not complete, and it could
// be read: stderr is not at EOF, or a stdout read is outstanding.
func (s *shim) batchPipeCounting(b *batchRun) bool {
	return s.rep.w == nil && b.p != nil && !b.retired && b.failure == nil && !b.routerClosed &&
		b.exited && b.exitCode == 0 && (!b.stderrEOF || (b.reading && !b.stdoutEOF))
}

// retire ends b's process: its group killed, its pipes closed and its
// goroutines released; its later events are ignored.
func (s *shim) retire(b *batchRun) {
	if b == nil || b.retired {
		return
	}
	s.retireProc(b.procRun)
	b.in.close()
}

// retireProc ends pr: its process group killed (the process, if it still
// runs, and whatever it left behind), its pipes closed and its goroutines
// released; its later events are ignored. A worker's stdin is closed too,
// and stdout it wrote beyond its last acknowledgement is logged as
// dropped.
func (s *shim) retireProc(pr *procRun) {
	if pr == nil || pr.retired {
		return
	}
	pr.retired = true
	pr.failDue = nil
	close(pr.pdone)
	if pr.p == nil {
		return // a batch-mode process not started yet
	}
	pr.pipe.stop()
	killGroup(pr.p.child)
	s.reap.add(pr.p.child.Pid, pr.p.waited, time.Now())
	_ = pr.p.stdout.Close()
	_ = pr.p.stderr.Close()
	if w := s.rep.w; w != nil && w.pr == pr {
		w.closeStdin()
		if n := w.stdout.Bytes() - w.accOut; n > 0 {
			s.logf("dropping %d bytes of stdout the worker wrote and never acknowledged", n)
		}
	}
}

// forget ends the batch the replica holds, and in worker mode the worker.
func (s *shim) forget() {
	r := s.rep
	if r == nil {
		return
	}
	if r.b != nil {
		s.retire(r.b)
		r.b = nil
	}
	if r.w != nil {
		s.retireProc(r.w.pr)
	}
}

// endBatch ends the batch the replica holds once it is over; in worker
// mode the worker lives on.
func (s *shim) endBatch() {
	if r := s.rep; r.w != nil {
		r.b = nil
		return
	}
	s.forget()
}

// startBatch starts the batch m: its splitter, input and ports. Its
// process is started by replicaStep once the splitter has delivered the
// batch's first record byte (startProc), and never for a batch in which
// no record begins.
func (s *shim) startBatch(m *wire.Batch) *exitErr {
	r := s.rep
	if r.w != nil {
		return s.startWorkerBatch(m)
	}
	r.gens++
	b := &batchRun{lease: *m, split: NewSplitter(m.Start, m.End),
		procRun: &procRun{gen: r.gens, pdone: make(chan struct{}), ignored: map[string]bool{}}}
	b.in = &inputSide{base: m.InputFrom, recv: m.InputFrom, buffer: uint64(s.o.StdinBuffer), split: b.split}
	byName := map[string]*outPort{}
	for _, ps := range r.ports {
		p := &outPort{name: ps.Name, id: ps.ID}
		b.ports = append(b.ports, p)
		byName[p.name] = p
	}
	if len(b.ports) > 0 {
		b.router = NewRouter(r.names, func(port string, data []byte) error { return byName[port].emit(data) })
	}
	r.b = b
	s.creditInput(b.in, true)
	return nil
}

// startProc starts the process of batch b (batch mode), fed by its input.
func (s *shim) startProc(b *batchRun) *exitErr {
	events := make(chan any)
	p, x := s.spawn(withWorkID(s.childEnv(""), s.batchWorkID(b.lease.Start)), b.in, events, b.pdone)
	if x != nil {
		return x
	}
	b.p = p
	go forwardProc(b.gen, events, b.pdone, s.done, s.events)
	return nil
}

// forwardProc passes the events of process gen to the shim's loop until
// the process is retired or the shim ends.
func forwardProc(gen int, from <-chan any, pdone, done <-chan struct{}, events chan<- any) {
	for {
		select {
		case ev := <-from:
			select {
			case events <- procEvent{gen: gen, ev: ev}:
			case <-pdone:
				return
			case <-done:
				return
			}
		case <-pdone:
			return
		case <-done:
			return
		}
	}
}

// replicaHandle acts on one event.
func (s *shim) replicaHandle(ev any) *exitErr {
	r := s.rep
	switch ev := ev.(type) {
	case procEvent:
		if w := r.w; w != nil {
			if w.pr != nil && w.pr.gen == ev.gen && !w.pr.retired {
				return s.onWorkerProc(ev.ev)
			}
			return nil
		}
		if b := r.b; b != nil && b.gen == ev.gen && !b.retired {
			return s.onBatchProc(b, ev.ev)
		}
	case connFrame:
		if s.conn != nil && ev.gen == s.conn.gen {
			return s.onReplicaFrame(ev.msg)
		}
	case connLost:
		if s.conn != nil && ev.gen == s.conn.gen {
			s.logf("connection lost: %v", ev.err)
			s.redial()
		}
	case dialed:
		s.dialing = false
		s.redirects = ev.redirects
		if err := s.checkReplicaAck(ev.ack); err != nil {
			_ = ev.nc.Close()
			return &exitErr{code: ExitFatal, err: err}
		}
		s.attach(ev.nc, ev.ack)
		s.reoffer()
	case dialFailed:
		s.dialing = false
		if w := r.w; w != nil && r.b != nil && r.b.failure != nil {
			return s.unreported()
		}
		return ev.x
	}
	return nil
}

// checkReplicaAck checks a reconnect's HELLO_ACK against the node.
func (s *shim) checkReplicaAck(ack *wire.HelloAck) error {
	if ack.Parallel == nil || ack.Parallel.Process != s.rep.process || !ack.HasInput || len(ack.Outputs) != len(s.rep.ports) {
		return errors.New("reconnect HELLO_ACK describes another node")
	}
	for i, ps := range ack.Outputs {
		if want := s.rep.ports[i]; ps.Name != want.Name || ps.ID != want.ID {
			return fmt.Errorf("reconnect HELLO_ACK port %d is %s, want %s", ps.ID, ps.Name, want.Name)
		}
	}
	return nil
}

// reoffer tells a new connection what the replica holds: the batch, with
// READY{Held}, or the READY it is waiting on, repeated. A failure reported
// on an earlier connection and not acknowledged is reported again at once,
// when the new coordinator lists names.FeatureFailedAck; one that does not
// is told what plan 4's shim tells it (a batch-mode failure is then given
// up, as it was never acknowledged there).
func (s *shim) reoffer() {
	r := s.rep
	if u := r.unacked; u != nil {
		r.ackDue = nil // a session is established
		if s.ackOn {
			s.conn.send(u.f)
			u.repeated = true
		} else {
			r.unacked = nil
		}
	}
	if b := r.b; b != nil {
		b.failSent = false
		if b.failure != nil && s.ackOn {
			if r.w != nil {
				r.w.reportDue = nil // a session is established
			}
			if b.failSentBefore {
				b.held = false // replicaStep reports it again
				return
			}
		}
		b.in.disconnected() // the splitter has seen what was delivered: kept
		b.held, b.inputDone, b.commitSent = true, false, false
		sent := make(map[string]uint64, len(b.ports))
		for _, p := range b.ports {
			sent[p.name] = p.end()
		}
		s.conn.send(&wire.Ready{Seq: b.lease.Seq, Held: &wire.Held{Start: b.lease.Start, End: b.lease.End, Seq: b.lease.Seq,
			InputReceived: b.in.recv, Sent: sent}})
		return
	}
	if r.asking {
		s.conn.send(&wire.Ready{Seq: r.seq})
	}
}

// onBatchProc acts on an event of b's process.
func (s *shim) onBatchProc(b *batchRun, ev any) *exitErr {
	switch ev := ev.(type) {
	case stdoutData:
		b.reading = false
		switch {
		case b.failure != nil:
		case b.router == nil:
			s.failBatch(b, localFailure(fmt.Errorf("%w: %d bytes of stdout on a node without outputs", ErrUnclaimedOverflow, len(ev.p))))
		default:
			if err := b.router.Stdout(ev.p); err != nil {
				s.failBatch(b, localFailure(err))
			}
		}
	case stdoutEnd:
		b.reading, b.stdoutEOF = false, true
	case stderrLines:
		for _, l := range ev {
			if b.retired {
				break // as for the events of a retired process
			}
			s.onBatchStderr(b, l)
		}
	case stderrEnd:
		b.stderrEOF = true
	case stdinWritten:
		b.in.wrote(ev)
		if !b.held {
			s.creditInput(b.in, false)
		}
	case childExit:
		b.exited = true
		if ev.err != nil {
			return &exitErr{code: ExitFatal, err: fmt.Errorf("waiting for the process: %w", ev.err)}
		}
		b.exitCode, b.exitStatus = exitCode(ev.state), ev.state.String()
		b.in.close()
		if b.exitCode != 0 {
			b.failDue = time.After(s.o.PipeGrace) // the last stderr line, if it comes
		}
	}
	return nil
}

// onBatchStderr acts on a stderr line of b's process.
func (s *shim) onBatchStderr(b *batchRun, ev stderrLine) {
	if ev.err != nil && isBatchMessage(ev.err) {
		s.ignoreKind(b.procRun, KindBatch) // well formed or not
		return
	}
	if ev.err != nil {
		s.failBatch(b, localFailure(ev.err))
		return
	}
	if !ev.isCtl || ev.ctl.Kind == KindLog || ev.ctl.Kind == KindMetric {
		s.passOn(ev)
		b.lastLine = bytes.Clone(ev.raw)
		return
	}
	switch ev.ctl.Kind {
	case KindRoute:
		if b.router == nil {
			s.failBatch(b, localFailure(fmt.Errorf("%w: %q: the node has no outputs", ErrUnknownPort, ev.ctl.Port)))
			return
		}
		if err := b.router.Claim(ev.ctl.Port, ev.ctl.Count); err != nil {
			s.failBatch(b, localFailure(err))
		}
	case KindCheckpoint, KindBatch:
		s.ignoreKind(b.procRun, ev.ctl.Kind)
	}
}

// ignoreKind logs, once per process, that control messages of kind are
// ignored in batch mode.
func (s *shim) ignoreKind(pr *procRun, kind string) {
	if !pr.ignored[kind] {
		pr.ignored[kind] = true
		s.logf("ignoring %s control messages of a batch-mode process", kind)
	}
}

// onReplicaFrame acts on a frame of the live connection.
func (s *shim) onReplicaFrame(m any) *exitErr {
	r := s.rep
	b := r.b
	// active: the batch takes input, output controls and output.
	active := b != nil && !b.held && b.failure == nil && !b.commitSent && !b.retired
	switch m := m.(type) {
	case *wire.Batch:
		return s.onBatch(m)
	case *wire.Data:
		if m.Port != wire.InputPort {
			return protocolFailure("coordinator sent DATA on output port %d", m.Port)
		}
		if !active {
			return nil // input of a batch that ended or is not resumed yet
		}
		if !b.in.deliver(m) {
			s.logf("unexpected DATA on port %d at %d; reconnecting", m.Port, m.Offset)
			s.redial()
			return nil
		}
		s.progressed()
	case *wire.EOS:
		if m.Port == wire.InputPort && active && !b.in.splitDone {
			b.in.endSplit() // the input ends before the batch's last record does
			if r.w != nil {
				b.in.terminateRecord()
			}
		}
	case *wire.Window:
		if b != nil && !b.held && b.failure == nil {
			if p := b.port(m.Port); p != nil {
				p.limit = max(p.limit, m.Limit)
			}
		}
	case *wire.Ack:
		if b != nil && !b.held && b.failure == nil {
			if p := b.port(m.Port); p != nil {
				p.ack(min(m.Durable, p.end()))
				s.progressed()
			}
		}
	case *wire.BatchFailedAck:
		return s.onFailedAck(m)
	case *wire.Committed:
		if b == nil || !b.commitSent || m.Seq != b.lease.Seq {
			s.logf("ignoring COMMITTED of execution %d", m.Seq)
			return nil
		}
		if !m.Won {
			s.logf("batch %d was committed by another execution first", m.Seq)
		}
		s.endBatch()
		r.backoff, r.errStreak = minBatchBackoff, 0
	case *wire.Drop:
		if u := r.unacked; b == nil && u != nil && m.Seq == u.f.Seq {
			if u.repeated {
				// The answer to the repeated report: the coordinator cannot
				// place it, so the failure may be recorded nowhere.
				return &exitErr{code: u.code, err: fmt.Errorf("the coordinator dropped the repeated report of batch %d's failure: %s; exiting %d, the process's failure",
					u.f.Seq, u.f.Message, u.code)}
			}
			// Committed by another execution, or ended by its time limit,
			// which recorded a failure: nothing more to wait for.
			s.logf("the coordinator dropped failed batch %d; not waiting for its acknowledgement", m.Seq)
			r.unacked, r.ackDue = nil, nil
			return nil
		}
		if b == nil && r.asking && m.Seq == r.seq {
			// The repeated READY named a lease that is gone: ask anew.
			s.logf("the coordinator dropped execution %d before it began; asking again", m.Seq)
			r.asking = false
			return nil
		}
		if b == nil || m.Seq != b.lease.Seq {
			return nil
		}
		s.logf("the coordinator dropped batch %d", m.Seq)
		if r.w != nil {
			return s.workerDrop(b)
		}
		failed := b.failure != nil
		s.forget()
		if failed {
			s.startPause()
		}
	case *wire.Finish:
		if r.w != nil {
			s.finishWorker()
		}
		return &exitErr{code: 0, err: errors.New("the node is complete; exiting")}
	case *wire.ErrorMsg:
		if x := coordFailure(m); x != nil {
			return x
		}
		// Retryable, but it came after the HELLO_ACK (a failed store call
		// of a claim, say), so the dialer's backoff does not apply: wait
		// before the redial, longer with every such ERROR until a BATCH
		// or COMMITTED, so that a store outage is no reconnect loop (each
		// HELLO costs a TokenReview).
		r.errStreak++
		wait := redirectBackoff(r.errStreak, s.o.ReconnectMax)
		s.logf("coordinator: %s: %s; reconnecting in %v", m.Kind, m.Message, wait)
		s.redialTo(s.o.CoordinatorAddr, 0, wait)
	case *wire.Redirect:
		s.followRedirect(m.Addr)
	}
	return nil
}

// onFailedAck acts on BATCH_FAILED_ACK: the failure reported is stored. A
// worker's shim ends with ExitReplace; a batch-mode replica asks for its
// next batch once its pause is over. An ack of another execution is
// ignored.
func (s *shim) onFailedAck(m *wire.BatchFailedAck) *exitErr {
	r := s.rep
	if b := r.b; r.w != nil && b != nil && b.failure != nil && b.failSent && m.Seq == b.lease.Seq {
		r.w.failAcked = true
		return s.workerReported(b)
	}
	if u := r.unacked; r.w == nil && u != nil && m.Seq == u.f.Seq {
		r.unacked, r.ackDue = nil, nil
		return nil
	}
	s.logf("ignoring BATCH_FAILED_ACK of execution %d", m.Seq)
	return nil
}

// reportLost starts the time to report again when a session is lost while
// a reported failure awaits its ack: reportWithin until a session is
// established again.
func (s *shim) reportLost() {
	r := s.rep
	if w := r.w; w != nil && r.b != nil && r.b.failure != nil && w.reportDue == nil {
		w.reportDue = time.After(s.o.reportWithin)
	}
	if r.unacked != nil && r.ackDue == nil {
		r.ackDue = time.After(s.o.reportWithin)
	}
}

// unackedLost ends a batch-mode shim whose reported failure was not
// acknowledged and which had no session for reportWithin: with the
// process's failure, so that the pod is counted, since the failure may not
// be recorded.
func (s *shim) unackedLost() *exitErr {
	u := s.rep.unacked
	return &exitErr{code: u.code, err: fmt.Errorf("the failure of batch %d could not be reported within %v: %s; exiting %d, the process's failure",
		u.f.Seq, s.o.reportWithin, u.f.Message, u.code)}
}

// onBatch takes a lease: the answer to READY, or to READY{Held} after a
// reconnect. Anything else is a protocol failure.
func (s *shim) onBatch(m *wire.Batch) *exitErr {
	r := s.rep
	for port := range m.Durable {
		if !s.declaredPort(port) {
			return protocolFailure("BATCH %d names port %q, which the node does not have", m.Seq, port)
		}
	}
	if m.End <= m.Start {
		return protocolFailure("BATCH %d of range [%d, %d)", m.Seq, m.Start, m.End)
	}
	b := r.b
	switch {
	case b == nil && r.asking:
		if m.Seq != r.seq {
			return protocolFailure("BATCH %d answers READY %d", m.Seq, r.seq)
		}
		if from := NewSplitter(m.Start, m.End).From(); m.InputFrom != from {
			return protocolFailure("BATCH %d of [%d, %d) sends input from %d, want %d", m.Seq, m.Start, m.End, m.InputFrom, from)
		}
		for port, d := range m.Durable {
			if d != 0 {
				return protocolFailure("BATCH %d says %d bytes of port %s are durable; none was produced", m.Seq, d, port)
			}
		}
		r.asking, r.errStreak = false, 0
		return s.startBatch(m)
	case b != nil && b.held:
		if m.Seq != b.lease.Seq || m.Start != b.lease.Start || m.End != b.lease.End {
			return protocolFailure("BATCH %d of [%d, %d) answers HELD %d of [%d, %d)", m.Seq, m.Start, m.End, b.lease.Seq, b.lease.Start, b.lease.End)
		}
		if m.InputFrom != b.in.recv {
			return protocolFailure("BATCH %d sends input from %d, want %d", m.Seq, m.InputFrom, b.in.recv)
		}
		for _, p := range b.ports {
			d := m.Durable[p.name]
			if d > p.end() {
				return protocolFailure("BATCH %d says %d bytes of port %s are durable; %d were produced", m.Seq, d, p.name, p.end())
			}
			if b.failure == nil {
				if err := p.resume(d); err != nil {
					return protocolFailure("BATCH %d: %v", m.Seq, err)
				}
			}
		}
		b.held, r.errStreak = false, 0
		b.in.connected(b.in.recv)
		s.creditInput(b.in, true)
		return nil
	default:
		return protocolFailure("BATCH %d while not asking for one", m.Seq)
	}
}

func (s *shim) declaredPort(port string) bool {
	for _, ps := range s.rep.ports {
		if ps.Name == port {
			return true
		}
	}
	return false
}

// replicaStop acts on a stop signal: no new batch is asked for; a held
// batch on which nothing has started is given back at once (unstarted),
// when the coordinator takes batches back; a running batch is given
// DrainSeconds to commit (then a worker workerShutdown to
// exit and the session sessionClose to close, within the pod's grace
// period); a second signal ends the wait at once.
func (s *shim) replicaStop(sig os.Signal) *exitErr {
	r := s.rep
	if r.stopSig != nil {
		if r.b == nil {
			return nil // replicaStep ends the shim
		}
		s.logf("%s again; not waiting for batch %d any longer", signalName(sig), r.b.lease.Seq)
		return s.abandonBatch(sig)
	}
	r.stopSig = sig
	if r.b == nil {
		return nil
	}
	r.stopHad = true
	if s.unstarted(r.b) && s.conn != nil && s.giveBackOn {
		// Nothing has started on the batch: it is given back at once
		// rather than started after the stop and given the drain time.
		// Without a coordinator that takes it back, it would only wait out
		// the lease grace, so it keeps the drain time instead.
		s.logf("%s: batch %d has not started; giving it back", signalName(sig), r.b.lease.Seq)
		if r.w == nil {
			return s.abandonBatch(sig)
		}
		s.giveBack(r.b)
		r.stopGave = r.b.lease.Seq
		r.b = nil // the worker never saw it; replicaStep stops the worker
		return nil
	}
	wait := time.Duration(s.o.DrainSeconds) * time.Second
	if wait <= 0 {
		return s.abandonBatch(sig)
	}
	s.logf("%s: letting batch %d finish for at most %v", signalName(sig), r.b.lease.Seq, wait)
	r.stopT = time.NewTimer(wait)
	return nil
}

// unstarted reports whether nothing has started on b: in batch mode its
// process is not spawned, in worker mode none of its records was queued to
// the worker. A batch in which no record begins (it commits empty output
// at once), one that failed and one whose COMMIT was sent have started.
func (s *shim) unstarted(b *batchRun) bool {
	if b == nil || b.failure != nil || b.commitSent || b.retired {
		return false
	}
	if s.rep.w != nil {
		return !b.open && !b.acked
	}
	return b.p == nil && !b.routerClosed
}

// abandonBatch ends a shim told to stop whose batch did not finish in
// time: the batch is given back (giveBack) so that it is leased again at
// once, then sig is passed on to the process's group, which is given
// stopGrace to exit and then killed. The batch is not reported as failed.
func (s *shim) abandonBatch(sig os.Signal) *exitErr {
	b := s.rep.b
	gave := s.giveBack(b) // before the process is signalled: it cannot commit now
	code, status := 0, "had exited: "+b.exitStatus
	switch {
	case b.retired:
		status = "had ended"
	case b.p == nil:
		status = "was not started"
	case !b.exited:
		signalGroup(b.p.child, sig)
		if st, ok := s.awaitExit(b.procRun, stopGrace, nil); ok {
			code, status = exitCode(st), "exited: "+st.String()
		} else {
			code, status = 128+9, "did not exit and was killed"
		}
	default:
		code = b.exitCode
	}
	// A failure decided before the stop time ran out is still reported
	// when this session can: the batch's frames are in order on it. Not
	// connected, or not resumed after a reconnect (held), it is left: a
	// stopping replica does not redial to report, and the coordinator
	// charges nothing for an abandoned lease. One already sent on this
	// session (awaiting its ack) is not sent twice.
	if b.failure != nil && s.conn != nil && !b.held && !b.failSent {
		s.conn.send(b.failure)
		s.logf("batch %d failed: exit code %d: %s", b.lease.Seq, b.failure.ExitCode, b.failure.Message)
	}
	what := "abandoned"
	if gave {
		what = "given back"
	}
	return &exitErr{code: ExitTerminated, err: fmt.Errorf("stopped by %s; batch %d of [%d, %d) %s; process %s (code %d)",
		signalName(s.rep.stopSig), b.lease.Seq, b.lease.Start, b.lease.End, what, status, code)}
}

// awaitExit waits up to d for process b to exit, keeping the connection
// state current meanwhile. A signal on sigs (nil: none) ends the wait too,
// recorded in replica.interrupted. The process's log and metric lines are
// passed on meanwhile (stderrWhileExiting); once it has exited, its stderr
// is read to its end for at most stopGrace, within d, so that its last
// lines reach the pod's log and the final STATS before it is retired.
func (s *shim) awaitExit(b *procRun, d time.Duration, sigs <-chan os.Signal) (*os.ProcessState, bool) {
	t := time.NewTimer(d)
	defer t.Stop()
	var (
		exited  *os.ProcessState
		drained <-chan time.Time // after the exit: the end of the wait for stderr's end
	)
	for {
		if exited != nil && b.stderrEOF {
			return exited, true
		}
		select {
		case sig := <-sigs:
			if exited != nil {
				return exited, true
			}
			s.logf("%s while waiting for the process to exit; not waiting any longer", signalName(sig))
			s.rep.interrupted = true
			return nil, false
		case <-drained:
			return exited, true
		case ev := <-s.events:
			switch ev := ev.(type) {
			case procEvent:
				if ev.gen != b.gen || b.retired {
					break
				}
				switch pe := ev.ev.(type) {
				case childExit:
					if pe.err == nil {
						b.exited = true
						exited = pe.state
						dt := time.NewTimer(stopGrace)
						defer dt.Stop()
						drained = dt.C
					}
				case stderrLines:
					for _, l := range pe {
						s.stderrWhileExiting(b, l)
					}
				case stderrEnd:
					b.stderrEOF = true
				}
			case dialed:
				s.dialing = false
				s.redirects = ev.redirects
				s.attach(ev.nc, ev.ack)
			case dialFailed:
				s.dialing = false
			case connLost:
				if s.conn != nil && ev.gen == s.conn.gen {
					s.conn.abort()
					s.conn = nil
				}
			}
		case <-t.C:
			return exited, exited != nil
		case <-s.ctx.Done():
			return exited, exited != nil
		}
	}
}

// stderrWhileExiting acts on a stderr line of process b while the shim
// waits for it to exit: log and metric lines (and plain text) are passed on
// as always; other control messages, which could change a batch that is
// being ended, are not acted on.
func (s *shim) stderrWhileExiting(b *procRun, ev stderrLine) {
	if ev.err != nil || (ev.isCtl && ev.ctl.Kind != KindLog && ev.ctl.Kind != KindMetric) {
		return
	}
	s.passOn(ev)
	b.lastLine = bytes.Clone(ev.raw)
}
