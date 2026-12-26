package shim

import (
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// parAckGiveBack is parAck from a coordinator that lists failed-ack and
// give-back.
func parAckGiveBack(process string) *wire.HelloAck {
	a := parAck(process)
	a.Features = []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack}
	return a
}

// framesToEOF reads the shim's frames until it closes the connection in
// order, and returns them.
func (f *fakeConn) framesToEOF() []any {
	f.t.Helper()
	var out []any
	for {
		require.NoError(f.t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
		fr, err := wire.ReadFrame(f.c)
		if err != nil {
			require.ErrorIs(f.t, err, io.EOF, "the session is closed in order")
			_ = f.c.Close()
			return out
		}
		m, err := wire.Decode(fr)
		require.NoError(f.t, err)
		out = append(out, m)
	}
}

// readyLine is the worker's ready message.
var readyLine = control("ready", "")

// TestWorkerFailsBeforeReady: with announcesReady, a worker that exits 3
// before it is ready gives its batch back, sends no BATCH_FAILED, closes
// the session in order and exits 93 with a message that names the status.
func TestWorkerFailsBeforeReady(t *testing.T) {
	addr, conns := fakeCoord(t)
	calls := filepath.Join(t.TempDir(), "calls")
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", AnnouncesReady: true, after: fastBackoff,
		Command: sh("exec " + workerCmd(calls, "-load", "100ms", "-fail-before-ready", "3"))})
	f := nextConn(t, conns)
	require.Contains(t, await[wire.Hello](f).Features, names.FeatureGiveBack)
	f.write(parAckGiveBack(names.ProcessWorker))
	f.leaseOne()
	var gave []uint64
	for _, m := range f.framesToEOF() {
		switch m := m.(type) {
		case *wire.GiveBack:
			gave = append(gave, m.Seq)
		case *wire.BatchFailed, *wire.ErrorMsg, *wire.Commit:
			t.Fatalf("unexpected %#v", m)
		}
	}
	require.Equal(t, []uint64{1}, gave)
	r.requireExit(ExitStartFailed)
	require.Contains(t, r.stderr.String(), "the worker failed before it was ready: exit status 3")
}

// TestWorkerFailsAfterReady: with announcesReady, a worker that said ready
// and then fails its batch takes plan 4's path: BATCH_FAILED, and 92 once
// it is acknowledged; nothing is given back.
func TestWorkerFailsAfterReady(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", AnnouncesReady: true, after: fastBackoff,
		Command: sh(fmt.Sprintf("echo '%s' >&2; read l; exit 3", readyLine))})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAckGiveBack(names.ProcessWorker))
	f.leaseOne()
	bf, ok := f.next().(*wire.BatchFailed)
	require.True(t, ok, "BATCH_FAILED first")
	require.Equal(t, 3, bf.ExitCode)
	f.write(&wire.BatchFailedAck{Seq: 1})
	for _, m := range f.framesToEOF() {
		_, gave := m.(*wire.GiveBack)
		require.False(t, gave)
	}
	r.requireExit(ExitReplace)
}

// TestWorkerThatNeverSaysReady: without announcesReady (the default), a
// worker that talks the protocol by hand and fails on its first record is
// charged to its batch, as today.
func TestWorkerThatNeverSaysReady(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls, "-no-ready", "-fail-line", "1"))...).requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	require.Equal(t, 3, e.failures()[0].ExitCode)
}

// TestFailsBeforeReadyWithoutTheFlag: a worker that fails before it is
// ready, on a node that does not declare announcesReady, is charged to its
// batch as in plan 4: pipelines that do not declare it behave as before.
// It is never a start failure (exit 93). The worker fails only once its
// batch has reached it (the shell in front of it waits for the first byte
// of its input, which the shim writes only after the replica took its
// lease), so the replica holds the batch when the worker fails: a worker
// that fails before any batch reached the replica has none to be charged
// to, and its pod's failure is counted instead.
//
// Normally the shim reports BATCH_FAILED and exits ExitReplace. When the
// session does not close in order after the report (the coordinator may
// end it first; under load this happens), the shim cannot know the report
// was stored and falls back, by design (endReplica), to exiting with the
// worker's own code, 3, for the operator to count the pod instead: that
// end is accepted here, with its message, as the same charge by the other
// route.
func TestFailsBeforeReadyWithoutTheFlag(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	calls := filepath.Join(t.TempDir(), "calls")
	r := e.runReplica(0, 1, sh("head -c1 >/dev/null; exec "+workerCmd(calls, "-fail-before-ready", "3"))...)
	switch code := r.wait(); code {
	case ExitReplace:
		e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
		require.Equal(t, 3, e.failures()[0].ExitCode)
	case 3:
		require.Contains(t, r.stderr.String(), "could not be reported in order; exiting 3, the process's failure")
	default:
		t.Fatalf("exit %d, want %d or the fallback 3; stderr:\n%s", code, ExitReplace, r.stderr)
	}
}

// TestAckImpliesReady: with announcesReady, a worker that never says ready
// is ready once its first batch is acknowledged: a failure after that is a
// BATCH_FAILED, not exit 93.
func TestAckImpliesReady(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300") // the first batch ends before line 150
	calls := filepath.Join(t.TempDir(), "calls")
	r := e.runWith(Options{Token: parTok(0, 1), AnnouncesReady: true, after: fastBackoff,
		Command: sh("exec " + workerCmd(calls, "-no-ready", "-fail-line", "150"))})
	r.requireExit(ExitReplace)
	require.Equal(t, 1, e.committed())
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	require.Equal(t, 3, e.failures()[0].ExitCode)
}

// TestPoisonedFirstRecordIsABatchFailure: with announcesReady, an SDK
// worker has said ready before it reads its first record, so a record that
// makes it fail is charged to the batch.
func TestPoisonedFirstRecordIsABatchFailure(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	calls := filepath.Join(t.TempDir(), "calls")
	r := e.runWith(Options{Token: parTok(0, 1), AnnouncesReady: true, after: fastBackoff,
		Command: sh("exec " + workerCmd(calls, "-fail-line", "1"))})
	r.requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	require.Equal(t, 3, e.failures()[0].ExitCode)
}

// TestProgramExiting93IsExit1: 93 is reserved for the shim: a process that
// exits 93 makes the shim exit 1, reporting the real code; a ready message
// of a node that is not parallel, or of a batch-mode process, is ignored.
func TestProgramExiting93IsExit1(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	r := e.run("src", 1, sh(fmt.Sprintf("echo '%s' >&2; exit %d", readyLine, ExitStartFailed))...)
	r.requireExit(1)
	require.Contains(t, r.stderr.String(), "exit status "+strconv.Itoa(ExitStartFailed))
	require.Contains(t, r.stderr.String(), "86-93 are reserved")
	le := e.status("src").LastError
	require.NotNil(t, le)
	require.Contains(t, le.Message, strconv.Itoa(ExitStartFailed))

	pe := newParEnv(t, parSpecs(1, 10000, 0))
	pe.feed("seq", "1", "10")
	pr := pe.runReplica(0, 1, sh(fmt.Sprintf("echo '%s' >&2; cat", readyLine))...)
	pr.requireExit(0)
	require.Equal(t, seqOutput(1, 10), pe.parOutput("output"))
	require.NotContains(t, pr.stderr.String(), "ignoring ready")
}

// TestStopGivesBatchBack: a replica told to stop that cannot finish its
// batch in time gives it back: another replica gets it at once, with the
// lease grace an hour away; nothing is charged.
func TestStopGivesBatchBack(t *testing.T) {
	e := newParEnv(t, parSpecs(2, 10000, 0), func(c *coord.Config) { c.BatchLeaseGrace = time.Hour })
	e.feed("seq", "1", "100")
	started := filepath.Join(t.TempDir(), "started")
	b := e.runReplicaBinary(0, 1, "3", sh(fmt.Sprintf("touch %s; exec sleep 100", started))...)
	waitFile(t, started)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
	require.Zero(t, e.committed())
	e.runReplica(1, 1, "cat").requireExit(0)
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
	require.Empty(t, e.failures(), "a batch given back is not a failure")
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
}

// TestNoGiveBackWithoutFeature (mixed versions): against a coordinator that
// does not list give-back, a worker that failed before it was ready still
// exits 93 without GIVE_BACK (and without BATCH_FAILED), and a stopped
// replica closes as today, without GIVE_BACK.
func TestNoGiveBackWithoutFeature(t *testing.T) {
	t.Run("start", func(t *testing.T) {
		addr, conns := fakeCoord(t)
		calls := filepath.Join(t.TempDir(), "calls")
		r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", AnnouncesReady: true, after: fastBackoff,
			Command: sh("exec " + workerCmd(calls, "-fail-before-ready", "3"))})
		f := nextConn(t, conns)
		await[wire.Hello](f)
		f.write(parAckFailed(names.ProcessWorker))
		f.leaseOne()
		for _, m := range f.framesToEOF() {
			switch m.(type) {
			case *wire.GiveBack, *wire.BatchFailed, *wire.ErrorMsg:
				t.Fatalf("unexpected %#v", m)
			}
		}
		r.requireExit(ExitStartFailed)
	})
	t.Run("stop", func(t *testing.T) {
		e := newParEnv(t, parSpecs(2, 10000, 0))
		e.feed("seq", "1", "100")
		p := newFrameProxy(t, e.addr, true)
		started := filepath.Join(t.TempDir(), "started")
		b := runBinaryAt(t, p.addr(), []string{names.EnvDrainSeconds + "=3"}, parTok(0, 1), sh(fmt.Sprintf("touch %s; exec sleep 100", started))...)
		waitFile(t, started)
		require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
		require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
		require.NotEmpty(t, p.sent())
		for _, f := range p.sent() {
			require.NotEqual(t, wire.TGiveBack, f.Type)
		}
		e.runReplica(1, 1, "cat").requireExit(0) // after the lease's grace
		require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
	})
}

// TestStopGivesUnstartedBatchBackAtOnce: a stop that finds the replica
// holding a batch on which nothing has started (batch mode: its process is
// not spawned; worker mode: none of its records reached the worker) gives
// it back at once, without the drain time, when the coordinator takes
// batches back; against a coordinator that does not, the batch keeps the
// drain time, as before. A batch whose process has started keeps the
// drain time either way.
func TestStopGivesUnstartedBatchBackAtOnce(t *testing.T) {
	const drain = 3 * time.Second
	type result struct {
		frames  []any
		elapsed time.Duration
	}
	stop := func(t *testing.T, process string, giveBack, started bool, marker string) result {
		addr, conns := fakeCoord(t)
		cmd := sh(fmt.Sprintf("touch %s; exec cat", marker))
		if started {
			cmd = sh(fmt.Sprintf("touch %s; exec sleep 100", marker))
		}
		b := runBinaryAt(t, addr, []string{names.EnvDrainSeconds + "=3"}, "x#1", cmd...)
		f := nextConn(t, conns)
		await[wire.Hello](f)
		ack := parAckFailed(process)
		if giveBack {
			ack = parAckGiveBack(process)
		}
		f.write(ack)
		require.Equal(t, uint64(1), await[wire.Ready](f).Seq)
		f.write(&wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 0}})
		f.write(&wire.Window{Port: 1, Limit: 1 << 20})
		await[wire.Window](f) // the shim holds the batch
		if started {
			f.write(&wire.Data{Port: wire.InputPort, Offset: 0, Bytes: []byte("abc\n")})
			waitFile(t, marker)
		} else if process == names.ProcessWorker {
			waitFile(t, marker) // the worker runs; the batch has not reached it
		}
		at := time.Now()
		require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
		frames := f.framesToEOF()
		require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
		return result{frames, time.Since(at)}
	}
	gaveBack := func(frames []any) bool {
		for _, m := range frames {
			if g, ok := m.(*wire.GiveBack); ok {
				require.Equal(t, uint64(1), g.Seq)
				return true
			}
		}
		return false
	}
	for _, process := range []string{names.ProcessBatch, names.ProcessWorker} {
		t.Run(process+" not started", func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "started")
			r := stop(t, process, true, false, marker)
			require.True(t, gaveBack(r.frames), "given back")
			require.Less(t, r.elapsed, drain, "at once, not after the drain time")
			if process == names.ProcessBatch {
				require.NoFileExists(t, marker, "the batch's process is never started")
			}
		})
		t.Run(process+" not started, no give-back", func(t *testing.T) {
			r := stop(t, process, false, false, filepath.Join(t.TempDir(), "started"))
			require.False(t, gaveBack(r.frames))
			require.GreaterOrEqual(t, r.elapsed, drain, "the drain time, as before")
		})
		t.Run(process+" started", func(t *testing.T) {
			r := stop(t, process, true, true, filepath.Join(t.TempDir(), "started"))
			require.True(t, gaveBack(r.frames), "given back at the end of the drain time")
			require.GreaterOrEqual(t, r.elapsed, drain, "a started batch keeps the drain time")
		})
	}
}
