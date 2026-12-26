package shim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
	"runnel.stream/runnel/sdk"
)

// workerSpecs is parSpecs with the parallel node in worker mode.
func workerSpecs(maxReplicas int, batchBytes uint64, timeout time.Duration, ports ...string) []coord.NodeSpec {
	specs := parSpecs(maxReplicas, batchBytes, timeout, ports...)
	p := *specs[1].Parallel
	p.Process = names.ProcessWorker
	specs[1].Parallel = &p
	return specs
}

// workerCmd is test/progs/worker appending its records to calls, with the
// flags extra.
func workerCmd(calls string, extra ...string) string {
	return strings.Join(append([]string{workerBin, "-calls", calls}, extra...), " ")
}

// sortedLines returns the lines of b without their LFs, sorted.
func sortedLines(b []byte) []string {
	l := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	slices.Sort(l)
	return l
}

// workerOut is what test/progs/worker makes of in: upper-cased, and the
// last record ended with the LF the shim appends.
func workerOut(in []byte) []byte {
	out := bytes.ToUpper(in)
	if len(out) > 0 && out[len(out)-1] != '\n' {
		out = append(out, '\n')
	}
	return out
}

// readAll returns the concatenated contents of the files at paths (a
// missing file is empty).
func readAll(t *testing.T, paths ...string) []byte {
	t.Helper()
	var out []byte
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if !errors.Is(err, os.ErrNotExist) {
			require.NoError(t, err)
		}
		out = append(out, b...)
	}
	return out
}

func TestSDKNamesMatch(t *testing.T) {
	require.Equal(t, EnvStateFile, sdk.EnvStateFile)
	require.Equal(t, names.ControlKey, sdk.ControlKey)
}

func TestWorkerModeEndToEnd(t *testing.T) {
	e := newParEnv(t, workerSpecs(2, 1000, 0))
	args := genArgs(6000, 21)
	e.feed(append([]string{genBin}, args...)...)
	dir := t.TempDir()
	var calls, starts [2]string
	var runs [2]*shimRun
	for i := range 2 {
		calls[i], starts[i] = filepath.Join(dir, fmt.Sprint("calls", i)), filepath.Join(dir, fmt.Sprint("starts", i))
		runs[i] = e.runReplica(i, 1, counted(starts[i], "exec "+workerCmd(calls[i], "-load", "200ms", "-per-record", "1ms"))...)
	}
	for _, r := range runs {
		r.requireExit(0)
	}
	in := genOutput(t, args...)
	requireSame(t, workerOut(in), e.parOutput("output"), "output")
	for i := range 2 {
		require.Equal(t, 1, lines(t, starts[i]), "replica %d started its worker once", i)
	}
	require.Equal(t, sortedLines(in), sortedLines(readAll(t, calls[0], calls[1])), "every record exactly once")
	require.Equal(t, 6, e.committed())
	require.Empty(t, e.failures())
}

func TestWorkerLoadsOnce(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	args := genArgs(4000, 22)
	e.feed(append([]string{genBin}, args...)...)
	dir := t.TempDir()
	calls, starts := filepath.Join(dir, "calls"), filepath.Join(dir, "starts")
	at := time.Now()
	e.runReplica(0, 1, counted(starts, "exec "+workerCmd(calls, "-load", "500ms"))...).requireExit(0)
	took := time.Since(at)
	require.Equal(t, 4, e.committed())
	require.Equal(t, 1, lines(t, starts), "one process for four batches")
	require.GreaterOrEqual(t, took, 500*time.Millisecond)
	require.Less(t, took, 3*time.Second)
	requireSame(t, workerOut(genOutput(t, args...)), e.parOutput("output"), "output")
}

func TestWorkerFailureOnBatch(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls, "-fail-line", "150"))...).requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	f := e.failures()[0]
	require.Equal(t, 3, f.ExitCode)
	require.Contains(t, f.Message, "exit status 3")
	// The replacement completes the node; the failed batch is run again.
	e.runReplica(0, 2, sh("exec "+workerCmd(calls))...).requireExit(0)
	require.Equal(t, seqOutput(1, 300), e.parOutput("output"))
	require.Len(t, e.failures(), 1)
}

func TestWorkerFailureWhileIdle(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	e.run("src", 1, sh("seq 1 100; exec sleep 30")...) // the input stays open
	dir := t.TempDir()
	pidFile, calls := filepath.Join(dir, "pid"), filepath.Join(dir, "calls")
	killPIDFile(t, pidFile)
	r := e.runReplica(0, 1, sh(fmt.Sprintf("echo $$ > %s; exec %s", pidFile, workerCmd(calls)))...)
	e.eventually(func() bool { return e.committed() == 1 }, "the first batch committed")
	b, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	require.NoError(t, err)
	require.NoError(t, syscall.Kill(pid, syscall.SIGKILL))
	r.requireExit(128 + int(syscall.SIGKILL))
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
	require.Empty(t, e.failures(), "no batch is charged")
}

func TestWorkerDrop(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 500*time.Millisecond))
	e.feed("seq", "1", "300")
	dir := t.TempDir()
	pidFile, calls := filepath.Join(dir, "pid"), filepath.Join(dir, "calls")
	killPIDFile(t, pidFile)
	r := e.runReplica(0, 1, sh(fmt.Sprintf("echo $$ > %s; exec %s", pidFile, workerCmd(calls, "-per-record", "30s")))...)
	r.requireExit(ExitReplace)
	b, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	require.NoError(t, err)
	e.eventually(func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, "the worker is gone")
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the time limit is charged by the coordinator, once")
	require.Zero(t, e.committed())
	require.Nil(t, e.status(parNode).LastError, "a drop closes quietly")
}

func TestWorkerStop(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed("seq", "1", "20")
	dir := t.TempDir()
	calls, exited := filepath.Join(dir, "calls"), filepath.Join(dir, "exited")
	b := e.runReplicaBinary(0, 1, "10", sh(fmt.Sprintf("%s; echo $? > %s", workerCmd(calls, "-per-record", "50ms"), exited))...)
	require.Eventually(t, func() bool { return lines(t, calls) >= 2 }, waitFor, 2*time.Millisecond)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	requireStoppedOnLastBatch(t, b)
	require.Equal(t, 1, e.committed(), "the batch committed")
	require.Equal(t, seqOutput(1, 20), e.parOutput("output"))
	require.Equal(t, "0\n", string(readAll(t, exited)), "stdin closed: the worker exited 0")
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
}

func TestWorkerFinish(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	args := genArgs(2500, 23)
	e.feed(append([]string{genBin}, args...)...)
	dir := t.TempDir()
	calls, exited := filepath.Join(dir, "calls"), filepath.Join(dir, "exited")
	e.runReplica(0, 1, sh(fmt.Sprintf("%s; echo $? > %s", workerCmd(calls), exited))...).requireExit(0)
	requireSame(t, workerOut(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, "0\n", string(readAll(t, exited)), "stdin closed: the worker exited 0")
	require.Equal(t, 3, e.committed())
}

func TestWorkerFinishWithFailingExit(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	e.feed("seq", "1", "50")
	calls := filepath.Join(t.TempDir(), "calls")
	r := e.runReplica(0, 1, sh(workerCmd(calls)+"; exit 5")...)
	r.requireExit(0)
	require.Equal(t, seqOutput(1, 50), e.parOutput("output"))
	require.Equal(t, 1, strings.Count(r.stderr.String(), "exit status 5"), r.stderr.String())
}

func TestAcknowledgementBeyondInput(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed("seq", "1", "10")
	ack := control("batch", `,"in":{"lines":1000},"out":{"bytes":0}`)
	r := e.runReplica(0, 1, sh(fmt.Sprintf(`read l; echo '%s' >&2; exec sleep 30`, ack))...)
	r.requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	f := e.failures()[0]
	require.Equal(t, ExitBadControl, f.ExitCode)
	require.Contains(t, f.Message, "bad control message")
	require.Contains(t, f.Message, "beyond")
}

// Ruling 4: a batch without a record commits at once with empty output.
func TestWorkerEmptyBatch(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 100, 0))
	e.feed(sh(`head -c 250 /dev/zero | tr '\0' a; printf '\nb\n'`)...)
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls))...).requireExit(0)
	require.Equal(t, strings.Repeat("A", 250)+"\nB\n", string(e.parOutput("output")))
	st := e.parState()
	require.Len(t, st.Committed, 3)
	var sizes []uint64
	for start := range st.Committed {
		c, err := batch.LoadCommit(context.Background(), e.mem, e.parKey(), start)
		require.NoError(t, err)
		sizes = append(sizes, c.Ports["output"].Bytes)
	}
	slices.Sort(sizes)
	require.Equal(t, []uint64{0, 2, 251}, sizes)
}

func TestWorkerPartialAcknowledgementIsProgress(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed(sh(`printf 'a\nb\nc\n'`)...)
	partial := control("batch", `,"in":{"lines":1},"out":{"bytes":2}`)
	full := control("batch", `,"in":{"lines":3},"out":{"bytes":6}`)
	script := fmt.Sprintf(`read a; echo $a; echo '%s' >&2; sleep 0.2; read b; read c; echo $b; echo $c; echo '%s' >&2; exec cat >/dev/null`, partial, full)
	e.runReplica(0, 1, sh(script)...).requireExit(0)
	require.Equal(t, "a\nb\nc\n", string(e.parOutput("output")))
	require.Equal(t, 1, e.committed())
	require.Empty(t, e.failures())
}

func TestWorkerLastRecordWithoutLF(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed(sh(`printf 'a\nb\nc'`)...)
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls))...).requireExit(0)
	require.Equal(t, "A\nB\nC\n", string(e.parOutput("output")))
	require.Equal(t, "a\nb\nc\n", string(readAll(t, calls)))
}

// Ruling 5: the failure cannot be delivered (the coordinator is
// unreachable): the shim exits with the process's failure, so the operator
// counts the pod.
func TestWorkerFailureNotDeliveredIsCounted(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	var p *framedProxy
	var cut atomic.Int32
	p = newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		if f.Type == wire.TData && f.Payload[0] == wire.InputPort && cut.Add(1) == 1 {
			p.refuseFor(time.Minute)
			return forwardAndCut // the batch's input arrives, then the coordinator is gone
		}
		return forward
	})
	calls := filepath.Join(t.TempDir(), "calls")
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff, reportWithin: time.Second,
		Command: sh("exec " + workerCmd(calls, "-per-record", "150ms", "-fail-line", "5"))})
	r.requireExit(3)
	require.Contains(t, r.stderr.String(), "could not be reported")
	require.Empty(t, e.failures())
}

// TestWorkerReconnectMidBatch: the connection is cut while the second
// batch's input is still being delivered (records spanning DATA frames, the
// worker slow, delivered input waiting in the shim's queue): output exactly
// once, the same worker throughout, every record handed to it once.
func TestWorkerReconnectMidBatch(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300<<10, 0))
	args := genArgs(900<<10, 24, "-line", "301")
	e.feed(append([]string{genBin}, args...)...)
	var batches, inputs atomic.Int32
	p := newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		switch {
		case f.Type == wire.TBatch:
			batches.Add(1)
		case f.Type == wire.TData && batches.Load() == 2 && f.Payload[0] == wire.InputPort && inputs.Add(1) == 5:
			// The second batch's last input frame (64 KiB frames): about
			// 300 KiB delivered, while the worker holds at most its pipe,
			// its 64 KiB read buffer and one chunk in flight.
			return forwardAndCut
		}
		return forward
	})
	dir := t.TempDir()
	calls, starts := filepath.Join(dir, "calls"), filepath.Join(dir, "starts")
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff, StdinBuffer: 200 << 10,
		Command: counted(starts, "exec "+workerCmd(calls, "-per-record", "1ms"))})
	r.requireExit(0)
	require.GreaterOrEqual(t, inputs.Load(), int32(5), "cut mid-input")
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2), "reconnected")
	in := genOutput(t, args...)
	requireSame(t, workerOut(in), e.parOutput("output"), "output")
	require.Equal(t, 1, lines(t, starts), "the same worker throughout")
	require.Equal(t, sortedLines(in), sortedLines(readAll(t, calls)), "every record exactly once")
	require.Equal(t, 3, e.committed())
	require.Empty(t, e.failures())
}

// Fix 1: BATCH_FAILED counts as delivered (ExitReplace) only when the
// session closes in order: the peer's clean EOF after ours. A peer that
// resets instead leaves the shim with the process's failure.
func TestWorkerFailureReportNeedsCleanClose(t *testing.T) {
	for name, c := range map[string]struct {
		reset bool
		want  int
	}{"reset": {true, 3}, "clean": {false, ExitReplace}} {
		t.Run(name, func(t *testing.T) {
			addr, conns := fakeCoord(t)
			r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
			f := nextConn(t, conns)
			await[wire.Hello](f)
			f.write(parAck(names.ProcessWorker))
			await[wire.Ready](f)
			f.write(&wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 0}})
			f.write(&wire.Window{Port: 1, Limit: 1 << 20})
			f.write(&wire.Data{Port: wire.InputPort, Offset: 0, Bytes: []byte("abc\n")})
			bf := await[wire.BatchFailed](f)
			require.Equal(t, 3, bf.ExitCode)
			if c.reset {
				require.NoError(t, f.c.(*net.TCPConn).SetLinger(0))
				_ = f.c.Close()
			} else {
				for {
					require.NoError(t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
					if _, err := wire.ReadFrame(f.c); err != nil {
						require.ErrorIs(t, err, io.EOF)
						break
					}
				}
				_ = f.c.Close()
			}
			r.requireExit(c.want)
		})
	}
}

// Fix 2: DROP of a batch the worker acknowledged keeps the worker.
func TestWorkerDropAfterAcknowledgement(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	args := genArgs(3000, 25)
	e.feed(append([]string{genBin}, args...)...)
	var cuts atomic.Int32
	p := newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		if f.Type == wire.TCommitted && cuts.Add(1) == 1 {
			return dropAndCut
		}
		return forward
	})
	dir := t.TempDir()
	calls, starts := filepath.Join(dir, "calls"), filepath.Join(dir, "starts")
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff,
		Command: counted(starts, "exec "+workerCmd(calls))})
	r.requireExit(0)
	require.GreaterOrEqual(t, cuts.Load(), int32(1))
	require.Contains(t, r.stderr.String(), "dropped batch")
	in := genOutput(t, args...)
	requireSame(t, workerOut(in), e.parOutput("output"), "output")
	require.Equal(t, 1, lines(t, starts), "the same worker afterwards")
	require.Equal(t, sortedLines(in), sortedLines(readAll(t, calls)), "every record exactly once")
	require.Equal(t, 3, e.committed())
}

// Fix 2: the worker dies after its batch was acknowledged, COMMITTED is
// lost and HELD is answered DROP: an ordinary node failure, never 92.
func TestWorkerCrashAfterAcknowledgementIsCounted(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	args := genArgs(2000, 26)
	e.feed(append([]string{genBin}, args...)...)
	dir := t.TempDir()
	pidFile, calls := filepath.Join(dir, "pid"), filepath.Join(dir, "calls")
	killPIDFile(t, pidFile)
	var cuts atomic.Int32
	var p *framedProxy
	p = newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		if f.Type == wire.TCommitted && cuts.Add(1) == 1 {
			b, err := os.ReadFile(pidFile)
			if pid, perr := strconv.Atoi(strings.TrimSpace(string(b))); err == nil && perr == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
			p.refuseFor(500 * time.Millisecond) // the exit is seen before HELD is answered
			return dropAndCut
		}
		return forward
	})
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff,
		Command: sh(fmt.Sprintf("echo $$ > %s; exec %s", pidFile, workerCmd(calls)))})
	r.requireExit(128 + int(syscall.SIGKILL))
	require.Contains(t, r.stderr.String(), "dropped batch")
	require.Equal(t, 1, e.committed())
	require.Empty(t, e.failures(), "no batch is charged")
}

// Fix 3: several output ports: records claimed in turn, by lines and by
// bytes; every batch commits exactly its records' output per port.
func TestWorkerSeveralPorts(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0, "a", "b"))
	e.feed("seq", "1", "400")
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls, "-ports", "a,b"))...).requireExit(0)
	in := seqOutput(1, 400)
	var want [2][]byte
	type rec struct {
		off  uint64
		port int
		n    uint64
	}
	var recs []rec
	off := uint64(0)
	for i, l := range strings.SplitAfter(string(in), "\n") {
		if l == "" {
			continue
		}
		want[i%2] = append(want[i%2], l...)
		recs = append(recs, rec{off, i % 2, uint64(len(l))})
		off += uint64(len(l))
	}
	require.Equal(t, want[0], e.parOutput("a"))
	require.Equal(t, want[1], e.parOutput("b"))
	st := e.parState()
	require.GreaterOrEqual(t, len(st.Committed), 4)
	var starts []uint64
	for start := range st.Committed {
		starts = append(starts, start)
	}
	slices.Sort(starts)
	for k, start := range starts {
		end := uint64(len(in))
		if k+1 < len(starts) {
			end = starts[k+1]
		}
		var sizes [2]uint64
		for _, r := range recs {
			if r.off >= start && r.off < end {
				sizes[r.port] += r.n
			}
		}
		c, err := batch.LoadCommit(context.Background(), e.mem, e.parKey(), start)
		require.NoError(t, err)
		require.Equal(t, sizes[0], c.Ports["a"].Bytes, "batch at %d, port a", start)
		require.Equal(t, sizes[1], c.Ports["b"].Bytes, "batch at %d, port b", start)
	}
	require.Empty(t, e.failures())
}

// Fix 3: stdout below the acknowledged out that no route message claims
// fails the batch as unclaimed output.
func TestWorkerUnclaimedOutputFailsTheBatch(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 300, 0, "a", "b"))
	e.feed("seq", "1", "400")
	calls := filepath.Join(t.TempDir(), "calls")
	e.runReplica(0, 1, sh("exec "+workerCmd(calls, "-ports", "a,b", "-unclaimed-line", "150"))...).requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	f := e.failures()[0]
	require.Equal(t, ExitUnclaimed, f.ExitCode)
	require.Contains(t, f.Message, "unclaimed stdout")
}

// Fix 5: a chunk being written counts as held: the worker may have read it.
func TestWorkerHoldsChunkInFlight(t *testing.T) {
	s := &shim{rep: &replica{w: &worker{inBytes: 10}}}
	b := &batchRun{in: &inputSide{}, inAt: 10}
	require.False(t, s.workerHolds(b), "nothing written")
	b.in.inflight = []byte("abc\n")
	require.True(t, s.workerHolds(b), "a chunk in flight")
	b.in.inflight, s.rep.w.inBytes = nil, 14
	require.True(t, s.workerHolds(b), "a chunk written")
	b.acked = true
	require.False(t, s.workerHolds(b), "acknowledged")
}

// Fix 7: the SDK's control lines are valid JSON for any string, as the
// shim's own parser reads them.
func TestSDKControlLinesParse(t *testing.T) {
	odd := "q\"b\\c\x01d é"
	var ctl bytes.Buffer
	require.NoError(t, sdk.Route(&ctl, odd, sdk.Count{Lines: 2}))
	require.NoError(t, sdk.Route(&ctl, odd, sdk.Count{Bytes: 7}))
	require.NoError(t, sdk.Log(&ctl, odd, odd, map[string]any{odd: odd}))
	require.NoError(t, sdk.Metric(&ctl, odd, 1.5, odd))
	require.NoError(t, sdk.Checkpoint(&ctl, sdk.Count{}, sdk.Count{}, map[string]string{odd: odd}))
	lines := strings.Split(strings.TrimSuffix(ctl.String(), "\n"), "\n")
	require.Len(t, lines, 5)
	parse := func(l string) Control {
		c, ok, err := ParseLine([]byte(l))
		require.NoError(t, err, l)
		require.True(t, ok, l)
		return c
	}
	c := parse(lines[0])
	require.Equal(t, KindRoute, c.Kind)
	require.Equal(t, odd, c.Port)
	require.Equal(t, uint64(2), *c.Lines)
	c = parse(lines[1])
	require.Equal(t, odd, c.Port)
	require.Equal(t, uint64(7), *c.Bytes)
	for _, l := range lines[2:4] {
		c = parse(l)
		var m map[string]any
		require.NoError(t, json.Unmarshal(c.Raw, &m))
		if c.Kind == KindLog {
			require.Equal(t, map[string]any{"runnel": "log", "level": odd, "msg": odd, odd: odd}, m)
		} else {
			require.Equal(t, map[string]any{"runnel": "metric", "name": odd, "value": 1.5, "kind": odd}, m)
		}
	}
	c = parse(lines[4])
	require.Equal(t, KindCheckpoint, c.Kind)
	require.Equal(t, uint64(0), *c.In.Bytes)
	var st map[string]string
	require.NoError(t, json.Unmarshal(c.State, &st))
	require.Equal(t, map[string]string{odd: odd}, st)
}

// Fix 8: a stop signal during the wait for the worker after FINISH kills
// it at once; the shim still exits 0.
func TestWorkerSignalDuringFinish(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed("seq", "1", "10")
	dir := t.TempDir()
	pidFile, calls, done := filepath.Join(dir, "pid"), filepath.Join(dir, "calls"), filepath.Join(dir, "done")
	killPIDFile(t, pidFile)
	b := e.runReplicaBinary(0, 1, "30", sh(fmt.Sprintf("echo $$ > %s; %s; touch %s; exec sleep 30", pidFile, workerCmd(calls), done))...)
	waitFile(t, done) // FINISH came: stdin closed, the process does not exit
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, 0, b.exitWithin(t, 3*time.Second))
	pb, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(pb)))
	require.NoError(t, err)
	e.eventually(func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, "the worker is gone")
	require.Equal(t, seqOutput(1, 10), e.parOutput("output"))
}

// Fix 9: an acknowledgement whose out lies beyond the stdout, with no more
// stdout for the stall time, is a bad control message.
func TestWorkerAcknowledgementStall(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 10000, 0))
	e.feed(sh(`printf 'a\n'`)...)
	ack := control("batch", `,"in":{"lines":1},"out":{"bytes":1000}`)
	r := e.runWith(Options{Token: parTok(0, 1), after: fastBackoff, stdoutStall: 200 * time.Millisecond,
		Command: sh(fmt.Sprintf(`read l; echo x; echo '%s' >&2; exec sleep 30`, ack))})
	r.requireExit(ExitReplace)
	e.eventually(func() bool { return len(e.failures()) == 1 }, "the failure is recorded")
	f := e.failures()[0]
	require.Equal(t, ExitBadControl, f.ExitCode)
	require.Contains(t, f.Message, "no stdout for 200ms")
}

// Fix 9: a worker that exits 0 while it holds no batch is a node failure,
// reported as exit code 1.
func TestWorkerExitZeroWhileIdle(t *testing.T) {
	e := newParEnv(t, workerSpecs(1, 1000, 0))
	e.run("src", 1, sh("echo a; exec sleep 30")...) // the input stays open
	ack := control("batch", `,"in":{"lines":1},"out":{"bytes":2}`)
	r := e.runReplica(0, 1, sh(fmt.Sprintf(`read l; echo $l; echo '%s' >&2; sleep 0.2; exit 0`, ack))...)
	r.requireExit(1)
	require.Equal(t, 1, e.committed(), "the acknowledged batch committed first")
	le := e.status(parNode).LastError
	require.NotNil(t, le)
	require.Equal(t, 1, le.ExitCode)
	require.Contains(t, le.Message, "before its input ended")
	require.Empty(t, e.failures())
}

func TestSendBufCopyFromTruncate(t *testing.T) {
	const at = 1000
	data := make([]byte, 2*maxDataFrame+10)
	for i := range data {
		data[i] = byte(i * 7)
	}
	for _, off := range []uint64{0, 1, maxDataFrame - 1, maxDataFrame, maxDataFrame + 1, 2 * maxDataFrame, 2*maxDataFrame + 10} {
		t.Run(strconv.FormatUint(off, 10), func(t *testing.T) {
			var b sendBuf
			b.reset(at)
			b.append(data)
			require.Equal(t, data[off:], b.copyFrom(at+off))
			b.truncate(at + off)
			require.Equal(t, uint64(at+off), b.end)
			require.Equal(t, data[:off], b.copyFrom(at))
			b.append([]byte("tail"))
			require.Equal(t, append(append([]byte(nil), data[:off]...), "tail"...), b.copyFrom(at))
		})
	}
}

// TestWorkerDropWithFailurePending: a worker-mode batch failed while its
// failure could not be delivered (held after a reconnect), and the claim
// is answered DROP. The failure was never reported, so the shim exits with
// the process's code, which the operator counts, not ExitReplace.
func TestWorkerDropWithFailurePending(t *testing.T) {
	s := &shim{o: Options{reportWithin: time.Second}, rep: &replica{w: &worker{}}}
	b := &batchRun{lease: wire.Batch{Start: 0, End: 100, Seq: 3}, held: true,
		failure: &wire.BatchFailed{Seq: 3, ExitCode: 3, Message: "exited: exit status 3"},
		failX:   &exitErr{code: 3, err: errors.New("exited: exit status 3")}}
	s.rep.b = b
	x := s.workerDrop(b)
	require.NotNil(t, x)
	require.Equal(t, 3, x.code, "%v", x.err)
}

// TestWorkerBatchCreditStopsAtTheBatch: a worker's batch is credited, at
// first, up to its end plus batchSlack, as a batch process's is.
func TestWorkerBatchCreditStopsAtTheBatch(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: sh("read l; exit 3"), after: fastBackoff})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(parAck(names.ProcessWorker))
	await[wire.Ready](f)
	f.write(&wire.Batch{Start: 1000, End: 2000, Seq: 1, InputFrom: 999, Durable: map[string]uint64{"output": 0}})
	f.write(&wire.Window{Port: 1, Limit: 1 << 20})
	w := await[wire.Window](f)
	require.Equal(t, wire.InputPort, w.Port)
	require.Equal(t, uint64(2000+batchSlack), w.Limit)
	f.write(&wire.Data{Port: wire.InputPort, Offset: 999, Bytes: []byte("\nabc\n")})
	require.Equal(t, 3, await[wire.BatchFailed](f).ExitCode)
	for {
		require.NoError(t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
		if _, err := wire.ReadFrame(f.c); err != nil {
			require.ErrorIs(t, err, io.EOF)
			break
		}
	}
	_ = f.c.Close()
	r.requireExit(ExitReplace)
}
