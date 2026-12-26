package shim

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

const parNode = "par"

// parTok is the token of slot's attempt of the parallel node.
func parTok(slot, attempt int) string { return fmt.Sprintf("%s#%d#%d", parNode, attempt, slot) }

// parSpecs is src (replay, one port) → par (parallel, batch mode, ports;
// default "output").
func parSpecs(maxReplicas int, batchBytes uint64, timeout time.Duration, ports ...string) []coord.NodeSpec {
	if len(ports) == 0 {
		ports = []string{"output"}
	}
	return []coord.NodeSpec{
		extractor("src", replay, "output"),
		{ID: parNode, Outputs: ports, Input: &coord.EdgeRef{Node: "src", Port: "output"},
			Parallel: &coord.ParallelSpec{MaxReplicas: maxReplicas, BatchBytes: batchBytes, Process: names.ProcessBatch, BatchTimeout: timeout}},
	}
}

// newParEnv is newEnv for parSpecs, with real timers (the parallel node's
// timers poll with Sleep otherwise), a short batch age and a short lease
// grace.
func newParEnv(t *testing.T, specs []coord.NodeSpec, tune ...func(*coord.Config)) *env {
	t.Helper()
	base := func(c *coord.Config) {
		c.Sleep = nil
		c.BatchAge = 50 * time.Millisecond
		c.BatchLeaseGrace = 300 * time.Millisecond
	}
	return newEnv(t, specs, append([]func(*coord.Config){base}, tune...)...)
}

// feed runs src with cmd to its end, so the input is sealed and every
// batch is cut by size before a replica asks.
func (e *env) feed(cmd ...string) {
	e.t.Helper()
	e.run("src", 1, cmd...).requireExit(0)
}

// fastBackoff replaces the backoff between failed batches by 10 ms.
func fastBackoff(time.Duration) <-chan time.Time { return time.After(10 * time.Millisecond) }

// runReplica starts Run for slot's attempt of the parallel node with cmd.
func (e *env) runReplica(slot, attempt int, cmd ...string) *shimRun {
	return e.runWith(Options{Token: parTok(slot, attempt), Command: cmd, after: fastBackoff})
}

func (e *env) parKey() batch.Key {
	return batch.Key{Prefix: e.cfg.Prefix, Namespace: testNS, RunUID: testRun, Node: parNode}
}

// parOutput returns the released output of the parallel node's port.
func (e *env) parOutput(port string) []byte {
	e.t.Helper()
	ctx := context.Background()
	o, err := batch.OpenOutput(ctx, e.mem, e.parKey(), port, nil)
	require.NoError(e.t, err)
	var out []byte
	for uint64(len(out)) < o.End() {
		b, err := o.ReadAt(ctx, uint64(len(out)), 1<<20)
		require.NoError(e.t, err)
		out = append(out, b...)
	}
	return out
}

func (e *env) parState() *batch.State {
	e.t.Helper()
	st, err := batch.Load(context.Background(), e.mem, e.parKey())
	require.NoError(e.t, err)
	return st
}

// failures returns every failure record of the parallel node.
func (e *env) failures() []batch.Failure {
	e.t.Helper()
	var out []batch.Failure
	for start, execs := range e.parState().Failures {
		for _, ex := range execs {
			f, err := batch.LoadFailure(context.Background(), e.mem, e.parKey(), start, ex)
			require.NoError(e.t, err)
			require.NotNil(e.t, f)
			out = append(out, *f)
		}
	}
	return out
}

// committed counts the committed batches.
func (e *env) committed() int { return len(e.parState().Committed) }

// lines counts the lines of the file at path (0 when it does not exist).
func lines(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	require.NoError(t, err)
	return bytes.Count(b, []byte("\n"))
}

// counted is a command that appends a line to starts and then runs script.
func counted(starts, script string) []string {
	return sh(fmt.Sprintf("echo x >> %s; %s", starts, script))
}

func TestBatchModeEndToEnd(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	args := genArgs(5000, 3)
	e.feed(append([]string{genBin}, args...)...)
	starts := filepath.Join(t.TempDir(), "starts")
	e.runReplica(0, 1, counted(starts, "exec tr a-z A-Z")...).requireExit(0)
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 5, lines(t, starts), "one process per batch")
	require.Equal(t, 5, e.committed())
	require.Empty(t, e.failures())
}

func TestTwoReplicasOneOutput(t *testing.T) {
	e := newParEnv(t, parSpecs(2, 1000, 0))
	args := genArgs(5000, 4)
	e.feed(append([]string{genBin}, args...)...)
	dir := t.TempDir()
	s0, s1 := filepath.Join(dir, "s0"), filepath.Join(dir, "s1")
	r0 := e.runReplica(0, 1, counted(s0, "sleep 0.2; exec tr a-z A-Z")...)
	r1 := e.runReplica(1, 1, counted(s1, "sleep 0.2; exec tr a-z A-Z")...)
	r0.requireExit(0)
	r1.requireExit(0)
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.GreaterOrEqual(t, lines(t, s0), 1)
	require.GreaterOrEqual(t, lines(t, s1), 1)
	require.Equal(t, 5, lines(t, s0)+lines(t, s1))
}

// onceThen runs first on the first execution only (marked by marker) and
// then on every later one.
func onceThen(marker, first, then string) []string {
	return sh(fmt.Sprintf("if [ -e %[1]s ]; then exec %[3]s; fi; touch %[1]s; exec %[2]s", marker, first, then))
}

func TestBatchFailureIsReported(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 300, 0))
	e.feed("seq", "1", "300")
	marker := filepath.Join(t.TempDir(), "hit")
	// The first execution that meets line 150 fails; later ones pass.
	script := fmt.Sprintf("if [ -e %[1]s ]; then exec cat; fi; %[2]s -line 150; rc=$?; [ $rc -ne 0 ] && touch %[1]s; exit $rc", marker, poisonBin)
	r := e.runReplica(0, 1, sh(script)...)
	r.requireExit(0)
	require.Equal(t, seqOutput(1, 300), e.parOutput("output"))
	fs := e.failures()
	require.Len(t, fs, 1)
	require.Equal(t, 1, fs[0].ExitCode)
	require.Contains(t, fs[0].Message, "exit status 1")
	require.Contains(t, fs[0].Message, "poison: 150", "the last stderr line")
	require.Equal(t, 4, e.committed())
}

func TestUnclaimedOutputFailsTheBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 2000, 0, "eu", "us", "error"))
	args := genArgs(6000, 5, "-line", "40")
	e.feed(append([]string{genBin}, args...)...)
	marker := filepath.Join(t.TempDir(), "once")
	e.runReplica(0, 1, onceThen(marker, "cat", ctlBin+" "+routeArg)...).requireExit(0)
	fs := e.failures()
	require.Len(t, fs, 1)
	require.Equal(t, ExitUnclaimed, fs[0].ExitCode)
	require.Contains(t, fs[0].Message, "unclaimed stdout")
	want := split(genOutput(t, args...))
	for _, port := range []string{"eu", "us", "error"} {
		requireSame(t, want[port], e.parOutput(port), port)
	}
}

func TestDropKillsTheProcess(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 300, 500*time.Millisecond))
	e.feed("seq", "1", "300")
	dir := t.TempDir()
	marker, pidFile := filepath.Join(dir, "once"), filepath.Join(dir, "pid")
	script := fmt.Sprintf("if [ -e %[1]s ]; then exec cat; fi; touch %[1]s; echo $$ > %[2]s; exec %[3]s -line 5 -hang", marker, pidFile, poisonBin)
	killPIDFile(t, pidFile)
	e.runReplica(0, 1, sh(script)...).requireExit(0)
	require.Equal(t, seqOutput(1, 300), e.parOutput("output"))
	b, err := os.ReadFile(pidFile)
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	require.NoError(t, err)
	e.eventually(func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, "the hanging process is gone")
	fs := e.failures()
	require.Len(t, fs, 1, "the time limit is charged by the coordinator, once")
}

// What a framedProxy hook does with one coordinator frame.
type frameAction int

const (
	forward       frameAction = iota
	dropAndCut                // the frame is lost and the connection cut
	forwardAndCut             // the frame arrives, then the connection is cut
)

// framedProxy forwards connections to target and keeps accepting after a
// cut. The coordinator's frames pass through hook, which may lose one or cut
// the connection; while refuse is in the future, new connections are
// closed at once.
type framedProxy struct {
	l       net.Listener
	target  string
	accepts atomic.Int32
	hook    func(f wire.Frame) frameAction
	up      func(f wire.Frame) // sees the shim's frames, if set
	refuse  atomic.Int64       // UnixNano until which connections are refused

	mu    sync.Mutex
	conns []net.Conn
}

func newFramedProxy(t *testing.T, target string, hook func(wire.Frame) frameAction) *framedProxy {
	return newFramedProxyUp(t, target, hook, nil)
}

// newFramedProxyUp is newFramedProxy whose up sees every frame of the shim.
func newFramedProxyUp(t *testing.T, target string, hook func(wire.Frame) frameAction, up func(wire.Frame)) *framedProxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &framedProxy{l: l, target: target, hook: hook, up: up}
	t.Cleanup(func() { _ = l.Close(); p.cut() })
	go p.serve()
	return p
}

func (p *framedProxy) addr() string { return p.l.Addr().String() }

// refuseFor refuses new connections for d from now.
func (p *framedProxy) refuseFor(d time.Duration) { p.refuse.Store(time.Now().Add(d).UnixNano()) }

func (p *framedProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func (p *framedProxy) serve() {
	for {
		c, err := p.l.Accept()
		if err != nil {
			return
		}
		p.accepts.Add(1)
		if time.Now().UnixNano() < p.refuse.Load() {
			_ = c.Close()
			continue
		}
		s, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, s)
		p.mu.Unlock()
		hook, up := p.hook, p.up
		go func() {
			defer s.Close()
			if up == nil {
				_, _ = io.Copy(s, c)
				return
			}
			for {
				f, err := wire.ReadFrame(c)
				if err != nil {
					return
				}
				up(f)
				if wire.WriteFrame(s, f) != nil {
					return
				}
			}
		}()
		go func() {
			defer c.Close()
			defer s.Close()
			for {
				f, err := wire.ReadFrame(s)
				if err != nil {
					return
				}
				act := forward
				if hook != nil {
					act = hook(f)
				}
				if act != dropAndCut && wire.WriteFrame(c, f) != nil {
					return
				}
				if act != forward {
					return
				}
			}
		}()
	}
}

func TestReconnectMidBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	args := genArgs(3000, 6)
	e.feed(append([]string{genBin}, args...)...)
	p := newFramedProxy(t, e.addr, nil)
	starts := filepath.Join(t.TempDir(), "starts")
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff,
		Command: counted(starts, "sleep 0.5; exec tr a-z A-Z")})
	require.Eventually(t, func() bool { return lines(t, starts) == 1 }, waitFor, 2*time.Millisecond)
	p.cut()
	r.requireExit(0)
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2), "reconnected")
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 3, lines(t, starts), "the process was not restarted")
	require.Equal(t, 3, e.committed())
	require.Empty(t, e.failures())
}

func TestCommittedLostThenDrop(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	args := genArgs(3000, 7)
	e.feed(append([]string{genBin}, args...)...)
	var cuts atomic.Int32
	p := newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		if f.Type == wire.TCommitted && cuts.Add(1) == 1 {
			return dropAndCut
		}
		return forward
	})
	starts := filepath.Join(t.TempDir(), "starts")
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff,
		Command: counted(starts, "exec tr a-z A-Z")})
	r.requireExit(0)
	require.GreaterOrEqual(t, cuts.Load(), int32(1))
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2))
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 3, lines(t, starts), "the committed batch is not run again")
}

// runReplicaBinary starts the shim binary as slot's attempt of the parallel
// node, with RUNNEL_DRAIN_SECONDS drain when not empty.
func (e *env) runReplicaBinary(slot, attempt int, drain string, command ...string) *binShim {
	e.t.Helper()
	var extra []string
	if drain != "" {
		extra = append(extra, names.EnvDrainSeconds+"="+drain)
	}
	return runBinaryAt(e.t, e.addr, extra, parTok(slot, attempt), command...)
}

// requireStoppedOnLastBatch checks the exit of a shim stopped while it
// finished the node's last batch. The coordinator may answer the node's
// FINISH before that batch's COMMITTED (both follow the stored commit, by
// different paths); the shim then finds the node finished and exits 0
// instead of ExitTerminated. Either way the batch committed and nothing
// was abandoned, which the caller's other assertions check.
func requireStoppedOnLastBatch(t *testing.T, b *binShim) {
	t.Helper()
	require.Contains(t, []int{ExitTerminated, 0}, b.exitWithin(t, waitFor))
}

func TestStopFinishesTheBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 10000, 0))
	e.feed("seq", "1", "100")
	dir := t.TempDir()
	started, sig, done := filepath.Join(dir, "started"), filepath.Join(dir, "sig"), filepath.Join(dir, "done")
	b := e.runReplicaBinary(0, 1, "10", sh(fmt.Sprintf("trap 'touch %s' TERM; touch %s; sleep 1; cat; touch %s", sig, started, done))...)
	waitFile(t, started)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	requireStoppedOnLastBatch(t, b)
	require.FileExists(t, done)
	require.NoFileExists(t, sig, "the process saw the signal")
	require.Equal(t, 1, e.committed())
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
}

func TestStopAbandonsALongBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(2, 10000, 0))
	e.feed("seq", "1", "100")
	started := filepath.Join(t.TempDir(), "started")
	b := e.runReplicaBinary(0, 1, "3", sh(fmt.Sprintf("touch %s; exec sleep 100", started))...)
	waitFile(t, started)
	at := time.Now()
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
	took := time.Since(at)
	// The batch is given the whole drain time, then the process its
	// stopGrace.
	require.GreaterOrEqual(t, took, 2900*time.Millisecond)
	require.Less(t, took, 4500*time.Millisecond)
	require.Zero(t, e.committed())
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
	require.Empty(t, e.failures(), "an abandoned batch is not a failure")
	// Another replica gets the batch once the lease's grace is over.
	e.runReplica(1, 1, "cat").requireExit(0)
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
}

// gateStore blocks the creation of commit markers until open is closed,
// signalling hit at the first.
type gateStore struct {
	objstore.Store
	hit  chan struct{}
	once *sync.Once
	open chan struct{}
}

func (s gateStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	if strings.Contains(key, "/commit/") {
		s.once.Do(func() { close(s.hit) })
		select {
		case <-s.open:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

func TestStopDuringCommit(t *testing.T) {
	g := gateStore{hit: make(chan struct{}), once: &sync.Once{}, open: make(chan struct{})}
	e := newParEnv(t, parSpecs(1, 10000, 0), func(c *coord.Config) { g.Store = c.Store; c.Store = g })
	e.feed("seq", "1", "100")
	b := e.runReplicaBinary(0, 1, "", "cat")
	select {
	case <-g.hit:
	case <-time.After(waitFor):
		t.Fatal("no commit")
	}
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	time.Sleep(100 * time.Millisecond) // the shim takes the signal while the commit waits
	close(g.open)
	requireStoppedOnLastBatch(t, b)
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
	require.Equal(t, 1, e.committed())
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
}

func TestSecondSignalEndsTheWait(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 10000, 0))
	e.feed("seq", "1", "100")
	started := filepath.Join(t.TempDir(), "started")
	b := e.runReplicaBinary(0, 1, "30", sh(fmt.Sprintf("touch %s; exec sleep 100", started))...)
	waitFile(t, started)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	select {
	case <-b.done:
		t.Fatal("exited on the first signal while a batch runs")
	case <-time.After(300 * time.Millisecond):
	}
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitWithin(t, 2*time.Second))
	require.Nil(t, e.status(parNode).LastError, "a stop reports no error")
	require.Zero(t, e.committed())
}

func TestFinishExitsZero(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	e.feed("seq", "1", "100")
	e.runReplica(0, 1, "cat").requireExit(0)
	marker := filepath.Join(t.TempDir(), "started")
	e.runReplica(0, 2, "touch", marker).requireExit(0)
	require.NoFileExists(t, marker, "a process was started for a done node")
}

func TestRouterInBatchMode(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 2000, 0, "eu", "us", "error"))
	args := genArgs(6000, 8, "-line", "40")
	e.feed(append([]string{genBin}, args...)...)
	e.runReplica(0, 1, ctlBin, routeArg).requireExit(0)
	want := split(genOutput(t, args...))
	total := map[string]uint64{}
	st := e.parState()
	require.Len(t, st.Committed, 3)
	for start := range st.Committed {
		c, err := batch.LoadCommit(context.Background(), e.mem, e.parKey(), start)
		require.NoError(t, err)
		for port, o := range c.Ports {
			total[port] += o.Bytes
		}
	}
	for _, port := range []string{"eu", "us", "error"} {
		require.NotEmpty(t, want[port])
		requireSame(t, want[port], e.parOutput(port), port)
		require.Equal(t, uint64(len(want[port])), total[port], port)
	}
}

// TestBatchWithNoRecordCommitsEmptyWithoutAProcess: batch [100, 200) of a
// 251-byte record that begins at 0 has no record of its own (design §4): it
// commits empty output and no process is started for it, so the program's
// "END" (which it writes on empty input too) appears once per batch with a
// record. The batch after it runs normally.
func TestBatchWithNoRecordCommitsEmptyWithoutAProcess(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 100, 0))
	e.feed(sh(`head -c 250 /dev/zero | tr '\0' a; printf '\nb\n'`)...)
	starts := filepath.Join(t.TempDir(), "starts")
	e.runReplica(0, 1, counted(starts, "cat; echo END")...).requireExit(0)
	want := strings.Repeat("a", 250) + "\nEND\n" + "b\nEND\n"
	require.Equal(t, want, string(e.parOutput("output")))
	require.Equal(t, 2, lines(t, starts), "a process ran for the batch without a record")
	require.Equal(t, 3, e.committed())
}

// TestRecordLongerThanThreeBatches: a 451-byte record cut into batches of
// 100 leaves batches [100, 200), [200, 300) and [300, 400) without a record:
// they commit empty, without a process, and the output is what one process
// makes of the whole input.
func TestRecordLongerThanThreeBatches(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 100, 0))
	e.feed(sh(`head -c 450 /dev/zero | tr '\0' a; printf '\nb\n'`)...)
	starts := filepath.Join(t.TempDir(), "starts")
	e.runReplica(0, 1, counted(starts, "sed 's/^/>/'")...).requireExit(0)
	require.Equal(t, ">"+strings.Repeat("a", 450)+"\n>b\n", string(e.parOutput("output")))
	require.Equal(t, 2, lines(t, starts), "processes ran for batches without a record")
	require.Equal(t, 5, e.committed())
}

func TestWindowResetOnBatch(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1<<20, 0), func(c *coord.Config) { c.ProducerWindow = 64 << 10 })
	args := genArgs(1<<20+200<<10, 9)
	e.feed(append([]string{genBin}, args...)...)
	e.runReplica(0, 1, "tr", "a-z", "A-Z").requireExit(0)
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 2, e.committed())
}

func TestBackoffAfterFailure(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 150, 0))
	e.feed("seq", "1", "100") // 292 bytes: two batches
	counter := filepath.Join(t.TempDir(), "n")
	// Executions 1-7 fail (batch 0), 8 commits it, 9 fails (batch 1), 10
	// commits it.
	script := fmt.Sprintf(`n=$(cat %[1]s 2>/dev/null || echo 0); n=$((n+1)); echo $n > %[1]s; case $n in 8|10) exec cat;; esac; cat >/dev/null; exit 1`, counter)
	var (
		mu    sync.Mutex
		waits []time.Duration
	)
	after := func(d time.Duration) <-chan time.Time {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		c := make(chan time.Time, 1)
		c <- time.Now()
		return c
	}
	e.runWith(Options{Token: parTok(0, 1), Command: sh(script), after: after}).requireExit(0)
	require.Equal(t, seqOutput(1, 100), e.parOutput("output"))
	s := time.Second
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 30 * s, 30 * s, s}, waits)
}

// fakeReplicaCoord answers one shim's HELLO with ack and its first READY
// with reply, then reads until the shim goes.
func fakeReplicaCoord(t *testing.T, ack *wire.HelloAck, reply func(*wire.Ready) any) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				write := func(m any) bool {
					f, err := wire.Encode(m)
					return err == nil && wire.WriteFrame(c, f) == nil
				}
				if _, err := wire.ReadFrame(c); err != nil || !write(ack) {
					return
				}
				for {
					f, err := wire.ReadFrame(c)
					if err != nil {
						return
					}
					m, err := wire.Decode(f)
					if err != nil {
						return
					}
					if r, ok := m.(*wire.Ready); ok && reply != nil {
						if !write(reply(r)) {
							return
						}
						reply = nil
					}
				}
			}()
		}
	}()
	return l.Addr().String()
}

func parAck(process string) *wire.HelloAck {
	return &wire.HelloAck{HasInput: true, Parallel: &wire.ParallelAck{Process: process},
		Outputs: []wire.PortState{{Name: "output", ID: 1}}}
}

func TestBadBatchIsFatal(t *testing.T) {
	for name, b := range map[string]wire.Batch{
		"end not after start": {Start: 10, End: 10, Seq: 1, InputFrom: 9},
		"another seq":         {Start: 0, End: 100, Seq: 2, InputFrom: 0},
		"input from":          {Start: 100, End: 200, Seq: 1, InputFrom: 100},
		"durable":             {Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 5}},
		"unknown port":        {Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"nope": 0}},
	} {
		t.Run(name, func(t *testing.T) {
			addr := fakeReplicaCoord(t, parAck(names.ProcessBatch), func(r *wire.Ready) any {
				require.Equal(t, uint64(1), r.Seq)
				require.Nil(t, r.Held)
				return &b
			})
			marker := filepath.Join(t.TempDir(), "started")
			r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: []string{"touch", marker}, after: fastBackoff})
			r.requireExit(ExitFatal)
			require.Contains(t, r.stderr.String(), fmt.Sprintf("BATCH %d", b.Seq), "the bad BATCH is the cause")
			require.NoFileExists(t, marker)
		})
	}
}

func TestParseDrainSeconds(t *testing.T) {
	for v, want := range map[string]int{"": DefaultDrainSeconds, "0": 0, "2": 2, "3600": 3600} {
		got, err := ParseDrainSeconds(v)
		require.NoError(t, err, v)
		require.Equal(t, want, got, v)
	}
	for _, v := range []string{"-1", "3601", "x", "1.5"} {
		_, err := ParseDrainSeconds(v)
		require.Error(t, err, v)
	}
}

// Rulings 3 and 7: a batch's process gets no state file, and its
// checkpoint and batch messages are ignored with one log line each.
func TestBatchProcessIgnoresCheckpointsAndHasNoStateFile(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 10000, 0))
	e.feed("seq", "1", "10")
	ck := control("checkpoint", `,"out":{"bytes":0}`)
	bt := control("batch", `,"in":{"lines":1},"out":{"bytes":0}`)
	script := fmt.Sprintf(`echo '%[1]s' >&2; echo '%[1]s' >&2; echo '%[2]s' >&2; echo '%[2]s' >&2; echo "state=${%[3]s:-none}"; cat >/dev/null`, ck, bt, EnvStateFile)
	r := e.runReplica(0, 1, sh(script)...)
	r.requireExit(0)
	require.Equal(t, "state=none\n", string(e.parOutput("output")))
	require.Equal(t, 1, strings.Count(r.stderr.String(), "ignoring checkpoint control messages"))
	require.Equal(t, 1, strings.Count(r.stderr.String(), "ignoring batch control messages"))
	require.Empty(t, e.failures())
}

func TestParseBatchControl(t *testing.T) {
	c, ok, err := ParseLine([]byte(control("batch", `,"in":{"lines":300},"out":{"bytes":51234}`)))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, KindBatch, c.Kind)
	require.Equal(t, uint64(300), *c.In.Lines)
	require.Equal(t, uint64(51234), *c.Out.Bytes)
	for _, rest := range []string{`,"out":{"bytes":1}`, `,"in":{"lines":1}`, `,"in":{"lines":1},"out":{}`} {
		_, ok, err := ParseLine([]byte(control("batch", rest)))
		require.True(t, ok)
		require.ErrorIs(t, err, ErrBadControl, rest)
	}
}

// fakeConn is one shim connection to a scripted fake coordinator.
type fakeConn struct {
	t *testing.T
	c net.Conn
}

// fakeCoord accepts shim connections and hands each to the test.
func fakeCoord(t *testing.T) (string, <-chan *fakeConn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ch := make(chan *fakeConn, 4)
	var mu sync.Mutex
	var conns []net.Conn
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			ch <- &fakeConn{t: t, c: c}
		}
	}()
	return l.Addr().String(), ch
}

func nextConn(t *testing.T, ch <-chan *fakeConn) *fakeConn {
	t.Helper()
	select {
	case c := <-ch:
		return c
	case <-time.After(waitFor):
		t.Fatal("no connection")
		return nil
	}
}

func (f *fakeConn) write(m any) {
	f.t.Helper()
	fr, err := wire.Encode(m)
	require.NoError(f.t, err)
	require.NoError(f.t, wire.WriteFrame(f.c, fr))
}

func (f *fakeConn) read() any {
	f.t.Helper()
	require.NoError(f.t, f.c.SetReadDeadline(time.Now().Add(waitFor)))
	fr, err := wire.ReadFrame(f.c)
	require.NoError(f.t, err)
	m, err := wire.Decode(fr)
	require.NoError(f.t, err)
	return m
}

// await reads past every other frame to one of type T.
func await[T any](f *fakeConn) *T {
	f.t.Helper()
	for {
		if v, ok := f.read().(*T); ok {
			return v
		}
	}
}

// helloBatch answers the HELLO of a batch-mode replica with one port.
func (f *fakeConn) helloBatch() {
	f.t.Helper()
	await[wire.Hello](f)
	f.write(parAck(names.ProcessBatch))
}

// TestRetryableErrorBacksOff: a replica answered with a retryable ERROR
// after its HELLO_ACK (here ERROR{store} to its READY, as when the
// coordinator's part listing fails) waits before every redial, 100 ms
// doubling, instead of reconnecting at once; a BATCH resets the wait.
// The waits go through the injected redialAfter, which returns at once.
func TestRetryableErrorBacksOff(t *testing.T) {
	addr, conns := fakeCoord(t)
	var (
		mu    sync.Mutex
		waits []time.Duration
	)
	redialAfter := func(d time.Duration) <-chan time.Time {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		c := make(chan time.Time, 1)
		c <- time.Now()
		return c
	}
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: []string{"cat"}, after: fastBackoff, redialAfter: redialAfter, ReconnectMax: 5 * time.Second})
	storeErr := &wire.ErrorMsg{Kind: wire.KindStore, Message: "listing parts: unavailable"}
	for range 4 {
		f := nextConn(t, conns)
		f.helloBatch()
		require.Equal(t, uint64(1), await[wire.Ready](f).Seq)
		f.write(storeErr)
	}
	f := nextConn(t, conns)
	f.helloBatch()
	require.Equal(t, uint64(1), await[wire.Ready](f).Seq)
	f.write(&wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0})
	f.write(storeErr)
	f = nextConn(t, conns)
	f.helloBatch()
	require.NotNil(t, await[wire.Ready](f).Held)
	f.write(&wire.Finish{})
	_ = f.c.Close()
	r.requireExit(0)
	ms := time.Millisecond
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []time.Duration{100 * ms, 200 * ms, 400 * ms, 800 * ms, 100 * ms}, waits)
}

// TestDropWhileAsking: a DROP for the Seq the shim asks with, while it holds
// nothing, ends the asking: it asks again with the next Seq.
func TestDropWhileAsking(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: []string{"cat"}, after: fastBackoff})
	f := nextConn(t, conns)
	f.helloBatch()
	require.Equal(t, uint64(1), await[wire.Ready](f).Seq)
	f.write(&wire.Drop{Seq: 7}) // not the Seq asked: ignored
	f.write(&wire.Drop{Seq: 1})
	rd := await[wire.Ready](f)
	require.Equal(t, uint64(2), rd.Seq)
	require.Nil(t, rd.Held)
	f.write(&wire.Batch{Start: 0, End: 4, Seq: 2, InputFrom: 0, Durable: map[string]uint64{"output": 0}})
	f.write(&wire.Window{Port: 1, Limit: 1 << 20})
	f.write(&wire.Data{Port: wire.InputPort, Offset: 0, Bytes: []byte("abc\n")})
	f.write(&wire.EOS{Port: wire.InputPort, Bytes: 4})
	c := await[wire.Commit](f)
	require.Equal(t, wire.Commit{Seq: 2, Ports: map[string]uint64{"output": 4}}, *c)
	f.write(&wire.Committed{Seq: 2, Won: true})
	require.Equal(t, uint64(3), await[wire.Ready](f).Seq)
	f.write(&wire.Finish{})
	r.requireExit(0)
}

// TestBadHeldBatchIsFatal: a BATCH in answer to READY{Held} that does not
// match the batch held is a protocol failure naming the reason.
func TestBadHeldBatchIsFatal(t *testing.T) {
	for name, c := range map[string]struct {
		bad  func(h wire.Held) wire.Batch
		want string
	}{
		"durable beyond sent": {func(h wire.Held) wire.Batch {
			return wire.Batch{Start: h.Start, End: h.End, Seq: h.Seq, InputFrom: h.InputReceived, Durable: map[string]uint64{"output": h.Sent["output"] + 1}}
		}, "are durable"},
		"another seq": {func(h wire.Held) wire.Batch {
			return wire.Batch{Start: h.Start, End: h.End, Seq: h.Seq + 1, InputFrom: h.InputReceived}
		}, "answers HELD"},
		"input from": {func(h wire.Held) wire.Batch {
			return wire.Batch{Start: h.Start, End: h.End, Seq: h.Seq, InputFrom: h.InputReceived - 1}
		}, "sends input from"},
		"another range": {func(h wire.Held) wire.Batch {
			return wire.Batch{Start: h.Start, End: h.End + 1, Seq: h.Seq, InputFrom: h.InputReceived}
		}, "answers HELD"},
	} {
		t.Run(name, func(t *testing.T) {
			addr, conns := fakeCoord(t)
			r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: []string{"cat"}, after: fastBackoff})
			f := nextConn(t, conns)
			f.helloBatch()
			await[wire.Ready](f)
			f.write(&wire.Batch{Start: 0, End: 100, Seq: 1, InputFrom: 0, Durable: map[string]uint64{"output": 0}})
			f.write(&wire.Window{Port: 1, Limit: 1 << 20})
			f.write(&wire.Data{Port: wire.InputPort, Offset: 0, Bytes: []byte("abc\n")})
			require.Equal(t, []byte("abc\n"), await[wire.Data](f).Bytes)
			_ = f.c.Close()
			f = nextConn(t, conns)
			f.helloBatch()
			rd := await[wire.Ready](f)
			require.NotNil(t, rd.Held)
			require.Equal(t, wire.Held{Start: 0, End: 100, Seq: 1, InputReceived: 4, Sent: map[string]uint64{"output": 4}}, *rd.Held)
			b := c.bad(*rd.Held)
			f.write(&b)
			require.Equal(t, wire.KindProtocol, await[wire.ErrorMsg](f).Kind)
			_ = f.c.Close()
			r.requireExit(ExitFatal)
			require.Contains(t, r.stderr.String(), c.want)
		})
	}
}

// TestLostBatchThenLeaseGone: the BATCH is lost with the connection, and
// the shim reconnects only after the lease's grace: its repeated READY is
// answered DROP, it asks with the next Seq, and every record is output once.
func TestLostBatchThenLeaseGone(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0))
	args := genArgs(3000, 10)
	e.feed(append([]string{genBin}, args...)...)
	var lost atomic.Int32
	var p *framedProxy
	p = newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		if f.Type == wire.TBatch && lost.Add(1) == 1 {
			p.refuseFor(800 * time.Millisecond) // well past the 300 ms grace
			return dropAndCut
		}
		return forward
	})
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff, Command: []string{"tr", "a-z", "A-Z"}})
	r.requireExit(0)
	require.GreaterOrEqual(t, lost.Load(), int32(1))
	require.Contains(t, r.stderr.String(), "dropped")
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 3, e.committed())
}

// TestReconnectMidInput: the connection is cut while a batch's input is
// still being delivered, in many small DATA frames with records spanning
// them and the batch's cut falling inside a record, and while the process
// has not read what was delivered: the output has every record once.
func TestReconnectMidInput(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 300<<10, 0))
	args := genArgs(900<<10, 11, "-line", "301")
	e.feed(append([]string{genBin}, args...)...)
	var batches, inputs atomic.Int32
	p := newFramedProxy(t, e.addr, func(f wire.Frame) frameAction {
		switch {
		case f.Type == wire.TBatch:
			batches.Add(1)
		case f.Type == wire.TData && batches.Load() == 2 && f.Payload[0] == wire.InputPort && inputs.Add(1) == 3:
			// After the third input DATA of the second batch: the
			// process has not read yet, the pipe is full, and delivered
			// input waits in the shim's queue.
			return forwardAndCut
		}
		return forward
	})
	r := e.runWith(Options{CoordinatorAddr: p.addr(), Token: parTok(0, 1), after: fastBackoff, StdinBuffer: 200 << 10,
		Command: sh("sleep 0.3; exec tr a-z A-Z")})
	r.requireExit(0)
	require.GreaterOrEqual(t, inputs.Load(), int32(3), "cut mid-input")
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2), "reconnected")
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.parOutput("output"), "output")
	require.Equal(t, 3, e.committed())
	require.Empty(t, e.failures())
}

// TestStopWithoutBatchIsQuiet: a replica told to stop while it holds no
// batch exits 91 without reporting an error.
func TestStopWithoutBatchIsQuiet(t *testing.T) {
	e := newParEnv(t, parSpecs(1, 1000, 0)) // no input: the replica waits
	ready := make(chan struct{})
	var once sync.Once
	p := newFramedProxyUp(t, e.addr, nil, func(f wire.Frame) {
		if f.Type == wire.TReady {
			once.Do(func() { close(ready) })
		}
	})
	b := runBinaryAt(t, p.addr(), nil, parTok(0, 1), "cat")
	select {
	case <-ready: // the replica loop runs
	case <-time.After(waitFor):
		t.Fatal("no READY")
	}
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitWithin(t, waitFor))
	require.Nil(t, e.status(parNode).LastError)
}

// TestBatchCreditStopsAtTheBatch: a batch's input is credited up to its end
// plus batchSlack, not a whole stdin buffer past its start; while the
// record straddling the end is unfinished the credit grows (doubling what
// arrived past the end), and once the splitter has the record's end no
// more is credited. The straddling record, longer than the slack, reaches
// the process whole.
func TestBatchCreditStopsAtTheBatch(t *testing.T) {
	const start, end = 1000, 2000
	record := append(bytes.Repeat([]byte{'x'}, 100<<10), '\n') // begins at start
	input := append([]byte{'\n'}, record...)                   // from start-1
	input = append(input, "next record\n"...)
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "x#1", Command: []string{"cat"}, after: fastBackoff})
	f := nextConn(t, conns)
	f.helloBatch()
	await[wire.Ready](f)
	f.write(&wire.Batch{Start: start, End: end, Seq: 1, InputFrom: start - 1, Durable: map[string]uint64{"output": 0}})
	f.write(&wire.Window{Port: 1, Limit: 1 << 20})
	var windows []uint64
	sent := uint64(start - 1)
	var out []byte
	for len(out) < len(record) {
		switch m := f.read().(type) {
		case *wire.Window:
			require.Equal(t, wire.InputPort, m.Port)
			windows = append(windows, m.Limit)
			if lim := min(m.Limit, start-1+uint64(len(input))); lim > sent {
				f.write(&wire.Data{Port: wire.InputPort, Offset: sent, Bytes: input[sent-(start-1) : lim-(start-1)]})
				sent = lim
			}
		case *wire.Data:
			out = append(out, m.Bytes...)
		}
	}
	require.Equal(t, record, out)
	recordEnd := uint64(start + len(record))
	want := []uint64{end + batchSlack}
	for w := want[0]; w < recordEnd; {
		w = end + 2*(w-end)
		want = append(want, w)
	}
	require.Equal(t, want, windows, "credit past the end doubles until the record's end arrives")
	require.Less(t, sent, recordEnd+uint64(len(record)), "input stops near the record's end, not a stdin buffer past the start")
	c := await[wire.Commit](f)
	require.Equal(t, uint64(len(record)), c.Ports["output"])
	f.write(&wire.Committed{Seq: 1, Won: true})
	await[wire.Ready](f)
	f.write(&wire.Finish{})
	r.requireExit(0)
}
