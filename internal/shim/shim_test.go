package shim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const (
	replay     = stream.ModeReplay
	checkpoint = stream.ModeCheckpoint
)

func extractor(id string, mode stream.Mode, outputs ...string) coord.NodeSpec {
	return coord.NodeSpec{ID: id, Mode: mode, Outputs: outputs}
}

func reader(id string, mode stream.Mode, from string, outputs ...string) coord.NodeSpec {
	return coord.NodeSpec{ID: id, Mode: mode, Outputs: outputs, Input: &coord.EdgeRef{Node: from, Port: "output"}}
}

func slow(d time.Duration) func(*coord.Config) {
	return func(c *coord.Config) { c.Store = slowStore{c.Store, d} }
}

// control returns a control line of kind with the JSON members rest.
func control(kind, rest string) string {
	return fmt.Sprintf(`{"%s":"%s"%s}`, names.ControlKey, kind, rest)
}

// requireSame compares large byte slices without dumping them.
func requireSame(t *testing.T, want, got []byte, what string) {
	t.Helper()
	if bytes.Equal(want, got) {
		return
	}
	i := 0
	for i < len(want) && i < len(got) && want[i] == got[i] {
		i++
	}
	t.Fatalf("%s: got %d bytes, want %d; first difference at %d", what, len(got), len(want), i)
}

func genArgs(n int, seed int, extra ...string) []string {
	return append([]string{"-bytes", strconv.Itoa(n), "-seed", strconv.Itoa(seed)}, extra...)
}

func TestShimExtractorToStream(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	args := genArgs(3<<20, 7)
	r := e.run("src", 1, append([]string{genBin}, args...)...)
	r.requireExit(0)
	require.True(t, e.sealed("src", "output"))
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
	e.eventually(func() bool { return e.status("src").Done }, "done")
}

func TestShimTransformerPipe(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("up", replay, "src", "output"),
		reader("sink", replay, "up", "output"),
	})
	args := genArgs(2<<20, 8)
	src := e.run("src", 1, append([]string{genBin}, args...)...)
	up := e.run("up", 1, "tr", "a-z", "A-Z")
	sink := e.run("sink", 1, "cat")
	src.requireExit(0)
	up.requireExit(0)
	sink.requireExit(0)
	requireSame(t, bytes.ToUpper(genOutput(t, args...)), e.content("sink", "output"), "final stream")
	require.True(t, e.sealed("sink", "output"))
	for _, n := range []string{"src", "up", "sink"} {
		e.eventually(func() bool { return e.status(n).Done }, n+" done")
	}
}

// killAt kills r once node's first port is durable to at least n bytes and
// checks that the node had not finished yet.
func (e *env) killAt(r *shimRun, node string, n uint64, total int) {
	e.t.Helper()
	e.eventually(func() bool {
		st := e.status(node)
		return len(st.Ports) > 0 && st.Ports[0].Durable >= n
	}, "durable")
	r.kill()
	require.Less(e.t, e.status(node).Ports[0].Durable, uint64(total), "the node finished before it was killed")
}

func TestShimReplaySuppresses(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	cmd := append([]string{genBin}, genArgs(total, 9)...)
	e.killAt(e.run("src", 1, cmd...), "src", 1<<20, total)
	require.GreaterOrEqual(t, e.status("src").Ports[0].Released, uint64(1<<20))

	r := e.run("src", 2, cmd...)
	r.requireExit(0)
	requireSame(t, genOutput(t, genArgs(total, 9)...), e.content("src", "output"), "stream")
	require.True(t, e.sealed("src", "output"))
}

func TestShimNonDeterministicExit86(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	cmd := append([]string{genBin}, genArgs(total, 0)...)
	e.killAt(e.run("src", 1, cmd...), "src", 256<<10, total)

	e.run("src", 2, cmd...).requireExit(ExitNonDeterministic)
	e.eventually(func() bool {
		le := e.status("src").LastError
		return le != nil && le.Kind == wire.KindNonDeterministic
	}, "nondeterministic recorded")
}

// split routes the lines of data by first byte as `ctl route=a-h:eu,i-p:us,q-z:error`.
func split(data []byte) map[string][]byte {
	out := map[string][]byte{}
	for _, line := range bytes.SplitAfter(data, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		port := "error"
		switch {
		case line[0] <= 'h':
			port = "eu"
		case line[0] <= 'p':
			port = "us"
		}
		out[port] = append(out[port], line...)
	}
	return out
}

const routeArg = "route=a-h:eu,i-p:us,q-z:error"

func TestShimRoutesPerRecord(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("router", replay, "src", "eu", "us", "error"),
	})
	args := genArgs(200_000, 3, "-line", "40")
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
	e.run("router", 1, ctlBin, routeArg).requireExit(0)
	want := split(genOutput(t, args...))
	for _, port := range []string{"eu", "us", "error"} {
		require.NotEmpty(t, want[port])
		requireSame(t, want[port], e.content("router", port), port)
		require.True(t, e.sealed("router", port))
	}
}

// Attempt 2 of a checkpointing node resumes from the stored checkpoint:
// input from its in offset, state in the state file, output from its out
// offset, and counts relative to the new process.
func TestShimCheckpointResume(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("ck", checkpoint, "src", "output"),
	})
	const lines, lineLen = 1000, 64
	args := genArgs(lines*lineLen, 4)
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)

	r := e.run("ck", 1, ctlBin, "ckpt-every=100", "sleep-per-line=3ms")
	e.eventually(func() bool {
		st := e.status("ck")
		return len(st.Ports) > 0 && st.Ports[0].Released >= 200*lineLen
	}, "released 200 lines")
	r.kill()
	ck := e.latestCheckpoint("ck")
	require.NotNil(t, ck)
	n := ck.In / lineLen
	require.True(t, n >= 200 && n < lines && n%100 == 0, "checkpoint at line %d", n)
	require.Equal(t, map[string]uint64{"output": n * lineLen}, ck.Out)
	require.JSONEq(t, fmt.Sprintf(`{"lines":%d}`, n), string(ck.State))

	dump := filepath.Join(t.TempDir(), "dump")
	e.run("ck", 2, sh(fmt.Sprintf(`cat "$%s" > %s; exec %s ckpt-every=100`, EnvStateFile, dump, ctlBin))...).requireExit(0)
	got, err := os.ReadFile(dump)
	require.NoError(t, err)
	require.JSONEq(t, string(ck.State), string(got))
	requireSame(t, genOutput(t, args...), e.content("ck", "output"), "stream")
	require.True(t, e.sealed("ck", "output"))
	final := e.latestCheckpoint("ck")
	require.Equal(t, uint64(lines*lineLen), final.In, "attempt 2's process-relative counts")
	require.JSONEq(t, fmt.Sprintf(`{"lines":%d}`, lines), string(final.State))
}

func TestShimStateFileWritten(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	stateFile := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, os.WriteFile(stateFile, []byte("stale"), 0o600))
	first := fmt.Sprintf(`test -e "$%s" && exit 9; printf hello; echo '%s' >&2; exec sleep 30`,
		EnvStateFile, control("checkpoint", `,"out":{"bytes":5},"state":{"k":1}`))
	r := e.runWith(Options{Token: token("src", 1), Command: sh(first), StateFile: stateFile})
	e.eventually(func() bool { return e.latestCheckpoint("src") != nil }, "checkpoint stored")
	r.kill()

	second := fmt.Sprintf(`test "$%s" = %s || exit 8; cat "$%[1]s"`, EnvStateFile, stateFile)
	e.runWith(Options{Token: token("src", 2), Command: sh(second), StateFile: stateFile}).requireExit(0)
	require.Equal(t, `hello{"k":1}`, string(e.content("src", "output")))
}

func TestShimSurvivesCoordinatorRestart(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	rec := t.TempDir()
	r := e.run("src", 1, append([]string{genBin, "-record-dir", rec}, genArgs(total, 10)...)...)
	e.eventually(func() bool {
		st := e.status("src")
		return len(st.Ports) > 0 && st.Ports[0].Durable >= 512<<10
	}, "durable")
	require.Less(t, e.status("src").Ports[0].Durable, uint64(total), "finished before the restart")
	e.restart()
	r.requireExit(0)
	requireSame(t, genOutput(t, genArgs(total, 10)...), e.content("src", "output"), "stream")
	runs, err := os.ReadDir(rec)
	require.NoError(t, err)
	require.Len(t, runs, 1, "the child was restarted")
	e.eventually(func() bool { return e.status("src").Done }, "done")
}

func TestShimChildFailureExitCode(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("c", replay, "src", "output")})
	e.run("src", 1, append([]string{genBin}, genArgs(20_000, 5, "-line", "20")...)...).requireExit(0)
	e.run("c", 1, ctlBin, "exit-after=10:3").requireExit(3)
	e.eventually(func() bool {
		le := e.status("c").LastError
		return le != nil && le.Kind == wire.KindExit && le.ExitCode == 3
	}, "ERROR{exit, 3} recorded")
}

// TestShimUnstartableCommandIsFatal: a command that cannot be started is a
// permanent failure: the coordinator gets ERROR{exit, 127} and the shim
// exits ExitFatal, so the operator does not restart it.
func TestShimUnstartableCommandIsFatal(t *testing.T) {
	notExec := filepath.Join(t.TempDir(), "not-executable")
	require.NoError(t, os.WriteFile(notExec, []byte("#!/bin/sh\n"), 0o600))
	for i, cmd := range [][]string{{"/nonexistent/no-such-command"}, {notExec}} {
		node := fmt.Sprintf("src%d", i)
		e := newEnv(t, []coord.NodeSpec{extractor(node, replay, "output")})
		e.run(node, 1, cmd...).requireExit(ExitFatal)
		e.eventually(func() bool {
			le := e.status(node).LastError
			return le != nil && le.Kind == wire.KindExit && le.ExitCode == 127
		}, "ERROR{exit, 127} recorded")
	}
}

func TestShimEarlyExitConsumer(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("head", replay, "src", "output")},
		func(c *coord.Config) { c.DefaultLagLimit = 1 << 20 })
	args := genArgs(10<<20, 6)
	src := e.run("src", 1, append([]string{genBin}, args...)...)
	head := e.run("head", 1, "head", "-c", "100")
	head.requireExit(0)
	src.requireExit(0)
	require.Equal(t, genOutput(t, args...)[:100], e.content("head", "output"))
	e.eventually(func() bool { return e.status("head").Done && e.status("src").Done }, "done")
}

// sampleRSS records the largest RSS of pid until stop is closed.
func sampleRSS(t *testing.T, pid int, stop <-chan struct{}) (maxKiB func() int) {
	var peak atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
			if err == nil {
				if n, err := strconv.Atoi(string(bytes.TrimSpace(out))); err == nil && int64(n) > peak.Load() {
					peak.Store(int64(n))
				}
			}
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	return func() int { <-done; return int(peak.Load()) }
}

const rssLimitKiB = 64 << 10

func TestShimBackpressureBlocksChild(t *testing.T) {
	limit := uint64(1 << 20)
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		{ID: "sink", Mode: replay, Input: &coord.EdgeRef{Node: "src", Port: "output", LagLimit: &limit}},
	})
	sink := e.run("sink", 1, ctlBin, "ignore-stdin")
	src := e.runBinary("src", 1, append([]string{genBin}, genArgs(1<<30, 11)...)...)
	pid := src.cmd.Process.Pid
	e.eventually(func() bool { return e.status("src").Connected }, "connected")
	base := rssKiB(t, pid)
	stop := make(chan struct{})
	peak := sampleRSS(t, pid, stop)
	time.Sleep(4 * time.Second)
	before := e.status("src").Ports[0].Durable
	time.Sleep(time.Second)
	after := e.status("src").Ports[0].Durable
	close(stop)
	require.Equal(t, before, after, "gen not blocked")
	require.Less(t, after, uint64(8<<20), "durable far beyond lag limit and window")
	require.Less(t, peak()-base, rssLimitKiB, "shim RSS growth")
	sink.kill()
}

// contentHash returns the SHA-256 of a stream's stored bytes.
func (e *env) contentHash(node, port string) [32]byte {
	return sha256.Sum256(e.content(node, port))
}

func TestShimHugeLine(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, func(c *coord.Config) {
		c.Segment.SegmentBytes = 4 << 20
		c.ProducerWindow = 16 << 20
	})
	args := genArgs(100<<20, 12, "-line", "0")
	src := e.runBinary("src", 1, append([]string{genBin}, args...)...)
	stop := make(chan struct{})
	peak := sampleRSS(t, src.cmd.Process.Pid, stop)
	base := rssKiB(t, src.cmd.Process.Pid)
	require.Equal(t, 0, src.exitCode(t))
	close(stop)
	require.Less(t, peak()-base, rssLimitKiB, "shim RSS growth")

	h := sha256.New()
	cmd := exec.Command(genBin, args...)
	cmd.Stdout = h
	require.NoError(t, cmd.Run())
	require.Equal(t, [32]byte(h.Sum(nil)), e.contentHash("src", "output"))
	require.True(t, e.sealed("src", "output"))
}

// The failing exit codes come promptly: no wait outlives the process.
func requireExitWithin(t *testing.T, r *shimRun, code int, d time.Duration) {
	t.Helper()
	select {
	case got := <-r.done:
		r.done <- got
		require.Equal(t, code, got, "stderr:\n%s", r.stderr)
	case <-time.After(d):
		t.Fatalf("no exit within %v; stderr:\n%s", d, r.stderr)
	}
}

func requireLastError(e *env, node, kind string) {
	e.t.Helper()
	e.eventually(func() bool {
		le := e.status(node).LastError
		return le != nil && le.Kind == kind
	}, "ERROR{"+kind+"} recorded")
}

func TestShimBadCheckpointExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	r := e.run("src", 1, sh(fmt.Sprintf(`printf abc; echo '%s' >&2`, control("checkpoint", `,"out":{"bytes":1000}`)))...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}

func TestShimRouteUnknownPortExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	r := e.run("src", 1, sh(fmt.Sprintf(`echo x; echo '%s' >&2; exec sleep 30`, control("route", `,"port":"nope","lines":1`)))...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}

func TestShimCheckpointInReplayModeExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	r := e.run("src", 1, sh(fmt.Sprintf(`echo x; echo '%s' >&2; exec sleep 30`, control("checkpoint", `,"out":{"bytes":2}`)))...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}

// A checkpoint over stdout that is never fully claimed fails the node when
// the process exits, rather than waiting for a claim.
func TestShimCheckpointUnclaimedAtExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "a", "b")})
	script := fmt.Sprintf(`printf 'x\ny\n'; echo '%s' >&2; echo '%s' >&2`,
		control("route", `,"port":"a","lines":1`), control("checkpoint", `,"out":{"lines":2}`))
	r := e.run("src", 1, sh(script)...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}

func TestShimMalformedControlExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	r := e.run("src", 1, sh(fmt.Sprintf(`echo '%s' >&2; exec sleep 30`, control("route", "")))...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}

func TestShimAuthErrorExit89(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	marker := filepath.Join(t.TempDir(), "started")
	e.runWith(Options{Token: "garbage", Command: []string{"touch", marker}}).requireExit(ExitFatal)
	require.NoFileExists(t, marker)
}

func TestShimLogLinesReemitted(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	logLine := control("log", `,"msg":"hi"`)
	r := e.run("src", 1, sh(fmt.Sprintf(`echo plain >&2; echo '%s' >&2; echo out`, logLine))...)
	r.requireExit(0)
	require.Contains(t, r.stderr.String(), "plain\n"+logLine+"\n")
}

// Stderr lines over 1 MiB are split and taken as log text, even when they
// look like control messages.
func TestShimLongStderrLineIsLog(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	pad := maxStderrLine + maxStderrLine/2
	script := fmt.Sprintf(`{ printf '{"%s":"route","port":"nope","pad":"'; head -c %d /dev/zero | tr '\0' a; printf '"}\n'; } >&2; echo out`,
		names.ControlKey, pad)
	r := e.run("src", 1, sh(script)...)
	r.requireExit(0)
	var long []int
	for _, line := range bytes.Split([]byte(r.stderr.String()), []byte("\n")) {
		if len(line) > 1000 {
			long = append(long, len(line))
		}
	}
	require.Len(t, long, 2)
	require.Equal(t, maxStderrLine, long[0])
	require.Equal(t, "out\n", string(e.content("src", "output")))
}

// cutProxy forwards connections to target, but cuts the first one on which
// the shim sends an output EOS, without forwarding that EOS.
type cutProxy struct {
	l      net.Listener
	target string
	cut    atomic.Bool
	refuse atomic.Bool // set at the cut: new connections are closed at once
	eos    atomic.Int32
	cutCh  chan struct{}
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &cutProxy{l: l, target: target, cutCh: make(chan struct{})}
	t.Cleanup(func() { _ = l.Close() })
	go p.serve()
	return p
}

func (p *cutProxy) serve() {
	for {
		c, err := p.l.Accept()
		if err != nil {
			return
		}
		if p.refuse.Load() {
			_ = c.Close()
			continue
		}
		go p.forward(c)
	}
}

func (p *cutProxy) forward(c net.Conn) {
	defer c.Close()
	s, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer s.Close()
	go func() { _, _ = io.Copy(c, s); _ = c.Close() }()
	for {
		f, err := wire.ReadFrame(c)
		if err != nil {
			return
		}
		if f.Type == wire.TEOS && f.Payload[0] != wire.InputPort {
			p.eos.Add(1)
			if !p.cut.Swap(true) {
				p.refuse.Store(true)
				close(p.cutCh)
				return
			}
		}
		if wire.WriteFrame(s, f) != nil {
			return
		}
	}
}

// The shim exits only once its EOS is echoed: the coordinator is lost
// between the EOS and the seal, and the shim resends the EOS to a fresh one.
func TestShimEOSEchoAwaited(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newCutProxy(t, e.addr)
	args := genArgs(100_000, 13)
	r := e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...), CoordinatorAddr: p.l.Addr().String()})
	select {
	case <-p.cutCh:
	case <-time.After(waitFor):
		t.Fatal("no EOS")
	}
	// No reconnect reaches the old coordinator: the proxy refuses until the
	// fresh one runs.
	e.restart()
	select {
	case code := <-r.done:
		t.Fatalf("shim exited %d before its EOS was echoed", code)
	default:
	}
	p.refuse.Store(false)
	r.requireExit(0)
	require.GreaterOrEqual(t, p.eos.Load(), int32(2), "EOS resent")
	require.True(t, e.sealed("src", "output"))
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
	e.eventually(func() bool { return e.status("src").Done }, "done")
}

func TestShimLoaderWithoutOutputsDone(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("load", replay, "src")})
	e.run("src", 1, append([]string{genBin}, genArgs(1<<20, 14)...)...).requireExit(0)
	e.run("load", 1, sh("cat >/dev/null")...).requireExit(0)
	e.eventually(func() bool { return e.status("load").Done }, "loader done")
	require.Equal(t, uint64(1<<20), e.status("load").InputPosition)
}

// A checkpoint may name stdout the shim has not read yet: it waits for it.
func TestShimCheckpointOutArrivesLater(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	script := fmt.Sprintf(`echo '%s' >&2; sleep 0.3; echo hello`, control("checkpoint", `,"out":{"bytes":6},"state":{"a":1}`))
	e.run("src", 1, sh(script)...).requireExit(0)
	require.Equal(t, "hello\n", string(e.content("src", "output")))
	e.eventually(func() bool { return e.latestCheckpoint("src") != nil }, "checkpoint stored")
	ck := e.latestCheckpoint("src")
	require.Equal(t, map[string]uint64{"output": 6}, ck.Out)
	require.JSONEq(t, `{"a":1}`, string(ck.State))
}

func TestShimTokenFileReread(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	tokFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokFile, []byte(token("src", 1)+"@a\n"), 0o600))
	args := genArgs(3<<20, 15)
	r := e.runWith(Options{TokenFile: tokFile, Command: append([]string{genBin}, args...)})
	e.eventually(func() bool {
		st := e.status("src")
		return len(st.Ports) > 0 && st.Ports[0].Durable >= 256<<10
	}, "durable")
	require.Less(t, e.status("src").Ports[0].Durable, uint64(3<<20), "finished before the restart")
	require.NoError(t, os.WriteFile(tokFile, []byte(token("src", 1)+"@b\n"), 0o600))
	e.restart()
	r.requireExit(0)
	require.Contains(t, e.auth.tokens(), token("src", 1)+"@b")
	require.Equal(t, token("src", 1)+"@a", e.auth.tokens()[0])
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

func TestShimSIGTERMForwarded(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	started := filepath.Join(t.TempDir(), "started")
	b := e.runBinary("src", 1, sh(fmt.Sprintf("touch %s; exec sleep 30", started))...)
	// Only a signal after the child started is forwarded to it.
	e.eventually(func() bool { _, err := os.Stat(started); return err == nil }, "child started")
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	// The child died of it; the shim reports the stop (R12).
	require.Equal(t, ExitTerminated, b.exitCode(t))
	e.eventually(func() bool {
		le := e.status("src").LastError
		return le != nil && le.Kind == wire.KindExit && le.ExitCode == 128+int(syscall.SIGTERM) &&
			strings.Contains(le.Message, "SIGTERM")
	}, "ERROR{exit, 143} naming the signal recorded")
}

func TestShimReplayMultiPortSuppression(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("router", replay, "src", "eu", "us", "error"),
	})
	const lineLen = 40
	args := genArgs(2000*lineLen, 16, "-line", strconv.Itoa(lineLen))
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
	want := split(genOutput(t, args...))

	r := e.run("router", 1, ctlBin, routeArg, "sleep-per-line=1ms")
	e.eventually(func() bool {
		st := e.status("router")
		if len(st.Ports) != 3 {
			return false
		}
		for _, p := range st.Ports {
			if p.Released < 2*lineLen {
				return false
			}
		}
		return true
	}, "released on every port")
	r.kill()
	for i, p := range e.status("router").Ports {
		require.Less(t, p.Released, uint64(len(want[p.Name])), "port %d finished before the kill", i)
	}

	e.run("router", 2, ctlBin, routeArg).requireExit(0)
	for _, port := range []string{"eu", "us", "error"} {
		requireSame(t, want[port], e.content("router", port), port)
		require.True(t, e.sealed("router", port))
	}
}

// fakeCoordinator answers each HELLO with the next of replies and closes.
func fakeCoordinator(t *testing.T, replies ...any) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for i := 0; ; i++ {
			c, err := l.Accept()
			if err != nil {
				return
			}
			if _, err := wire.ReadFrame(c); err == nil && i < len(replies) {
				f, _ := wire.Encode(replies[i])
				_ = wire.WriteFrame(c, f)
			}
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}

// ERROR{not_owner} on HELLO is retried; REDIRECT is followed.
func TestShimRedirectAndNotOwnerRetried(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	fake := fakeCoordinator(t,
		&wire.ErrorMsg{Kind: wire.KindNotOwner, Message: "elsewhere"},
		&wire.Redirect{Addr: e.addr})
	args := genArgs(50_000, 17)
	e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...), CoordinatorAddr: fake,
		RedirectAllow: []string{"127.0.0.1"}}).requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

func TestShimProtocolErrorExit89(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	fake := fakeCoordinator(t, &wire.ErrorMsg{Kind: wire.KindProtocol, Message: "broken"})
	marker := filepath.Join(t.TempDir(), "started")
	e.runWith(Options{Token: token("src", 1), Command: []string{"touch", marker}, CoordinatorAddr: fake}).requireExit(ExitFatal)
	require.NoFileExists(t, marker)
}

// M2: an attempt older than the newest exits ExitSuperseded at HELLO,
// without starting its process or retrying.
func TestShimSupersededAtHelloExit90(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	e.run("src", 2, "echo", "x").requireExit(0)
	marker := filepath.Join(t.TempDir(), "started")
	e.run("src", 1, "touch", marker).requireExit(ExitSuperseded)
	require.NoFileExists(t, marker)
	require.Equal(t, 1, countTokens(e, token("src", 1)), "retried")
}

// M2: a live attempt superseded by a newer one exits ExitSuperseded and
// does not reconnect.
func TestShimSupersededLiveExit90(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	old := e.run("src", 1, "sleep", "30")
	e.eventually(func() bool { return e.status("src").Connected }, "attempt 1 connected")
	e.run("src", 2, "echo", "x").requireExit(0)
	requireExitWithin(t, old, ExitSuperseded, 10*time.Second)
	require.Equal(t, 1, countTokens(e, token("src", 1)), "reconnected")
}

// countTokens counts the HELLOs the coordinator authenticated with tok.
func countTokens(e *env, tok string) int {
	n := 0
	for _, s := range e.auth.tokens() {
		if s == tok {
			n++
		}
	}
	return n
}

func TestShimUnclaimedExit87(t *testing.T) {
	t.Run("multi-port without claims", func(t *testing.T) {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "a", "b")})
		r := e.run("src", 1, sh(fmt.Sprintf("head -c %d /dev/zero; exec sleep 30", MaxUnclaimed+1))...)
		requireExitWithin(t, r, ExitUnclaimed, 10*time.Second)
		requireLastError(e, "src", wire.KindUnclaimedOverflow)
	})
	t.Run("stdout without outputs", func(t *testing.T) {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("load", replay, "src")})
		e.run("src", 1, "echo", "x").requireExit(0)
		r := e.run("load", 1, sh("cat; exec sleep 30")...)
		requireExitWithin(t, r, ExitUnclaimed, 10*time.Second)
		requireLastError(e, "load", wire.KindUnclaimedOverflow)
	})
}

// M3: a checkpoint whose out lies beyond the stdout written, with no more
// stdout coming while the process lives, fails the node within the bound,
// telling that counts are relative to the process instance.
func TestShimCheckpointBeyondStdoutStalls(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	script := fmt.Sprintf(`echo one; echo '%s' >&2; exec sleep 30`, control("checkpoint", `,"out":{"lines":1000}`))
	began := time.Now()
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), stdoutStall: 300 * time.Millisecond})
	requireExitWithin(t, r, ExitBadControl, 5*time.Second)
	require.Less(t, time.Since(began), 3*time.Second)
	require.Contains(t, r.stderr.String(), "relative to the current process instance")
	requireLastError(e, "src", wire.KindBadControl)
}

// M3: a checkpoint whose stdout arrives a little after it, well inside the
// bound, is sent as usual.
func TestShimCheckpointStdoutSlightlyLate(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	script := fmt.Sprintf(`echo '%s' >&2; sleep 0.2; echo one; sleep 0.2`, control("checkpoint", `,"out":{"lines":1},"state":{"n":1}`))
	r := e.runWith(Options{Token: token("src", 1), Command: sh(script), stdoutStall: 2 * time.Second})
	r.requireExit(0)
	require.Equal(t, []byte("one\n"), e.content("src", "output"))
	ck := e.latestCheckpoint("src")
	require.NotNil(t, ck)
	require.Equal(t, uint64(4), ck.Out["output"])
}

// unavailableTopology answers every lookup as temporarily unavailable, as a
// coordinator does whose token reviews fail during an outage.
type unavailableTopology struct{}

func (unavailableTopology) Get(context.Context, string, string) (coord.RunTopology, error) {
	return coord.RunTopology{}, fmt.Errorf("outage: %w", coord.ErrUnavailable)
}

// TestShimConnectDeadline: a shim that never completes its first handshake
// exits ExitTerminated once the connect deadline passes, without starting
// its process, so the operator replaces the pod (with a fresh token)
// without counting a failure.
func TestShimConnectDeadline(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")},
		func(c *coord.Config) { c.Topology = unavailableTopology{} })
	marker := filepath.Join(t.TempDir(), "started")
	start := time.Now()
	r := e.runWith(Options{Token: token("src", 1), Command: []string{"/bin/sh", "-c", "touch " + marker},
		ConnectDeadline: 300 * time.Millisecond})
	r.requireExit(ExitTerminated)
	require.Less(t, time.Since(start), 5*time.Second)
	require.NoFileExists(t, marker, "the process was started")
	require.Contains(t, r.stderr.String(), "connect deadline")
}

// TestShimConnectDeadlineOnlyFirst: once connected, a shim never uses the
// connect deadline, however long the coordinator is away.
func TestShimConnectDeadlineOnlyFirst(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	const total = 3 << 20
	r := e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, genArgs(total, 11)...),
		ConnectDeadline: 100 * time.Millisecond})
	e.eventually(func() bool {
		st := e.status("src")
		return len(st.Ports) > 0 && st.Ports[0].Durable >= 512<<10
	}, "durable")
	e.stop()
	time.Sleep(500 * time.Millisecond)
	e.start(e.addr)
	r.requireExit(0)
	requireSame(t, genOutput(t, genArgs(total, 11)...), e.content("src", "output"), "stream")
}

func TestConnectDeadlineFromEnv(t *testing.T) {
	d, err := ParseConnectDeadline("")
	require.NoError(t, err)
	require.Equal(t, DefaultConnectDeadline, d)
	d, err = ParseConnectDeadline("90s")
	require.NoError(t, err)
	require.Equal(t, 90*time.Second, d)
	for _, bad := range []string{"x", "-1s", "0"} {
		_, err = ParseConnectDeadline(bad)
		require.Error(t, err, bad)
	}
}
