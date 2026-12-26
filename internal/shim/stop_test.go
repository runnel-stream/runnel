package shim

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// These tests run the shim binary as a subprocess (runBinary) and deliver
// the stop signal to that process only, as the kubelet does to a pod's
// container: in-process, a signal would reach every shim of the test.

// seqOutput is the output of `seq from to`.
func seqOutput(from, to int) []byte {
	var b strings.Builder
	for i := from; i <= to; i++ {
		b.WriteString(strconv.Itoa(i))
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// waitFile waits for path to exist.
func waitFile(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool { _, err := os.Stat(path); return err == nil }, waitFor, 5*time.Millisecond, "waiting for %s", path)
}

// exitWithin returns b's exit code, failing unless it exits within d.
func (b *binShim) exitWithin(t *testing.T, d time.Duration) int {
	t.Helper()
	select {
	case err := <-b.done:
		b.done <- err
	case <-time.After(d):
		t.Fatalf("shim binary did not exit within %v", d)
	}
	return b.exitCode(t)
}

// killPIDFile SIGKILLs the process whose ID is in path, if any, at cleanup.
func killPIDFile(t *testing.T, path string) {
	t.Cleanup(func() {
		if b, err := os.ReadFile(path); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
}

// R12: a shim told to stop never ends its streams, even when its process
// then exits 0. What the process wrote is drained; the next attempt
// completes the stream.
func TestStopSignalThenCleanExitIsNotAnEnd(t *testing.T) {
	const lines, total = 20000, 40000
	n := uint64(len(seqOutput(1, lines)))
	ck := control("checkpoint", fmt.Sprintf(`,"out":{"lines":%d},"state":{"next":%d}`, lines, lines+1))
	for _, mode := range []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", mode, "output")})
			ready := filepath.Join(t.TempDir(), "ready")
			script := fmt.Sprintf("trap 'exit 0' TERM; seq 1 %d; ", lines)
			if mode == stream.ModeCheckpoint {
				script += fmt.Sprintf("echo '%s' >&2; ", ck)
			}
			script += fmt.Sprintf("touch %s; while :; do sleep 0.05 >/dev/null 2>&1; done", ready)
			b := e.runBinary("src", 1, sh(script)...)
			waitFile(t, ready)
			require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
			require.Equal(t, ExitTerminated, b.exitCode(t))

			st := e.status("src")
			require.False(t, st.Done)
			require.False(t, e.sealed("src", "output"))
			require.NotNil(t, st.LastError)
			require.Equal(t, wire.KindExit, st.LastError.Kind)
			require.Contains(t, st.LastError.Message, "SIGTERM")
			switch mode {
			case stream.ModeReplay:
				require.Equal(t, n, st.Ports[0].Durable, "drained")
			case stream.ModeCheckpoint:
				require.Equal(t, n, st.Ports[0].Released, "the checkpoint was forwarded")
			case stream.ModeAtomic:
				require.Zero(t, st.Ports[0].Released)
			}

			second := fmt.Sprintf("seq 1 %d", total)
			if mode == stream.ModeCheckpoint {
				second = fmt.Sprintf(`next=$(tr -dc 0-9 < "$%s"); seq "$next" %d`, EnvStateFile, total)
			}
			e.run("src", 2, sh(second)...).requireExit(0)
			requireSame(t, seqOutput(1, total), e.content("src", "output"), "stream")
			require.True(t, e.sealed("src", "output"))
			e.eventually(func() bool { return e.status("src").Done }, "the node is done")
		})
	}
}

// R12: a second stop signal while the shim waits after the first ends it
// at once.
func TestSecondSignalEndsDrain(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	ready := filepath.Join(t.TempDir(), "ready")
	b := e.runBinary("src", 1, sh(fmt.Sprintf("trap '' TERM; printf hello; touch %s; exec sleep 30", ready))...)
	waitFile(t, ready)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	time.Sleep(300 * time.Millisecond)
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitWithin(t, time.Second))
	st := e.status("src")
	require.False(t, st.Done)
	require.False(t, e.sealed("src", "output"))
	require.NotNil(t, st.LastError)
	require.Contains(t, st.LastError.Message, "SIGTERM")
}

// R12: a stop signal while a failed process is drained ends the drain at
// once; the exit code stays the process's.
func TestSignalDuringFailedDrain(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	pidFile := filepath.Join(t.TempDir(), "pid")
	killPIDFile(t, pidFile)
	b := e.runBinary("src", 1, sh(fmt.Sprintf("printf hello; sleep 30 & echo $! > %s; exit 3", pidFile))...)
	waitFile(t, pidFile)
	time.Sleep(300 * time.Millisecond) // the process has exited; the drain waits for the grandchild
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, 3, b.exitWithin(t, time.Second))
	le := e.status("src").LastError
	require.NotNil(t, le)
	require.Equal(t, 3, le.ExitCode)
}

// The shim's codes 86-91 are its own verdicts: a process exiting with one
// of them makes the shim exit 1, and the real code is reported. Other codes
// pass through.
func TestReservedChildExitCodes(t *testing.T) {
	for _, code := range []int{ExitTerminated, ExitFatal, ExitNonDeterministic, 3} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
			want := code
			if code >= ExitNonDeterministic && code <= ExitTerminated {
				want = 1
			}
			r := e.run("src", 1, sh("exit "+strconv.Itoa(code))...)
			r.requireExit(want)
			require.Contains(t, r.stderr.String(), "exit status "+strconv.Itoa(code))
			le := e.status("src").LastError
			require.NotNil(t, le)
			require.Equal(t, wire.KindExit, le.Kind)
			require.Contains(t, le.Message, strconv.Itoa(code))

			b := e.runBinary("src", 2, sh("exit "+strconv.Itoa(code))...)
			require.Equal(t, want, b.exitCode(t), "the binary")
		})
	}
}
