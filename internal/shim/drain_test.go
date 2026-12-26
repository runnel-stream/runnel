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
	"runnel.stream/runnel/internal/wire"
)

// R41: what a failed process wrote to stdout before it exited is read to
// EOF, forwarded and acknowledged durable before its ERROR{exit}.
func TestFailedProcessOutputIsDrained(t *testing.T) {
	const total = 4 << 20
	for i := range 20 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(time.Millisecond))
			args := genArgs(total, i+1)
			e.run("src", 1, sh(genBin+" "+strings.Join(args, " ")+"; exit 3")...).requireExit(3)
			require.Equal(t, uint64(total), e.status("src").Ports[0].Durable)
			requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
			le := e.status("src").LastError
			require.NotNil(t, le)
			require.Equal(t, wire.KindExit, le.Kind)
			require.Equal(t, 3, le.ExitCode)
			// A failed attempt never seals and never completes the node.
			require.False(t, e.sealed("src", "output"), "sealed by a failed attempt")
			require.False(t, e.status("src").Done, "done after a failed attempt")
		})
	}
}

// R41 in checkpoint mode: what a failed process wrote after its last
// checkpoint is drained and durable, but released only up to that
// checkpoint, so the next attempt replaces it.
func TestFailedCheckpointProcessDrainedNotReleased(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	script := fmt.Sprintf(`printf hello; echo '%s' >&2; sleep 0.2; printf ' world'; exit 3`,
		control("checkpoint", `,"out":{"bytes":5},"state":{"k":1}`))
	e.run("src", 1, sh(script)...).requireExit(3)
	st := e.status("src")
	require.Equal(t, uint64(11), st.Ports[0].Durable, "drained and durable")
	require.Equal(t, uint64(5), st.Ports[0].Released, "released up to the checkpoint")
	require.False(t, e.sealed("src", "output"))
	require.False(t, st.Done)
	ck := e.latestCheckpoint("src")
	require.NotNil(t, ck)
	require.Equal(t, map[string]uint64{"output": 5}, ck.Out)
}

// R41: the drain is bounded: a failed process whose grandchild keeps its
// stdout open still ends the shim, with the process's exit code, after
// what it wrote is durable.
func TestDrainIsBounded(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() {
		if b, err := os.ReadFile(pidFile); err == nil {
			if pid, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	start := time.Now()
	r := e.run("src", 1, sh(fmt.Sprintf("printf hello; sleep 30 & echo $! > %s; exit 3", pidFile))...)
	r.requireExit(3)
	require.Less(t, time.Since(start), 7*time.Second)
	require.Equal(t, uint64(5), e.status("src").Ports[0].Durable)
	require.Equal(t, "hello", string(e.content("src", "output")))
}
