package shim

import (
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
)

// afterScript prints whether marker exists when the process starts, then
// how many bytes its stdin holds.
func afterScript(marker string) []string {
	return sh(`if [ -f "` + marker + `" ]; then echo after; else echo early; fi; wc -c | tr -d ' '`)
}

// A node with StartAfterInput starts its process only when its input has
// ended: the producer makes its marker after its last output and before it
// exits, so a process that sees the marker started after the input's end.
// The process gets none of the input.
func TestShimStartAfterInputWaitsForTheEnd(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("after", replay, "src", "output")})
	marker := filepath.Join(t.TempDir(), "src-done")
	after := e.runWith(Options{Token: token("after", 1), Command: afterScript(marker), StartAfterInput: true})
	e.eventually(func() bool { return e.status("after").Connected }, "after connected")
	src := e.run("src", 1, sh(`echo row; echo row; sleep 0.5; touch "`+marker+`"`)...)
	src.requireExit(0)
	after.requireExit(0)
	require.Equal(t, "after\n0\n", string(e.content("after", "output")))
	require.Contains(t, after.stderr.String(), "the input ended after 8 bytes; starting the process")
	e.eventually(func() bool { return e.status("after").Done && e.status("src").Done }, "done")
	require.Equal(t, uint64(8), e.status("after").InputPosition, "the whole input counts as consumed")
}

// Without the option the same node starts at once, which is what the option
// changes.
func TestShimWithoutStartAfterInputStartsAtOnce(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("now", replay, "src", "output")})
	marker := filepath.Join(t.TempDir(), "src-done")
	now := e.run("now", 1, afterScript(marker)...)
	e.eventually(func() bool { return e.status("now").Connected }, "connected")
	src := e.run("src", 1, sh(`echo row; echo row; sleep 0.5; touch "`+marker+`"`)...)
	src.requireExit(0)
	now.requireExit(0)
	require.Equal(t, "early\n8\n", string(e.content("now", "output")))
}

// An input larger than the stdin buffer is taken and dropped in full while
// the process is held, and an input that ended before the node connected
// starts it at once.
func TestShimStartAfterInputDropsALargeInput(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("after", replay, "src", "output")})
	const total = 3 << 20
	e.run("src", 1, append([]string{genBin}, genArgs(total, 11)...)...).requireExit(0)
	marker := filepath.Join(t.TempDir(), "never")
	after := e.runWith(Options{Token: token("after", 1), Command: afterScript(marker), StartAfterInput: true})
	after.requireExit(0)
	require.Equal(t, "early\n0\n", string(e.content("after", "output")))
	e.eventually(func() bool { return e.status("after").Done }, "done")
	require.Equal(t, uint64(total), e.status("after").InputPosition)
}

// The wait survives a coordinator restart.
func TestShimStartAfterInputSurvivesCoordinatorRestart(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("after", replay, "src", "output")})
	marker := filepath.Join(t.TempDir(), "src-done")
	after := e.runWith(Options{Token: token("after", 1), Command: afterScript(marker), StartAfterInput: true})
	e.eventually(func() bool { return e.status("after").Connected }, "after connected")
	e.restart()
	src := e.run("src", 1, sh(`echo row; sleep 0.3; touch "`+marker+`"`)...)
	src.requireExit(0)
	after.requireExit(0)
	require.Equal(t, "after\n0\n", string(e.content("after", "output")))
}

// A node without an input starts at once, whatever the option says.
func TestShimStartAfterInputWithoutInput(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	e.runWith(Options{Token: token("src", 1), Command: sh("echo hello"), StartAfterInput: true}).requireExit(0)
	require.Equal(t, "hello\n", string(e.content("src", "output")))
}

// A stop while the process is held ends the attempt as stopped (91), its
// process never started; the next attempt waits anew and runs.
func TestShimStartAfterInputStoppedWhileWaiting(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("after", replay, "src", "output")})
	marker := filepath.Join(t.TempDir(), "started")
	env := []string{names.EnvStartAfterInput + "=1"}
	b := runBinaryAt(t, e.addr, env, token("after", 1), "touch", marker)
	e.eventually(func() bool { return e.status("after").Connected }, "after connected")
	time.Sleep(50 * time.Millisecond) // past the hand-over to the event loop
	require.NoError(t, b.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, ExitTerminated, b.exitCode(t))
	require.NoFileExists(t, marker)

	b2 := runBinaryAt(t, e.addr, env, token("after", 2), "touch", marker)
	e.eventually(func() bool { return e.status("after").Attempt == 2 && e.status("after").Connected }, "attempt 2 connected")
	e.run("src", 1, sh("echo row")...).requireExit(0)
	require.Equal(t, 0, b2.exitCode(t))
	require.FileExists(t, marker)
}

// The two lines of a held start are in the run's history, before the
// process's own.
func TestShimStartAfterInputNotedInHistory(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("after", replay, "src", "output")})
	p := newHistoryProxy(t, e.addr)
	e.run("src", 1, sh("echo row")...).requireExit(0)
	r := e.runWith(Options{Token: token("after", 1), Command: sh("echo mine >&2; echo x"), CoordinatorAddr: p.addr(), StartAfterInput: true})
	r.requireExit(0)
	require.Equal(t, []string{
		names.Product + "-shim: startAfterInput: the process starts when the node's input has ended; waiting",
		names.Product + "-shim: startAfterInput: the input ended after 4 bytes; starting the process",
		"mine",
	}, msgs(p.lines(t)))
}
