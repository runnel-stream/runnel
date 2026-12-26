package shim

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/wire"
)

// A final error mid-session (ERROR{lost}): the shim writes its message to
// the termination log, where the kubelet reads it into the container's
// status for the operator.
func TestFinalErrorReachesTheTerminationLog(t *testing.T) {
	tlog := filepath.Join(t.TempDir(), "termination-log")
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "sink#1", Command: []string{"cat"},
		after: fastBackoff, ReconnectMax: 5 * time.Second, TerminationLog: tlog})
	f := nextConn(t, conns)
	await[wire.Hello](f)
	f.write(&wire.HelloAck{Mode: string(replay), Epoch: 1, HasInput: true})
	f.write(&wire.ErrorMsg{Kind: wire.KindLost, Message: "offset 0 is below 2048, where the stream now begins: stream: below the trim point (reading the input at offset 0)"})
	r.requireExit(ExitFatal)
	got, err := os.ReadFile(tlog)
	require.NoError(t, err)
	require.Contains(t, string(got), "lost: offset 0 is below 2048")
}

// ... also when the HELLO itself is refused for good.
func TestRefusedHelloReachesTheTerminationLog(t *testing.T) {
	tlog := filepath.Join(t.TempDir(), "termination-log")
	fake := fakeCoordinator(t, &wire.ErrorMsg{Kind: wire.KindLost, Message: "input start 0 is below trim point 2048 of src/output"})
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: fake, Token: "sink#1", Command: []string{"cat"}, TerminationLog: tlog})
	r.requireExit(ExitFatal)
	got, err := os.ReadFile(tlog)
	require.NoError(t, err)
	require.Contains(t, string(got), "below trim point 2048")
}

// Ordinary ends leave the termination log empty: a clean exit, the
// process's own failure; and what the program itself wrote there (it shares
// the container's files) never passes for the shim's reason.
func TestOrdinaryExitsLeaveTheTerminationLogEmpty(t *testing.T) {
	for _, tc := range []struct {
		script string
		code   int
	}{
		{"echo x", 0},
		{"exit 3", 3},
		{"echo 'I am the reason' > \"$TLOG\"; exit 3", 3},
	} {
		e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
		tlog := filepath.Join(t.TempDir(), "termination-log")
		require.NoError(t, os.WriteFile(tlog, []byte("left by an earlier container"), 0o644))
		script := strings.ReplaceAll(tc.script, "$TLOG", tlog)
		e.runWith(Options{Token: token("src", 1), Command: sh(script), TerminationLog: tlog}).requireExit(tc.code)
		got, err := os.ReadFile(tlog)
		require.NoError(t, err)
		require.Empty(t, string(got), tc.script)
	}
}

// Final exits before any connection (an option the shim refuses) write
// their reason too.
func TestEarlyFinalExitReachesTheTerminationLog(t *testing.T) {
	tlog := filepath.Join(t.TempDir(), "termination-log")
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: "127.0.0.1:1", Token: "src#1", Command: []string{"true"},
		CAFile: "ca.crt", TerminationLog: tlog})
	r.requireExit(ExitFatal)
	got, err := os.ReadFile(tlog)
	require.NoError(t, err)
	require.Equal(t, "a CA file needs a server name", string(got))
}

// The message is cut to what the kubelet keeps.
func TestTerminationMessageIsBounded(t *testing.T) {
	tlog := filepath.Join(t.TempDir(), "termination-log")
	WriteTermination(tlog, strings.Repeat("é", 4000), func(string, ...any) {})
	got, err := os.ReadFile(tlog)
	require.NoError(t, err)
	require.LessOrEqual(t, len(got), maxTerminationMessage)
	require.True(t, strings.HasPrefix(strings.Repeat("é", 4000), string(got)), "cut at a rune")
}
