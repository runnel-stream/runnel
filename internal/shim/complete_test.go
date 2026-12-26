package shim

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// F1: a new attempt of a node whose outputs are all sealed exits 0 at once
// without starting its process.
func TestShimCompleteNodeExitsWithoutStarting(t *testing.T) {
	for _, mode := range []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{extractor("src", mode, "output"), reader("load", replay, "src")})
			e.run("src", 1, "echo", "x").requireExit(0)
			marker := filepath.Join(t.TempDir(), "started")
			e.run("src", 2, "touch", marker).requireExit(0)
			require.NoFileExists(t, marker)
			require.True(t, e.status("src").Done)
			require.Equal(t, []byte("x\n"), e.content("src", "output"))

			e.run("load", 1, sh("cat >/dev/null")...).requireExit(0)
			e.run("load", 2, "touch", marker).requireExit(0)
			require.NoFileExists(t, marker)
			require.True(t, e.status("load").Done)
		})
	}
}

// R47: a node with one of its ports sealed and the others at the epoch that
// sealed it is complete: the next attempt exits 0 without starting its
// process, and every port holds the first attempt's output, sealed.
func TestShimPartiallySealedNodeCompletes(t *testing.T) {
	for _, mode := range []stream.Mode{stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			e := newEnv(t, []coord.NodeSpec{
				extractor("src", replay, "output"),
				reader("router", mode, "src", "eu", "us", "error"),
			})
			const lineLen = 40
			args := genArgs(2000*lineLen, 19, "-line", strconv.Itoa(lineLen))
			e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
			want := split(genOutput(t, args...))
			cmd := ctlBin + " " + routeArg
			if mode == stream.ModeCheckpoint {
				cmd += " ckpt-every=300"
			}
			e.run("router", 1, sh(cmd)...).requireExit(0)
			// Leave only eu sealed, as if the pod died after its EOS of eu
			// (which seals eu alone, the first port): the seals of the others,
			// their successor keys and sealed.json, never happened.
			ctx := context.Background()
			for _, port := range []string{"us", "error"} {
				k := e.key("router", port)
				require.NoError(t, e.mem.Delete(ctx, stream.SealedKey(e.cfg.Prefix, k)))
				require.NoError(t, e.mem.Delete(ctx, stream.SuccessorKey(e.cfg.Prefix, k, 1)))
			}
			e.restart()

			marker := filepath.Join(t.TempDir(), "started")
			e.run("router", 2, sh("touch "+marker+"; exec "+cmd)...).requireExit(0)
			require.NoFileExists(t, marker)
			for _, port := range []string{"eu", "us", "error"} {
				requireSame(t, want[port], e.content("router", port), port)
				require.True(t, e.sealed("router", port))
			}
			require.True(t, e.status("router").Done)
		})
	}
}

// F1, R47: a replay node with one of its ports sealed by an earlier attempt
// and the others at a later epoch regenerates its output, verifies the
// sealed port against the sealed stream, sends nothing on it and completes
// the others exactly.
func TestShimPartiallySealedReplayCompletes(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{
		extractor("src", replay, "output"),
		reader("router", replay, "src", "eu", "us", "error"),
	})
	const lineLen = 40
	args := genArgs(2000*lineLen, 18, "-line", strconv.Itoa(lineLen))
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
	want := split(genOutput(t, args...))
	e.run("router", 1, ctlBin, routeArg).requireExit(0)
	// Leave only eu sealed and start epoch 2 on the others, as an attempt
	// that ran before the coordinator sealed a partially sealed node.
	ctx := context.Background()
	for _, port := range []string{"us", "error"} {
		k := e.key("router", port)
		require.NoError(t, e.mem.Delete(ctx, stream.SealedKey(e.cfg.Prefix, k)))
		at := uint64(len(e.content("router", port)))
		require.NoError(t, e.mem.PutIfAbsent(ctx, stream.EpochKey(e.cfg.Prefix, k, 2, at), nil, wire.CRC32C(nil)))
	}
	e.restart()

	marker := filepath.Join(t.TempDir(), "started")
	e.run("router", 3, sh("touch "+marker+"; exec "+ctlBin+" "+routeArg)...).requireExit(0)
	require.FileExists(t, marker)
	for _, port := range []string{"eu", "us", "error"} {
		requireSame(t, want[port], e.content("router", port), port)
		require.True(t, e.sealed("router", port))
	}
	// The coordinator marks the node ended once it has noticed the
	// session's end, after the shim's exit.
	e.eventually(func() bool { return e.status("router").Done }, "the node is done")
}

// F1: output routed to a sealed port beyond its sealed length is a
// non-determinism error. Only a replay node is given a sealed port (R47).
func TestSealedPortEmit(t *testing.T) {
	segs := []wire.SegmentRef{{Start: 0, Len: 3, CRC: wire.CRC32C([]byte("abc"))}}
	p := newOutPort(wire.PortState{Name: "p", ID: 1, Released: 3, Durable: 3, Sealed: true, Segments: segs}, stream.ModeReplay)
	require.NoError(t, p.emit([]byte("ab")))
	require.NoError(t, p.emit([]byte("c")))
	require.ErrorIs(t, p.emit([]byte("d")), ErrNonDeterministic)
	_, _, ok := p.next()
	require.False(t, ok)

	for _, mode := range []stream.Mode{stream.ModeCheckpoint, stream.ModeAtomic} {
		s := &shim{}
		err := s.setup(&wire.HelloAck{Mode: string(mode), Epoch: 2,
			Outputs: []wire.PortState{{Name: "p", ID: 1, Released: 3, Durable: 3, Sealed: true}}})
		require.ErrorContains(t, err, "sealed by an earlier attempt", mode)
	}
}
