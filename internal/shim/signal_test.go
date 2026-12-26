package shim

import (
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/wire"
)

// A signal while the coordinator is unreachable ends the shim at once with
// 128+signal; the child is never started.
func TestShimSignalBeforeChildStartExits(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			unreachable := newCountingListener(t) // accepts, never answers HELLO
			marker := filepath.Join(t.TempDir(), "started")
			b := runBinaryAt(t, unreachable.l.Addr().String(), nil, token("src", 1), "touch", marker)
			require.Eventually(t, func() bool { return unreachable.accepts.Load() > 0 }, waitFor, 5*time.Millisecond, "connecting")
			require.NoError(t, b.cmd.Process.Signal(sig))
			select {
			case err := <-b.done:
				b.done <- err
			case <-time.After(time.Second):
				t.Fatal("no exit within 1 s of the signal")
			}
			require.Equal(t, 128+int(sig), b.exitCode(t))
			require.NoFileExists(t, marker)
		})
	}
}

// liveRedirector acks every HELLO for a one-port replay node and at once
// redirects to target, recording when each connection arrived.
type liveRedirector struct {
	l  net.Listener
	mu sync.Mutex
	at []time.Time
}

func newLiveRedirector(t *testing.T, target string) *liveRedirector {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &liveRedirector{l: l}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			r.mu.Lock()
			r.at = append(r.at, time.Now())
			r.mu.Unlock()
			go func() {
				defer c.Close()
				if _, err := wire.ReadFrame(c); err != nil {
					return
				}
				for _, m := range []any{
					&wire.HelloAck{Mode: string(replay), Epoch: 1, Outputs: []wire.PortState{{Name: "output", ID: 1}}, NextCheckpointSeq: 1},
					&wire.Window{Port: 1, Limit: 1 << 20},
					&wire.Redirect{Addr: target},
				} {
					f, _ := wire.Encode(m)
					if wire.WriteFrame(c, f) != nil {
						return
					}
				}
				_, _ = wire.ReadFrame(c) // until the shim hangs up
			}()
		}
	}()
	return r
}

func (r *liveRedirector) arrivals() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Time(nil), r.at...)
}

// REDIRECTs on live connections back off more and more: a coordinator that
// accepts and then redirects to a forbidden address is not hammered.
func TestShimLiveRedirectBackoffGrows(t *testing.T) {
	trap := newCountingListener(t)
	red := newLiveRedirector(t, trap.l.Addr().String())
	r := (&env{t: t}).runWith(Options{Token: token("src", 1), Command: []string{"sleep", "30"},
		CoordinatorAddr: red.l.Addr().String(), ReconnectMax: 2 * time.Second,
		StateFile: filepath.Join(t.TempDir(), "state.json")})
	time.Sleep(3 * time.Second)
	r.kill()
	at := red.arrivals()
	// Waits of 0.1, 0.2, 0.4, 0.8, 1.6 s: at most 6 connections in 3 s.
	require.LessOrEqual(t, len(at), 6, "connections in 3 s")
	require.GreaterOrEqual(t, len(at), 4)
	first, last := at[1].Sub(at[0]), at[len(at)-1].Sub(at[len(at)-2])
	require.Greater(t, last, 3*first, "intervals grow: first %v, last %v", first, last)
	require.Zero(t, trap.accepts.Load())
}

func TestParseRedirectAllow(t *testing.T) {
	got, err := ParseRedirectAllow(" .Runnel-System.svc.cluster.local, coord-0 ,10.0.0.0/8,fd00::/8,,192.168.1.7,::1")
	require.NoError(t, err)
	require.Equal(t, []string{".runnel-system.svc.cluster.local", "coord-0", "10.0.0.0/8", "fd00::/8", "192.168.1.7", "::1"}, got)
	for _, bad := range []string{"coord-0:7000", "[::1]", "[::1]:7000", "10.0.0.0/33", "10.0.0.0/x", ".", "a b", "host/8", "*.svc"} {
		_, err := ParseRedirectAllow(bad)
		require.Error(t, err, bad)
	}
}

func TestShimInvalidRedirectAllowExitsFatal(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	b := runBinaryAt(t, "127.0.0.1:1", []string{EnvRedirectAllow + "=coord-0:7000"}, token("src", 1), "touch", marker)
	require.Equal(t, ExitFatal, b.exitCode(t))
	require.NoFileExists(t, marker)
	r := (&env{t: t}).runWith(Options{Token: token("src", 1), Command: []string{"touch", marker},
		CoordinatorAddr: "127.0.0.1:1", RedirectAllow: []string{"10.0.0.0/33"}, StateFile: filepath.Join(t.TempDir(), "s")})
	r.requireExit(ExitFatal)
	require.NoFileExists(t, marker)
}

// A checkpoint whose counts go backwards fails the node even when a newer
// checkpoint would have replaced it before it could be sent.
func TestShimBackwardsCheckpointExit88(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	ck := func(n int) string { return control("checkpoint", `,"out":{"lines":`+strconv.Itoa(n)+`}`) }
	script := fmt.Sprintf(`echo '%s' >&2; echo '%s' >&2; echo '%s' >&2; sleep 0.2; printf '1\n2\n3\n4\n5\n6\n'`, ck(5), ck(3), ck(6))
	r := e.run("src", 1, sh(script)...)
	requireExitWithin(t, r, ExitBadControl, 10*time.Second)
	requireLastError(e, "src", wire.KindBadControl)
}
