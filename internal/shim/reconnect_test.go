package shim

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/wire"
)

// fwdProxy forwards connections to target. Its first redirects connections
// are instead answered with REDIRECT{redirectTo}; kill closes it for good.
type fwdProxy struct {
	l          net.Listener
	target     string
	redirectTo string
	redirects  atomic.Int32
	accepts    atomic.Int32

	mu    sync.Mutex
	conns []net.Conn
}

func newFwdProxy(t *testing.T, target string) *fwdProxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &fwdProxy{l: l, target: target}
	t.Cleanup(p.kill)
	go p.serve()
	return p
}

func (p *fwdProxy) addr() string { return p.l.Addr().String() }

func (p *fwdProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns = append(p.conns, c)
	p.mu.Unlock()
}

func (p *fwdProxy) serve() {
	for {
		c, err := p.l.Accept()
		if err != nil {
			return
		}
		p.accepts.Add(1)
		p.track(c)
		if p.redirects.Add(-1) >= 0 {
			go func() {
				defer c.Close()
				if _, err := wire.ReadFrame(c); err == nil {
					f, _ := wire.Encode(&wire.Redirect{Addr: p.redirectTo})
					_ = wire.WriteFrame(c, f)
				}
			}()
			continue
		}
		go func() {
			defer c.Close()
			s, err := net.Dial("tcp", p.target)
			if err != nil {
				return
			}
			p.track(s)
			defer s.Close()
			go func() { _, _ = io.Copy(c, s); _ = c.Close() }()
			_, _ = io.Copy(s, c)
		}()
	}
}

func (p *fwdProxy) kill() {
	_ = p.l.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
}

// countingListener accepts and closes connections, counting them and the
// bytes received.
type countingListener struct {
	l       net.Listener
	accepts atomic.Int32
	bytes   atomic.Int64
}

func newCountingListener(t *testing.T) *countingListener {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return countOn(t, l)
}

// countOn serves l as a countingListener.
func countOn(t *testing.T, l net.Listener) *countingListener {
	c := &countingListener{l: l}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			c.accepts.Add(1)
			go func() {
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(time.Second))
				n, _ := io.Copy(io.Discard, conn)
				c.bytes.Add(n)
			}()
		}
	}()
	return c
}

func TestRedirectAllowed(t *testing.T) {
	allow := []string{".runnel-system.svc.cluster.local", "coord-0", "10.0.0.0/8", "fd00::/8"}
	for addr, want := range map[string]bool{
		"c1.runnel-system.svc.cluster.local:7000": true,
		"evil.example:7000":                       false,
		"runnel-system.svc.cluster.local.evil:1":  false,
		"coord-0:7000":                            true,
		"COORD-0:7000":                            true,
		"coord-01:7000":                           false,
		"10.1.2.3:7000":                           true,
		"11.1.2.3:7000":                           false,
		"[::1]:7000":                              false,
		"no-port":                                 false,
		"evil-runnel-system.svc.cluster.local:1":  false, // lookalike without the dot
		"c1.runnel-system.svc.cluster.local.:1":   true,  // trailing-dot FQDN
		"C1.RUNNEL-SYSTEM.SVC.CLUSTER.LOCAL:1":    true,
		"[fd00::5]:7000":                          true,
		"[fe80::5]:7000":                          false,
	} {
		require.Equal(t, want, redirectAllowed(allow, addr), addr)
	}
	require.False(t, redirectAllowed(nil, "coord-0:7000"), "empty list follows nothing")
	// Parser differentials and malformed targets never match.
	strict := []string{".runnel-system.svc.cluster.local", "10.0.0.0/8"}
	for _, addr := range []string{
		"[fe80::1%.runnel-system.svc.cluster.local]:7000",
		"fe80::1%.runnel-system.svc.cluster.local:7000",
		"10.0.0.1%.runnel-system.svc.cluster.local:7000",
		"evil.com/.runnel-system.svc.cluster.local:7000",
		"evil.com@a.runnel-system.svc.cluster.local:7000",
		"a..runnel-system.svc.cluster.local:7000",
		" a.runnel-system.svc.cluster.local:7000",
		"a.runnel-system.svc.cluster.local:0",
		"a.runnel-system.svc.cluster.local:http",
		"a.runnel-system.svc.cluster.local:65536",
		"\u00e4.runnel-system.svc.cluster.local:7000",
		"\u212aoord.runnel-system.svc.cluster.local:7000", // Kelvin sign lower-cases to k
		"[10.0.0.1]:7000x",
	} {
		require.False(t, redirectAllowed(strict, addr), addr)
	}
	for _, addr := range []string{
		"coord-1.runnel-system.svc.cluster.local:7000",
		"10.1.2.3:7000",
		"[::ffff:10.1.2.3]:7000",
	} {
		require.True(t, redirectAllowed(strict, addr), addr)
	}
	require.True(t, redirectAllowed([]string{"::ffff:10.1.2.3"}, "10.1.2.3:1"), "mapped entry")
	require.True(t, redirectAllowed([]string{"::ffff:10.0.0.0/104"}, "10.1.2.3:1"), "mapped CIDR entry")
	// The address dialled is exactly the one checked.
	dial, ok := checkRedirect(strict, "Coord-1.RUNNEL-system.svc.cluster.local:7000")
	require.True(t, ok)
	require.Equal(t, "coord-1.runnel-system.svc.cluster.local:7000", dial)

	// A suffix never matches an IP literal, even one ending in the suffix.
	require.False(t, redirectAllowed([]string{".1"}, "10.0.0.1:7000"))
	require.False(t, redirectAllowed([]string{".0.1"}, "[::0.0.0.1]:7000"))
}

// A REDIRECT to an address not allowed is not dialled: no connection, no
// token reaches it, and the shim carries on at its configured address.
func TestShimRedirectNotAllowedNotFollowed(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	trap := newCountingListener(t)
	p := newFwdProxy(t, e.addr)
	p.redirectTo = trap.l.Addr().String()
	p.redirects.Store(1)
	args := genArgs(50_000, 19)
	e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...), CoordinatorAddr: p.addr()}).requireExit(0)
	require.Zero(t, trap.accepts.Load(), "redirect target dialled")
	require.Zero(t, trap.bytes.Load())
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2))
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

// Two coordinators redirecting to each other do not make the shim spin:
// redirects back off, and after 3 it returns to the configured address.
func TestShimRedirectLoopBounded(t *testing.T) {
	a, b := newFwdProxy(t, ""), newFwdProxy(t, "")
	a.redirectTo, b.redirectTo = b.addr(), a.addr()
	a.redirects.Store(1 << 30)
	b.redirects.Store(1 << 30)
	r := (&env{t: t}).runWith(Options{Token: token("src", 1), Command: []string{"true"},
		CoordinatorAddr: a.addr(), RedirectAllow: []string{"127.0.0.1"}, ReconnectMax: 200 * time.Millisecond,
		StateFile: filepath.Join(t.TempDir(), "state.json")})
	time.Sleep(1500 * time.Millisecond)
	r.kill()
	total := a.accepts.Load() + b.accepts.Load()
	require.Less(t, total, int32(25), "dials in 1.5 s")
	// a, b, a, b: three redirects followed, then back to a by fallback, not
	// by b's redirect.
	require.GreaterOrEqual(t, a.accepts.Load(), int32(3))
	require.Contains(t, r.stderr.String(), "falling back")
}

// When the coordinator a REDIRECT led to dies, the shim returns to its
// configured address rather than sticking to the redirected one.
func TestShimRedirectedCoordinatorDies(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond))
	redirected := newFwdProxy(t, e.addr)
	configured := newFwdProxy(t, e.addr)
	configured.redirectTo = redirected.addr()
	configured.redirects.Store(1)
	const total = 3 << 20
	args := genArgs(total, 20)
	r := e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...),
		CoordinatorAddr: configured.addr(), RedirectAllow: []string{"127.0.0.1"}})
	e.eventually(func() bool {
		st := e.status("src")
		return len(st.Ports) > 0 && st.Ports[0].Durable >= 256<<10
	}, "durable")
	require.Less(t, e.status("src").Ports[0].Durable, uint64(total))
	require.Equal(t, int32(1), redirected.accepts.Load())
	redirected.kill()
	r.requireExit(0)
	require.GreaterOrEqual(t, configured.accepts.Load(), int32(2))
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

func TestShimBadRecoveryStateExit89(t *testing.T) {
	fake := fakeCoordinator(t, &wire.HelloAck{Mode: string(replay), Epoch: 2, Outputs: []wire.PortState{
		{Name: "output", ID: 1, Released: 100, Durable: 100}, // no segments for the released bytes
	}})
	marker := filepath.Join(t.TempDir(), "started")
	r := (&env{t: t}).runWith(Options{Token: token("src", 2), Command: []string{"touch", marker},
		CoordinatorAddr: fake, StateFile: filepath.Join(t.TempDir(), "state.json")})
	r.requireExit(ExitFatal)
	require.NoFileExists(t, marker)
}

// Checkpoints that cannot be sent coalesce: while the coordinator is
// unreachable, 500 checkpoints of 200 KiB state hold only the newest.
func TestShimCheckpointsCoalesced(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", checkpoint, "output")})
	dir := t.TempDir()
	goFile, doneFile, go2File := filepath.Join(dir, "go"), filepath.Join(dir, "done"), filepath.Join(dir, "go2")
	const n = 500
	script := fmt.Sprintf(`while [ ! -e %[1]s ]; do sleep 0.01; done
pad=$(head -c 204800 /dev/zero | tr '\0' a)
i=1
while [ $i -le %[4]d ]; do
  printf 'line%%d\n' $i
  printf '{"%[5]s":"checkpoint","out":{"lines":%%d},"state":{"p":"%%s","i":%%d}}\n' $i "$pad" $i >&2
  i=$((i+1))
done
touch %[2]s
while [ ! -e %[3]s ]; do sleep 0.01; done`, goFile, doneFile, go2File, n, names.ControlKey)
	r := e.run("src", 1, sh(script)...)
	e.eventually(func() bool { return e.status("src").Connected }, "connected")
	addr := e.addr
	e.stop()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, os.WriteFile(goFile, nil, 0o600))
	e.eventually(func() bool { _, err := os.Stat(doneFile); return err == nil }, "checkpoints emitted")
	time.Sleep(300 * time.Millisecond) // the shim is at most a pipe buffer behind
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	require.Less(t, growth, int64(8<<20), "heap growth with %d checkpoints pending", n)

	e.start(addr)
	require.NoError(t, os.WriteFile(go2File, nil, 0o600))
	r.requireExit(0)
	var want bytes.Buffer
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&want, "line%d\n", i)
	}
	requireSame(t, want.Bytes(), e.content("src", "output"), "stream")
	e.eventually(func() bool {
		ck := e.latestCheckpoint("src")
		return ck != nil && ck.Out["output"] == uint64(want.Len())
	}, "latest checkpoint stored")
}

// The coordinator restarts while a transformer is mid-input: the input
// resumes where the process got to, with nothing duplicated or skipped, and
// the process is not restarted.
func TestShimInputReconnect(t *testing.T) {
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output"), reader("cat", replay, "src", "output")},
		slow(10*time.Millisecond))
	const total = 3 << 20
	args := genArgs(total, 21)
	e.run("src", 1, append([]string{genBin}, args...)...).requireExit(0)
	pids := filepath.Join(t.TempDir(), "pids")
	r := e.run("cat", 1, sh(fmt.Sprintf(`echo $$ >> %s; exec cat`, pids))...)
	e.eventually(func() bool { return e.status("cat").InputPosition >= 256<<10 }, "input consumed")
	require.Less(t, e.status("cat").InputPosition, uint64(total), "input finished before the restart")
	e.restart()
	r.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("cat", "output"), "stream")
	got, err := os.ReadFile(pids)
	require.NoError(t, err)
	require.Equal(t, 1, bytes.Count(got, []byte("\n")), "the process was restarted")
}

// A REDIRECT to a zoned IPv6 literal whose zone ends in an allowed suffix is
// not followed: the dialer would connect to the literal.
func TestShimRedirectToZonedLiteralNotFollowed(t *testing.T) {
	l, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback: %v", err)
	}
	trap := countOn(t, l)
	_, port, _ := net.SplitHostPort(l.Addr().String())
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")})
	p := newFwdProxy(t, e.addr)
	p.redirectTo = "[::1%.runnel-system.svc.cluster.local]:" + port
	p.redirects.Store(1)
	args := genArgs(50_000, 22)
	e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...), CoordinatorAddr: p.addr(),
		RedirectAllow: []string{".runnel-system.svc.cluster.local"}}).requireExit(0)
	require.Zero(t, trap.accepts.Load(), "zoned literal dialled")
	require.Zero(t, trap.bytes.Load(), "token sent")
	require.GreaterOrEqual(t, p.accepts.Load(), int32(2), "fell back to the configured address")
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
}

// setOwnership is the coord.Ownership of the replica self over a member.Set
// shared by several in-process coordinators.
type setOwnership struct {
	set  *member.Set
	self string
}

func (o setOwnership) Owner(ns, uid string) (string, bool, bool) {
	m, ok := member.Rendezvous(o.set.Members(), member.RunKey(ns, uid))
	return m.ShimAddr, ok && m.ID == o.self, ok
}

// After its run moves away from the coordinator a REDIRECT led it to, the
// shim's next HELLO goes to its home address, not back to that
// coordinator, and the run finishes there without restarting the process.
func TestNotOwnerGoesHome(t *testing.T) {
	const idA = "a"
	idB := ""
	for i := 0; idB == ""; i++ {
		id := fmt.Sprintf("b%d", i)
		if m, _ := member.Rendezvous([]member.Member{{ID: idA}, {ID: id}}, member.RunKey(testNS, testRun)); m.ID == id {
			idB = id
		}
	}
	set := member.NewSet("")
	e := newEnv(t, []coord.NodeSpec{extractor("src", replay, "output")}, slow(10*time.Millisecond),
		func(c *coord.Config) { c.Ownership = setOwnership{set, idA} })

	// B shares A's store and membership and has its own authenticator.
	authB := &testAuth{}
	cfgB := e.cfg
	cfgB.Auth, cfgB.Ownership = authB, setOwnership{set, idB}
	lb, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srvB := coord.New(cfgB)
	servedB := make(chan error, 1)
	go func() { servedB <- srvB.Serve(lb) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		require.NoError(t, srvB.Shutdown(ctx))
		require.NoError(t, <-servedB)
	})
	a := member.Member{ID: idA, ShimAddr: e.addr}
	set.Replace([]member.Member{a, {ID: idB, ShimAddr: lb.Addr().String()}})

	const total = 3 << 20
	args := genArgs(total, 23)
	r := e.runWith(Options{Token: token("src", 1), Command: append([]string{genBin}, args...),
		RedirectAllow: []string{"127.0.0.1"}})
	e.eventually(func() bool {
		st, ok := srvB.NodeStatus(testNS, testRun, "src")
		return ok && len(st.Ports) > 0 && st.Ports[0].Durable >= 256<<10
	}, "durable at B")
	_, heldByA := e.srv.RunStatus(testNS, testRun)
	require.False(t, heldByA, "A loaded a run it redirected")
	atB := len(authB.tokens())
	require.Positive(t, atB)

	set.Replace([]member.Member{a}) // B leaves; A owns the run
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.Equal(t, 1, srvB.Reassign(ctx))
	require.NoError(t, ctx.Err())
	_, heldByB := srvB.RunStatus(testNS, testRun)
	require.False(t, heldByB)

	r.requireExit(0)
	requireSame(t, genOutput(t, args...), e.content("src", "output"), "stream")
	require.Contains(t, r.stderr.String(), "not_owner")
	require.Len(t, authB.tokens(), atB, "a HELLO went to the redirect target after not_owner")
	e.eventually(func() bool { return e.status("src").Done }, "the node is done")
	require.Equal(t, 1, e.status("src").Attempt)
}

// Ruling P10: ERROR{lost} (data the node needs is gone from the store) is
// final: the shim, which lists names.FeatureLost, exits ExitFatal with the
// message and does not redial.
func TestShimLostIsFatal(t *testing.T) {
	addr, conns := fakeCoord(t)
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "sink#1", Command: []string{"cat"},
		after: fastBackoff, ReconnectMax: 5 * time.Second})
	f := nextConn(t, conns)
	require.Contains(t, await[wire.Hello](f).Features, names.FeatureLost)
	f.write(&wire.HelloAck{Mode: string(replay), Epoch: 1, HasInput: true})
	f.write(&wire.ErrorMsg{Kind: wire.KindLost, Message: "p/x.seg missing (reading the input at offset 1024)"})
	r.requireExit(ExitFatal)
	require.Contains(t, r.stderr.String(), "lost: p/x.seg missing (reading the input at offset 1024)")
	select {
	case <-conns:
		t.Fatal("redialled after ERROR{lost}")
	default:
	}
}

func TestCoordFailureLost(t *testing.T) {
	x := coordFailure(&wire.ErrorMsg{Kind: wire.KindLost, Message: "gone"})
	require.NotNil(t, x)
	require.Equal(t, ExitFatal, x.code)
	require.Nil(t, coordFailure(&wire.ErrorMsg{Kind: wire.KindStore, Message: "slow"}), "store is retried")
}

// TestShimWaitsForRoom: a coordinator without room for the run is asked
// again however often it says so, the process starts only once the run is
// loaded, and the wait costs no exit, so no attempt.
func TestShimWaitsForRoom(t *testing.T) {
	addr, conns := fakeCoord(t)
	started := filepath.Join(t.TempDir(), "started")
	r := (&env{t: t}).runWith(Options{CoordinatorAddr: addr, Token: "sink#1", Command: []string{"touch", started},
		after: fastBackoff, redialAfter: fastBackoff, ReconnectMax: 5 * time.Second})
	for range 50 {
		f := nextConn(t, conns)
		await[wire.Hello](f)
		f.write(&wire.ErrorMsg{Kind: wire.KindNoRoom, Message: coord.WaitingForRoom})
	}
	f := nextConn(t, conns)
	await[wire.Hello](f)
	require.NoFileExists(t, started)
	require.Contains(t, r.stderr.String(), coord.WaitingForRoom)
	f.write(&wire.HelloAck{Mode: string(replay), Epoch: 1, HasInput: true})
	require.Eventually(t, func() bool { _, err := os.Stat(started); return err == nil }, waitFor, 5*time.Millisecond)
	r.kill()
}
