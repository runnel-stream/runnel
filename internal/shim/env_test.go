package shim

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// Test programs and the shim binary, built once by TestMain.
var genBin, ctlBin, shimBin, poisonBin, workerBin, orphanBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "runnel-shim-test")
	if err != nil {
		panic(err)
	}
	cmd := exec.Command("go", "build", "-o", dir+"/",
		"runnel.stream/runnel/test/progs/gen", "runnel.stream/runnel/test/progs/ctl", "runnel.stream/runnel/test/progs/poison",
		"runnel.stream/runnel/test/progs/worker", "runnel.stream/runnel/test/progs/orphan",
		"runnel.stream/runnel/cmd/runnel-shim")
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		panic(fmt.Sprintf("building test programs: %v", err))
	}
	genBin, ctlBin, shimBin = filepath.Join(dir, "gen"), filepath.Join(dir, "ctl"), filepath.Join(dir, "runnel-shim")
	poisonBin, workerBin, orphanBin = filepath.Join(dir, "poison"), filepath.Join(dir, "worker"), filepath.Join(dir, "orphan")
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// waitFor bounds the waits of these tests.
const waitFor = 20 * time.Second

const (
	testNS  = "ns"
	testRun = "r1"
)

func token(node string, attempt int) string { return fmt.Sprintf("%s#%d", node, attempt) }

// testAuth accepts "<node>#<attempt>[#<slot>][@anything]" and records every
// token. The slot (default 0) matters only for a parallel node.
type testAuth struct {
	mu   sync.Mutex
	seen []string
}

func (a *testAuth) Authenticate(_ context.Context, tok string) (coord.Identity, error) {
	a.mu.Lock()
	a.seen = append(a.seen, tok)
	a.mu.Unlock()
	tok, _, _ = strings.Cut(tok, "@")
	node, n, ok := strings.Cut(tok, "#")
	n, sl, hasSlot := strings.Cut(n, "#")
	attempt, err := strconv.Atoi(n)
	if !ok || err != nil {
		return coord.Identity{}, errors.New("unknown token")
	}
	slot := 0
	if hasSlot {
		if slot, err = strconv.Atoi(sl); err != nil {
			return coord.Identity{}, errors.New("unknown token")
		}
	}
	return coord.Identity{Namespace: testNS, RunUID: testRun, Node: node, Attempt: attempt, Slot: slot}, nil
}

func (a *testAuth) tokens() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.seen...)
}

type staticTopology struct{ run coord.RunTopology }

func (s staticTopology) Get(_ context.Context, ns, run string) (coord.RunTopology, error) {
	if ns != s.run.Namespace || run != s.run.RunUID {
		return coord.RunTopology{}, errors.New("no such run")
	}
	return s.run, nil
}

// slowStore delays every object write, so producers take long enough to be
// interrupted mid-stream.
type slowStore struct {
	objstore.Store
	delay time.Duration
}

func (s slowStore) PutIfAbsent(ctx context.Context, key string, data []byte, crc uint32) error {
	time.Sleep(s.delay)
	return s.Store.PutIfAbsent(ctx, key, data, crc)
}

type env struct {
	t      *testing.T
	mem    *objstore.Mem
	auth   *testAuth
	cfg    coord.Config
	srv    *coord.Server
	addr   string
	served chan error
	// serverTLS, if set, makes the coordinator serve TLS from its next start.
	serverTLS *tls.Config
}

func newEnv(t *testing.T, nodes []coord.NodeSpec, tune ...func(*coord.Config)) *env {
	t.Helper()
	return newTLSEnv(t, nil, nodes, tune...)
}

// newTLSEnv is newEnv with a coordinator serving TLS with serverTLS (plain
// TCP when nil).
func newTLSEnv(t *testing.T, serverTLS *tls.Config, nodes []coord.NodeSpec, tune ...func(*coord.Config)) *env {
	t.Helper()
	e := &env{t: t, mem: objstore.NewMem(), auth: &testAuth{}, serverTLS: serverTLS}
	e.cfg = coord.Config{
		Store:          e.mem,
		Prefix:         "p",
		Auth:           e.auth,
		Topology:       staticTopology{coord.RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes}},
		Segment:        stream.Options{SegmentBytes: 64 << 10, SegmentAge: 20 * time.Millisecond},
		ProducerWindow: 1 << 20,
		Sleep:          func(time.Duration) {},
	}
	for _, f := range tune {
		f(&e.cfg)
	}
	e.start("127.0.0.1:0")
	t.Cleanup(e.stop)
	return e
}

func (e *env) start(addr string) {
	e.t.Helper()
	var (
		l   net.Listener
		err error
	)
	// The address of a coordinator just stopped may take a moment to free.
	require.Eventually(e.t, func() bool {
		l, err = net.Listen("tcp", addr)
		return err == nil
	}, waitFor, 10*time.Millisecond, "listen %s: %v", addr, err)
	if e.serverTLS != nil {
		l = tls.NewListener(l, e.serverTLS)
	}
	e.srv, e.addr, e.served = coord.New(e.cfg), l.Addr().String(), make(chan error, 1)
	go func(srv *coord.Server) { e.served <- srv.Serve(l) }(e.srv)
}

func (e *env) stop() {
	if e.srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(e.t, e.srv.Shutdown(ctx))
	require.NoError(e.t, <-e.served)
	e.srv = nil
}

// restart stops the coordinator and starts a fresh one over the same store
// on the same address.
func (e *env) restart() {
	e.t.Helper()
	e.stop()
	e.start(e.addr)
}

func (e *env) key(node, port string) stream.Key {
	return stream.Key{Namespace: testNS, RunUID: testRun, Node: node, Port: port}
}

// content returns a stream's valid bytes as stored.
func (e *env) content(node, port string) []byte {
	e.t.Helper()
	ctx := context.Background()
	objs, err := e.mem.List(ctx, stream.PortPrefix(e.cfg.Prefix, e.key(node, port)))
	require.NoError(e.t, err)
	ix, err := stream.BuildIndex(objs)
	require.NoError(e.t, err)
	var out []byte
	for _, s := range ix.Segments {
		data, _, err := e.mem.Get(ctx, s.Key)
		require.NoError(e.t, err)
		out = append(out, data[:s.ValidLen]...)
	}
	return out
}

func (e *env) sealed(node, port string) bool {
	_, _, err := e.mem.Head(context.Background(), stream.SealedKey(e.cfg.Prefix, e.key(node, port)))
	return err == nil
}

func (e *env) status(node string) coord.NodeStatus {
	st, _ := e.srv.NodeStatus(testNS, testRun, node)
	return st
}

func (e *env) eventually(cond func() bool, msg string) {
	e.t.Helper()
	require.Eventually(e.t, cond, waitFor, 2*time.Millisecond, msg)
}

func (e *env) latestCheckpoint(node string) *stream.Checkpoint {
	e.t.Helper()
	ck, err := stream.LatestCheckpoint(context.Background(), e.mem, e.cfg.Prefix, testNS, testRun, node)
	require.NoError(e.t, err)
	return ck
}

// syncBuffer is a goroutine-safe bytes.Buffer.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// shimRun is a shim.Run in progress.
type shimRun struct {
	t      *testing.T
	cancel context.CancelFunc
	done   chan int
	stderr *syncBuffer
	opts   Options
}

// run starts Run for node's attempt with cmd, in this process.
func (e *env) run(node string, attempt int, cmd ...string) *shimRun {
	return e.runWith(Options{Token: token(node, attempt), Command: cmd})
}

func (e *env) runWith(o Options) *shimRun {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &shimRun{t: e.t, cancel: cancel, done: make(chan int, 1), stderr: &syncBuffer{}}
	if o.CoordinatorAddr == "" {
		o.CoordinatorAddr = e.addr
	}
	if o.StateFile == "" {
		o.StateFile = filepath.Join(e.t.TempDir(), "state.json")
	}
	if o.StdinBuffer == 0 {
		o.StdinBuffer = 256 << 10
	}
	o.Stderr = r.stderr
	if o.ReconnectMax == 0 {
		o.ReconnectMax = 200 * time.Millisecond
	}
	r.opts = o
	go func() { r.done <- Run(ctx, o) }()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-r.done:
		case <-time.After(waitFor):
			e.t.Errorf("shim %v did not stop", o.Command)
		}
	})
	return r
}

// wait returns Run's exit code.
func (r *shimRun) wait() int {
	r.t.Helper()
	select {
	case code := <-r.done:
		r.done <- code
		return code
	case <-time.After(waitFor):
		r.t.Fatalf("shim %v still running; stderr:\n%s", r.opts.Command, r.stderr)
		return -1
	}
}

// kill simulates the shim dying: Run is cancelled and its child killed.
func (r *shimRun) kill() {
	r.t.Helper()
	r.cancel()
	require.Equal(r.t, ExitFatal, r.wait())
}

func (r *shimRun) requireExit(code int) {
	r.t.Helper()
	require.Equal(r.t, code, r.wait(), "shim %v stderr:\n%s", r.opts.Command, r.stderr)
}

// genOutput runs gen standalone and returns its output.
func genOutput(t *testing.T, args ...string) []byte {
	t.Helper()
	out, err := exec.Command(genBin, args...).Output()
	require.NoError(t, err)
	return out
}

// sh returns a command running script with /bin/sh.
func sh(script string) []string { return []string{"/bin/sh", "-c", script} }

// rssKiB returns the resident set size of pid in KiB.
func rssKiB(t *testing.T, pid int) int {
	t.Helper()
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	require.NoError(t, err)
	n, err := strconv.Atoi(strings.TrimSpace(string(out)))
	require.NoError(t, err)
	return n
}

// binShim is the shim binary running as its own process.
type binShim struct {
	cmd  *exec.Cmd
	done chan error
}

// runBinary starts the runnel-shim binary for node's attempt with command.
func (e *env) runBinary(node string, attempt int, command ...string) *binShim {
	e.t.Helper()
	return runBinaryAt(e.t, e.addr, nil, token(node, attempt), command...)
}

// runBinaryAt starts the runnel-shim binary against addr with extra
// environment entries.
func runBinaryAt(t *testing.T, addr string, extraEnv []string, tok string, command ...string) *binShim {
	t.Helper()
	cmd := exec.Command(shimBin, append([]string{"--"}, command...)...)
	cmd.Env = append(append(os.Environ(),
		EnvCoordinatorAddr+"="+addr,
		EnvToken+"="+tok,
		EnvStateFile+"="+filepath.Join(t.TempDir(), "state.json")), extraEnv...)
	cmd.Stderr = io.Discard
	require.NoError(t, cmd.Start())
	b := &binShim{cmd: cmd, done: make(chan error, 1)}
	go func() { b.done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-b.done
	})
	return b
}

// exitCode waits for the binary and returns its exit code.
func (b *binShim) exitCode(t *testing.T) int {
	t.Helper()
	select {
	case err := <-b.done:
		b.done <- err
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		require.NoError(t, err)
		return 0
	case <-time.After(waitFor):
		t.Fatal("shim binary still running")
		return -1
	}
}
