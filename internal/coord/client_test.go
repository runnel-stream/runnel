package coord

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// waitFor bounds every wait in this package's tests. A shared CI runner
// that runs other packages beside this one has left a wait unanswered for
// 5 s.
const waitFor = 20 * time.Second

const (
	testNS  = "ns"
	testRun = "r1"
)

// token returns the test token authenticating node's attempt.
func token(node string, attempt int) string { return fmt.Sprintf("%s#%d", node, attempt) }

// testAuth accepts tokens "<node>#<attempt>" and, for a replica slot,
// "<node>#<attempt>#<slot>" for the test run.
type testAuth struct{}

func (testAuth) Authenticate(_ context.Context, tok string) (Identity, error) {
	node, n, ok := strings.Cut(tok, "#")
	n, s, hasSlot := strings.Cut(n, "#")
	attempt, err := strconv.Atoi(n)
	if !ok || err != nil {
		return Identity{}, errors.New("unknown token")
	}
	id := Identity{Namespace: testNS, RunUID: testRun, Node: node, Attempt: attempt}
	if hasSlot {
		if id.Slot, err = strconv.Atoi(s); err != nil {
			return Identity{}, errors.New("unknown token")
		}
	}
	return id, nil
}

// staticTopology serves one run.
type staticTopology struct{ run RunTopology }

func (s staticTopology) Get(_ context.Context, ns, run string) (RunTopology, error) {
	if ns != s.run.Namespace || run != s.run.RunUID {
		return RunTopology{}, errors.New("no such run")
	}
	return s.run, nil
}

// pipeline is a producer "src" with output "output" read by "sink".
func pipeline(mode stream.Mode) []NodeSpec {
	return []NodeSpec{
		{ID: "src", Mode: mode, Outputs: []string{"output"}},
		{ID: "sink", Mode: stream.ModeReplay, Input: &EdgeRef{Node: "src", Port: "output"}},
	}
}

// fastSegments flush whole segments of 1 KiB at once and partial ones quickly.
var fastSegments = stream.Options{SegmentBytes: 1024, SegmentAge: 20 * time.Millisecond}

// slowSegments flush only whole segments of 1 KiB.
var slowSegments = stream.Options{SegmentBytes: 1024, SegmentAge: time.Hour}

type testEnv struct {
	t    *testing.T
	mem  *objstore.Mem
	cfg  Config
	srv  *Server
	addr string
}

// newTestEnv starts a server for the test run with nodes over a fresh Mem.
func newTestEnv(t *testing.T, nodes []NodeSpec, tune ...func(*Config)) *testEnv {
	t.Helper()
	e := &testEnv{t: t, mem: objstore.NewMem()}
	e.cfg = Config{
		Store:    e.mem,
		Prefix:   "p",
		Auth:     testAuth{},
		Topology: staticTopology{RunTopology{Namespace: testNS, RunUID: testRun, Nodes: nodes}},
		Segment:  fastSegments,
		Sleep:    func(time.Duration) {},
		// Room for everything, so that every test checks the account.
		RunBudget: 1 << 50,
	}
	for _, f := range tune {
		f(&e.cfg)
	}
	e.start()
	return e
}

func (e *testEnv) start() {
	e.t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(e.t, err)
	srv := New(e.cfg)
	e.srv, e.addr = srv, l.Addr().String()
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	e.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		checkAccount(e.t, srv)
		require.NoError(e.t, srv.Shutdown(ctx))
		require.NoError(e.t, <-served)
		reserved, _ := srv.budget.read(time.Time{})
		require.Zero(e.t, reserved, "reserved after the shutdown")
	})
}

// restart shuts the server down and starts a fresh one over the same store.
func (e *testEnv) restart() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	require.NoError(e.t, e.srv.Shutdown(ctx))
	e.start()
}

func (e *testEnv) key(node, port string) stream.Key {
	return stream.Key{Namespace: testNS, RunUID: testRun, Node: node, Port: port}
}

// content returns the valid bytes of a stream as stored.
func (e *testEnv) content(node, port string) []byte {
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

func (e *testEnv) exists(key string) bool {
	_, _, err := e.mem.Head(context.Background(), key)
	if errors.Is(err, objstore.ErrNotFound) {
		return false
	}
	require.NoError(e.t, err)
	return true
}

func (e *testEnv) status(node string) NodeStatus {
	e.t.Helper()
	st, ok := e.srv.NodeStatus(testNS, testRun, node)
	require.True(e.t, ok, "no status for %s", node)
	return st
}

// eventually waits until cond holds.
func (e *testEnv) eventually(cond func() bool, msg string) {
	e.t.Helper()
	require.Eventually(e.t, cond, waitFor, 5*time.Millisecond, msg)
}

// fakeClock is a manually advanced clock for Config.Segment.Now.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// payload returns n deterministic bytes.
func payload(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i*7)
	}
	return b
}

// testClient speaks the shim side of the protocol.
type testClient struct {
	t       *testing.T
	conn    net.Conn
	windows map[uint8]uint64 // newest WINDOW limit per port
	acks    map[uint8]uint64 // newest ACK durable per port
	// eosEchoes lists the EOS frames received per output port, and on the
	// input port those after the first.
	eosEchoes map[uint8][]uint64

	// Input received on wire.InputPort since the last hello: the bytes from
	// inputStart, the largest DATA frame and the EOS length, if any.
	inputStart uint64
	input      []byte
	maxChunk   int
	inputEOS   *uint64

	// onMsg, if set, sees every frame before it is recorded.
	onMsg func(any)
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &testClient{t: t, conn: conn, windows: map[uint8]uint64{}, acks: map[uint8]uint64{},
		eosEchoes: map[uint8][]uint64{}}
}

func (c *testClient) send(msg any) {
	c.t.Helper()
	f, err := wire.Encode(msg)
	require.NoError(c.t, err)
	require.NoError(c.t, wire.WriteFrame(c.conn, f))
}

// next reads one frame and records it.
func (c *testClient) next() (any, error) {
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(waitFor)))
	f, err := wire.ReadFrame(c.conn)
	if err != nil {
		return nil, err
	}
	m, err := wire.Decode(f)
	require.NoError(c.t, err)
	c.record(m)
	return m, nil
}

// record notes ACK and WINDOW values and input DATA and EOS.
func (c *testClient) record(m any) {
	if c.onMsg != nil {
		c.onMsg(m)
	}
	switch m := m.(type) {
	case *wire.Window:
		c.windows[m.Port] = m.Limit
	case *wire.Ack:
		c.acks[m.Port] = m.Durable
	case *wire.Data:
		if m.Port == wire.InputPort {
			require.Nil(c.t, c.inputEOS, "input DATA after EOS")
			require.Equal(c.t, c.inputEnd(), m.Offset, "input DATA offset")
			c.input = append(c.input, m.Bytes...)
			c.maxChunk = max(c.maxChunk, len(m.Bytes))
		}
	case *wire.EOS:
		switch {
		case m.Port != wire.InputPort:
			c.eosEchoes[m.Port] = append(c.eosEchoes[m.Port], m.Bytes)
		case c.inputEOS == nil:
			n := m.Bytes
			c.inputEOS = &n
		default:
			// The echo of the client's own input EOS, which follows the end of
			// delivery at the same length.
			require.Equal(c.t, *c.inputEOS, m.Bytes, "second input EOS at another length")
			c.eosEchoes[m.Port] = append(c.eosEchoes[m.Port], m.Bytes)
		}
	}
}

// inputEnd is the offset after the last input byte received.
func (c *testClient) inputEnd() uint64 { return c.inputStart + uint64(len(c.input)) }

// isInput reports whether m is input DATA or EOS, recorded by next.
func isInput(m any) bool {
	switch m := m.(type) {
	case *wire.Data:
		return m.Port == wire.InputPort
	case *wire.EOS:
		return m.Port == wire.InputPort
	}
	return false
}

func (c *testClient) recv() any {
	c.t.Helper()
	m, err := c.next()
	require.NoError(c.t, err)
	return m
}

// hello sends HELLO and returns the HELLO_ACK after reading the initial
// WINDOW of every output port, as a compliant shim does before sending DATA.
func (c *testClient) hello(tok string, reconnect bool) *wire.HelloAck {
	c.t.Helper()
	return c.helloWith(&wire.Hello{Token: tok, Reconnect: reconnect})
}

// helloWith is hello with a HELLO built by the caller. It resets the
// recorded input to start at HelloAck.InputStart.
func (c *testClient) helloWith(h *wire.Hello) *wire.HelloAck {
	c.t.Helper()
	c.send(h)
	m := c.recv()
	ack, ok := m.(*wire.HelloAck)
	require.True(c.t, ok, "want HelloAck, got %#v", m)
	c.inputStart, c.input, c.maxChunk, c.inputEOS = ack.InputStart, nil, 0, nil
	for _, p := range ack.Outputs {
		for {
			if _, ok := c.windows[p.ID]; ok {
				break
			}
			m := c.recv()
			_, isWindow := m.(*wire.Window)
			require.True(c.t, isWindow, "want the initial WINDOW of port %d, got %#v", p.ID, m)
		}
	}
	return ack
}

// firstWindow returns the initial WINDOW limit of port, read by hello.
func (c *testClient) firstWindow(port uint8) uint64 { return c.windows[port] }

// expectError reads past ACK and WINDOW frames to an ERROR of kind, then
// expects the server to close the connection.
func (c *testClient) expectError(kind string) *wire.ErrorMsg {
	c.t.Helper()
	for {
		m := c.recv()
		if isInput(m) {
			continue
		}
		switch m := m.(type) {
		case *wire.Ack, *wire.Window:
			continue
		case *wire.ErrorMsg:
			require.Equal(c.t, kind, m.Kind, "error: %s", m.Message)
			c.expectClosed()
			return m
		default:
			c.t.Fatalf("want ERROR{%s}, got %#v", kind, m)
		}
	}
}

// expectClosed reads past ACK and WINDOW frames until the connection ends.
func (c *testClient) expectClosed() {
	c.t.Helper()
	for {
		m, err := c.next()
		if err != nil {
			var ne net.Error
			require.False(c.t, errors.As(err, &ne) && ne.Timeout(), "connection still open")
			return
		}
		if isInput(m) {
			continue
		}
		switch m.(type) {
		case *wire.Ack, *wire.Window:
		default:
			c.t.Fatalf("want close, got %#v", m)
		}
	}
}

// waitAck reads frames until port's ACK reaches durable.
func (c *testClient) waitAck(port uint8, durable uint64) {
	c.t.Helper()
	for c.acks[port] < durable {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for ACK %d: %+v", durable, e)
		}
	}
}

// waitWindow reads frames until port's WINDOW reaches limit.
func (c *testClient) waitWindow(port uint8, limit uint64) {
	c.t.Helper()
	for c.windows[port] < limit {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for WINDOW %d: %+v", limit, e)
		}
	}
}

// sendData sends b at offset off on port in frames of at most 700 bytes.
func (c *testClient) sendData(port uint8, off uint64, b []byte) {
	c.t.Helper()
	for len(b) > 0 {
		n := min(len(b), 700)
		c.send(&wire.Data{Port: port, Offset: off, Bytes: b[:n]})
		off += uint64(n)
		b = b[n:]
	}
}

// ping sends PING and reads up to the reply: every frame sent before it has
// been acted on.
func (c *testClient) ping() {
	c.t.Helper()
	c.send(&wire.Ping{})
	for {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for PING: %+v", e)
		}
		if _, ok := m.(*wire.Ping); ok {
			return
		}
	}
}

func (c *testClient) close() { _ = c.conn.Close() }

// grant sends WINDOW{InputPort, limit}.
func (c *testClient) grant(limit uint64) {
	c.t.Helper()
	c.send(&wire.Window{Port: wire.InputPort, Limit: limit})
}

// waitInput reads frames until the input reaches end.
func (c *testClient) waitInput(end uint64) {
	c.t.Helper()
	for c.inputEnd() < end {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for input %d: %+v", end, e)
		}
	}
	require.Equal(c.t, end, c.inputEnd(), "input beyond %d", end)
}

// waitInputEOS reads frames until the input EOS and returns its length.
func (c *testClient) waitInputEOS() uint64 {
	c.t.Helper()
	for c.inputEOS == nil {
		m := c.recv()
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("waiting for input EOS: %+v", e)
		}
	}
	return *c.inputEOS
}

// quiet is how long the expect-nothing helpers listen.
const quiet = 100 * time.Millisecond

// settle reads frames for quiet, recording them, until none arrives.
func (c *testClient) settle() {
	c.t.Helper()
	for {
		require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(quiet)))
		f, err := wire.ReadFrame(c.conn)
		if err != nil {
			var ne net.Error
			require.True(c.t, errors.As(err, &ne) && ne.Timeout(), "reading: %v", err)
			return
		}
		m, err := wire.Decode(f)
		require.NoError(c.t, err)
		c.record(m)
		if e, ok := m.(*wire.ErrorMsg); ok {
			c.t.Fatalf("settling: %+v", e)
		}
	}
}

// expectNoInput listens for quiet and fails on any input DATA or EOS.
func (c *testClient) expectNoInput() {
	c.t.Helper()
	end, eos := c.inputEnd(), c.inputEOS
	c.settle()
	require.Equal(c.t, end, c.inputEnd(), "unexpected input DATA")
	require.Equal(c.t, eos, c.inputEOS, "unexpected input EOS")
}
