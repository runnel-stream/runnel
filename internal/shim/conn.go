package shim

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

const (
	reconnectMin = 100 * time.Millisecond
	// connectTimeout bounds a TCP connect: a departed pod's address drops
	// the SYN, and the shim should try the next address soon.
	// handshakeTimeout bounds the TLS handshake on its own, once the
	// connection is up; helloAckTimeout the wait for the HELLO_ACK after
	// the HELLO.
	connectTimeout   = 2 * time.Second
	handshakeTimeout = 10 * time.Second
	helloAckTimeout  = 15 * time.Second
	// writeTimeout disconnects a coordinator that does not take a frame.
	writeTimeout = 30 * time.Second
	// maxQueued bounds the encoded bytes waiting for the writer; DATA is
	// queued only below it, so the window is not held twice.
	maxQueued = 1 << 20
)

// coordError is an ERROR the coordinator answered a HELLO with.
type coordError struct{ msg *wire.ErrorMsg }

func (e *coordError) Error() string {
	return fmt.Sprintf("coordinator: %s: %s", e.msg.Kind, e.msg.Message)
}

// redirectError is a REDIRECT the coordinator answered a HELLO with.
type redirectError struct{ addr string }

func (e *redirectError) Error() string { return "coordinator redirects to " + e.addr }

// dialBounds are the bounds of a dial and how it connects.
type dialBounds struct {
	connect, handshake time.Duration
	netDial            func(ctx context.Context, network, addr string) (net.Conn, error)
}

var defaultDialBounds = dialBounds{
	connect:   connectTimeout,
	handshake: handshakeTimeout,
	netDial:   (&net.Dialer{}).DialContext,
}

// dial connects to addr: over TLS with a fresh configuration from
// tlsConfig, or plain TCP when it is nil. connectTimeout bounds the TCP
// connect, handshakeTimeout the TLS handshake after it.
func dial(ctx context.Context, addr string, tlsConfig func() (*tls.Config, error)) (net.Conn, error) {
	return dialBounded(ctx, addr, tlsConfig, defaultDialBounds)
}

// dialBounded is dial within the bounds b.
func dialBounded(ctx context.Context, addr string, tlsConfig func() (*tls.Config, error), b dialBounds) (net.Conn, error) {
	var cfg *tls.Config
	if tlsConfig != nil {
		var err error
		if cfg, err = tlsConfig(); err != nil {
			return nil, err
		}
	}
	cctx, cancel := context.WithTimeout(ctx, b.connect)
	nc, err := b.netDial(cctx, "tcp", addr)
	cancel()
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		return nc, nil
	}
	hctx, cancel := context.WithTimeout(ctx, b.handshake)
	defer cancel()
	tc := tls.Client(nc, cfg)
	if err := tc.HandshakeContext(hctx); err != nil {
		_ = nc.Close()
		return nil, err
	}
	return tc, nil
}

// dialHello connects to addr, sends h and waits for the HELLO_ACK.
func dialHello(ctx context.Context, addr string, h *wire.Hello, tlsConfig func() (*tls.Config, error)) (net.Conn, *wire.HelloAck, error) {
	nc, err := dial(ctx, addr, tlsConfig)
	if err != nil {
		return nil, nil, err
	}
	// The HELLO's deadline is set before the cancel hook, which shortens it:
	// a cancel can then never be overwritten by the longer deadline.
	if err := nc.SetDeadline(time.Now().Add(helloAckTimeout)); err != nil {
		_ = nc.Close()
		return nil, nil, err
	}
	interrupted := context.AfterFunc(ctx, func() { _ = nc.SetDeadline(time.Now()) })
	ack, err := hello(nc, h)
	if !interrupted() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = nc.Close()
		return nil, nil, err
	}
	return nc, ack, nil
}

// hello sends h and reads the reply, within the deadline already set on nc.
func hello(nc net.Conn, h *wire.Hello) (*wire.HelloAck, error) {
	f, err := wire.Encode(h)
	if err != nil {
		return nil, err
	}
	if err := wire.WriteFrame(nc, f); err != nil {
		return nil, err
	}
	f, err = wire.ReadFrame(nc)
	if err != nil {
		return nil, err
	}
	m, err := wire.Decode(f)
	if err != nil {
		return nil, err
	}
	switch m := m.(type) {
	case *wire.HelloAck:
		return m, nc.SetDeadline(time.Time{})
	case *wire.ErrorMsg:
		return nil, &coordError{m}
	case *wire.Redirect:
		return nil, &redirectError{m.Addr}
	default:
		return nil, fmt.Errorf("%w: want HELLO_ACK, got frame type %d", wire.ErrProtocol, f.Type)
	}
}

// dialer establishes connections: HELLO until acknowledged, backing off
// from reconnectMin doubling to maxBackoff between failures. REDIRECTs are
// followed only to allowed addresses, at most maxRedirects in a row, with
// the same backoff; any other failure returns to home, the configured
// address, so a redirected address never sticks. With tlsConfig set, every
// connection is TLS with a configuration it returns for that dial.
type dialer struct {
	home       string
	allow      []string
	tlsConfig  func() (*tls.Config, error) // nil: plaintext
	maxBackoff time.Duration
	after      func(time.Duration) <-chan time.Time // starts a wait (Options.redialAfter)
	token      func() (string, error)               // fetched anew for every attempt
	logf       func(string, ...any)
}

// connect dials addr, reached after redirects REDIRECTs in a row, waiting
// wait first. It returns the connection, its HELLO_ACK and the REDIRECTs in
// a row that led to it, or an exitErr for an ERROR that retrying cannot fix
// (or ctx ending).
func (d *dialer) connect(ctx context.Context, addr string, redirects int, wait time.Duration, h wire.Hello) (net.Conn, *wire.HelloAck, int, *exitErr) {
	delay := reconnectMin
	after := d.after
	if after == nil {
		after = time.After
	}
	for {
		if wait > 0 {
			select {
			case <-after(wait):
			case <-ctx.Done():
				return nil, nil, 0, &exitErr{code: ExitFatal, err: ctx.Err()}
			}
		}
		tok, err := d.token()
		if err == nil {
			h.Token = tok
			var (
				nc  net.Conn
				ack *wire.HelloAck
			)
			if nc, ack, err = dialHello(ctx, addr, &h, d.tlsConfig); err == nil {
				return nc, ack, redirects, nil
			}
		}
		if ctx.Err() != nil {
			return nil, nil, 0, &exitErr{code: ExitFatal, err: ctx.Err()}
		}
		var (
			ce *coordError
			re *redirectError
		)
		switch {
		case errors.As(err, &re):
			addr, redirects = d.nextAfterRedirect(re.addr, redirects)
		case errors.As(err, &ce):
			if x := coordFailure(ce.msg); x != nil {
				return nil, nil, 0, x
			}
			fallthrough
		default:
			d.logf("connecting to %s: %v; retrying in %v", addr, err, delay)
			addr, redirects = d.home, 0
		}
		wait, delay = delay, min(2*delay, d.maxBackoff)
	}
}

// coordFailure maps an ERROR from the coordinator to the shim's exit, or nil
// when reconnecting may help.
func coordFailure(m *wire.ErrorMsg) *exitErr {
	err := fmt.Errorf("coordinator: %s: %s", m.Kind, m.Message)
	switch m.Kind {
	case wire.KindAuth, wire.KindProtocol, wire.KindLost:
		return &exitErr{code: ExitFatal, err: err}
	case wire.KindBadControl:
		return &exitErr{code: ExitBadControl, err: err}
	case wire.KindSuperseded:
		return &exitErr{code: ExitSuperseded, err: err}
	default: // not_owner, store, no_room and anything else: retry
		return nil
	}
}

// Events a connection's reader goroutine sends to the shim's loop.
type (
	connFrame struct {
		gen int
		msg any
	}
	connLost struct {
		gen int
		err error
	}
)

// conn is one established connection: frames are queued without blocking
// and written by a writer goroutine; a reader goroutine forwards the
// coordinator's frames, tagged with gen, to the shim's loop.
type conn struct {
	nc   net.Conn
	gen  int
	logf func(string, ...any)

	mu      sync.Mutex
	queue   []wire.Frame
	queued  int   // payload bytes in queue and being written
	closing bool  // no more frames will be queued
	failed  bool  // a write failed
	readErr error // why the reader stopped, once readerDone is closed
	wake    chan struct{}
	// writable is signalled when queued drops below maxQueued.
	writable chan struct{}
	// emptied is signalled when the writer has written every queued frame.
	emptied chan struct{}
	// skip, once set (settle), drops the frames of the types it reports
	// instead of writing them.
	skip func(wire.Type) bool

	dead       chan struct{} // closed when the shim stops listening
	deadOnce   sync.Once
	writerDone chan struct{}
	readerDone chan struct{}
}

func newConn(nc net.Conn, gen int, events chan<- any, done <-chan struct{}, logf func(string, ...any)) *conn {
	c := &conn{nc: nc, gen: gen, logf: logf, wake: make(chan struct{}, 1), writable: make(chan struct{}, 1), dead: make(chan struct{}),
		emptied: make(chan struct{}, 1), writerDone: make(chan struct{}), readerDone: make(chan struct{})}
	go c.writeLoop()
	go c.readLoop(events, done)
	return c
}

// send queues msg. A message that cannot be encoded is logged with its
// type and not sent; send never panics, so no value a program reports can
// crash the shim.
//   - STATS, LOG and SAMPLE are the frames that carry values from the
//     program or its container (metrics as float64, log text, samples);
//     statsAgg.add keeps metrics finite and logBuffer makes text valid
//     UTF-8. Should one still fail, it is dropped and the connection lives
//     on: they are reports nothing waits for, so losing one loses those
//     values and no more.
//   - Every other frame is built by the shim from integers, strings and
//     bools, or is a DATA frame cut below wire.MaxPayload, and cannot fail.
//     Should one still fail, the connection is closed as on a failed write:
//     the shim reconnects, and its HELLO (and a replica's READY{Held})
//     restate where it stands, exactly as when a frame is lost with a
//     broken connection. Reconnecting waits out the dial backoff, so even a
//     frame that fails every time cannot loop hot.
func (c *conn) send(msg any) {
	f, err := wire.Encode(msg)
	if err != nil {
		if reportFrame(msg) {
			c.logf("cannot encode %T: %v; the frame is dropped", msg, err)
			return
		}
		c.logf("cannot encode %T: %v; the frame is not sent and the connection is closed", msg, err)
		c.mu.Lock()
		c.failed = true
		c.mu.Unlock()
		_ = c.nc.Close() // the reader reports the loss
		return
	}
	c.mu.Lock()
	c.queue = append(c.queue, f)
	c.queued += len(f.Payload)
	c.mu.Unlock()
	c.signal()
}

// reportFrame reports whether msg is a report nothing waits for (see send).
func reportFrame(msg any) bool {
	switch msg.(type) {
	case *wire.Stats, *wire.LogBatch, *wire.SampleBatch:
		return true
	}
	return false
}

// pending returns the payload bytes queued and being written.
func (c *conn) pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.queued
}

// settle waits up to d for every queued frame to be written. Frames of the
// types drop reports that are still unwritten then are dropped, so that
// they do not hold up what is queued after them by more than d. It is
// called from the shim's loop, which queues nothing meanwhile.
func (c *conn) settle(d time.Duration, drop func(wire.Type) bool) {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		if c.pending() == 0 {
			return
		}
		select {
		case <-c.emptied:
		case <-c.writerDone:
			return
		case <-t.C:
			c.mu.Lock()
			c.skip = drop
			c.mu.Unlock()
			c.signal()
			return
		}
	}
}

// full reports whether the queue has reached maxQueued.
func (c *conn) full() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.queued >= maxQueued
}

func (c *conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *conn) writeLoop() {
	defer close(c.writerDone)
	for {
		c.mu.Lock()
		q, closing := c.queue, c.closing
		c.queue = nil
		c.mu.Unlock()
		for _, f := range q {
			c.mu.Lock()
			skip := c.skip != nil && c.skip(f.Type)
			c.mu.Unlock()
			if skip {
				c.wrote(len(f.Payload))
				continue
			}
			_ = c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := wire.WriteFrame(c.nc, f); err != nil {
				c.mu.Lock()
				c.failed = true
				c.mu.Unlock()
				_ = c.nc.Close() // the reader reports the loss
				return
			}
			c.wrote(len(f.Payload))
		}
		if len(q) > 0 {
			continue
		}
		if closing {
			return
		}
		<-c.wake
	}
}

// wrote takes n payload bytes of a frame written (or skipped) off the
// queue, signalling writable and emptied as they become true.
func (c *conn) wrote(n int) {
	c.mu.Lock()
	was := c.queued
	c.queued -= n
	now := c.queued
	c.mu.Unlock()
	if was >= maxQueued && now < maxQueued {
		select {
		case c.writable <- struct{}{}:
		default:
		}
	}
	if now == 0 {
		select {
		case c.emptied <- struct{}{}:
		default:
		}
	}
}

func (c *conn) readLoop(events chan<- any, done <-chan struct{}) {
	defer close(c.readerDone)
	deliver := func(ev any) {
		select {
		case events <- ev:
		case <-c.dead:
		case <-done:
		}
	}
	for {
		f, err := wire.ReadFrame(c.nc)
		if err == nil {
			var m any
			if m, err = wire.Decode(f); err == nil {
				deliver(connFrame{gen: c.gen, msg: m})
				continue
			}
		}
		c.mu.Lock()
		c.readErr = err
		c.mu.Unlock()
		deliver(connLost{gen: c.gen, err: err})
		return
	}
}

func (c *conn) stopListening() { c.deadOnce.Do(func() { close(c.dead) }) }

// abort closes the connection at once, dropping queued frames.
func (c *conn) abort() {
	c.stopListening()
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	c.signal()
	_ = c.nc.Close()
}

// shutdown writes the queued frames, half-closes the connection and waits
// for the coordinator to close its side, all within timeout, then closes.
// Waiting for the peer's close keeps unread incoming frames from turning
// the close into a reset that could discard our last frames. It reports
// whether the close was in order: every frame written, our half-close
// done, and the peer's clean EOF read after it, the peer having read up to
// our end. A reset, a decode error or any other read error is not in order.
func (c *conn) shutdown(timeout time.Duration) bool {
	early := false // the peer had gone before we closed
	select {
	case <-c.readerDone:
		early = true
	default:
	}
	c.stopListening()
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	c.signal()
	t := time.NewTimer(timeout)
	defer t.Stop()
	ok := false
	select {
	case <-c.writerDone:
		if cw, isTCP := c.nc.(interface{ CloseWrite() error }); isTCP { // TCP or TLS
			closed := cw.CloseWrite() == nil
			select {
			case <-c.readerDone:
				c.mu.Lock()
				ok = closed && !early && !c.failed && errors.Is(c.readErr, io.EOF)
				c.mu.Unlock()
			case <-t.C:
			}
		}
	case <-t.C:
	}
	_ = c.nc.Close()
	return ok
}

func (s *shim) token() (string, error) {
	if s.o.TokenFile == "" {
		return s.o.Token, nil
	}
	b, err := os.ReadFile(s.o.TokenFile)
	return strings.TrimSpace(string(b)), err
}

func (s *shim) hello() wire.Hello {
	h := wire.Hello{Reconnect: s.reconnect, Features: []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureLost, names.FeatureHistory}}
	if !s.reconnect {
		return h
	}
	if s.in != nil {
		h.InputReceived = s.in.handed()
	}
	// Hello.Sent stays empty: the coordinator does not use it, and resending
	// starts from each port's Durable in the HELLO_ACK.
	return h
}

// attach makes nc the live connection, whose HELLO_ACK was ack.
func (s *shim) attach(nc net.Conn, ack *wire.HelloAck) {
	s.gen++
	s.conn = newConn(nc, s.gen, s.events, s.done, s.logf)
	s.reconnect = true
	s.statsOn = wire.HasFeature(ack.Features, names.FeatureStats)
	s.ackOn = wire.HasFeature(ack.Features, names.FeatureFailedAck)
	s.giveBackOn = wire.HasFeature(ack.Features, names.FeatureGiveBack)
	if s.statsLast.IsZero() {
		s.statsLast = s.o.now()
	}
	s.historyAttach(wire.HasFeature(ack.Features, names.FeatureHistory))
	if s.in != nil {
		s.in.connected(ack.InputStart)
	}
	s.ckpt.nextSeq = max(s.ckpt.nextSeq, ack.NextCheckpointSeq)
	s.credit(true)
}

// resume checks a reconnect's HELLO_ACK against the node and rewinds every
// port to the coordinator's durable offset.
func (s *shim) resume(ack *wire.HelloAck) error {
	if stream.Mode(ack.Mode) != s.mode || len(ack.Outputs) != len(s.ports) || ack.HasInput != (s.in != nil) {
		return fmt.Errorf("reconnect HELLO_ACK describes another node: mode %s, %d outputs, input %v", ack.Mode, len(ack.Outputs), ack.HasInput)
	}
	for i, ps := range ack.Outputs {
		p := s.ports[i]
		if ps.Name != p.name || ps.ID != p.id {
			return fmt.Errorf("reconnect HELLO_ACK port %d is %s, want %s", ps.ID, ps.Name, p.name)
		}
		if err := p.resume(ps.Durable); err != nil {
			return err
		}
	}
	if s.in != nil && ack.InputStart != s.in.recv {
		return fmt.Errorf("reconnect HELLO_ACK input start %d, want %d", ack.InputStart, s.in.recv)
	}
	return nil
}

// redial drops the live connection and reconnects in the background to
// the configured address.
func (s *shim) redial() { s.redialTo(s.o.CoordinatorAddr, 0, 0) }

// followRedirect drops the live connection and reconnects where a REDIRECT
// to target leads, after a backoff that doubles with every such reconnect
// until the shim makes progress again.
func (s *shim) followRedirect(target string) {
	addr, n := s.dial.nextAfterRedirect(target, s.redirects)
	s.redirectStreak++
	s.redialTo(addr, n, redirectBackoff(s.redirectStreak, s.o.ReconnectMax))
}

// redialTo drops the live connection and starts a dialer for addr,
// reached after redirects REDIRECTs in a row, waiting wait first.
func (s *shim) redialTo(addr string, redirects int, wait time.Duration) {
	if s.conn != nil {
		s.conn.abort()
		s.conn = nil
	}
	if s.in != nil {
		s.in.disconnected()
	}
	if s.rep != nil {
		s.reportLost()
	}
	s.pingPending = false
	if s.dialing {
		return
	}
	s.dialing = true
	ctx, stop := context.WithCancel(s.ctx)
	s.dialStop = stop
	h := s.hello()
	go func() {
		defer stop()
		nc, ack, n, x := s.dial.connect(ctx, addr, redirects, wait, h)
		if x != nil {
			send(s.events, s.done, dialFailed{x})
			return
		}
		if !send(s.events, s.done, dialed{nc: nc, ack: ack, redirects: n}) {
			_ = nc.Close()
		}
	}()
}

// credit sends the input WINDOW and ACK that are due.
func (s *shim) credit(force bool) { s.creditInput(s.in, force) }

// creditInput sends the WINDOW and ACK of in that are due.
func (s *shim) creditInput(in *inputSide, force bool) {
	if in == nil || s.conn == nil || in.eosSent {
		return
	}
	window, ack, sendWindow, sendAck := in.credit(force)
	if sendWindow {
		s.conn.send(&wire.Window{Port: wire.InputPort, Limit: window})
		in.lastWindow = window
	}
	if sendAck {
		s.conn.send(&wire.Ack{Port: wire.InputPort, Durable: ack})
		in.lastAck = ack
	}
}
