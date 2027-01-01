package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// lostLogPhrase is the stable part of the one line the coordinator logs
// for every session it answers with a final loss (session.logLost).
const lostLogPhrase = "answered with a final loss"

const (
	// outboxFrames bounds the ordered frames queued for a peer.
	outboxFrames = 64
	// queuedChunks bounds the input DATA among them: what the shim's credit
	// and the connection's own buffers leave to be gained is one chunk ready
	// while another is written.
	queuedChunks = 4
	// finalTimeout bounds writing a closing ERROR and draining the peer's
	// frames afterwards, so the peer reads the ERROR before the close.
	finalTimeout = 500 * time.Millisecond
)

// Server is the coordinator's TCP server.
type Server struct {
	cfg     Config
	pending chan struct{} // one token per unauthenticated connection

	mu        sync.Mutex
	closed    bool
	listeners map[net.Listener]struct{}
	conns     map[net.Conn]struct{}
	sessions  map[*session]struct{}
	runs      map[runKey]*runState
	// budget accounts for the memory the runs reserve (budget.go).
	budget runBudget
	// released holds when each run was last released (Release), for
	// releasedFor: a HELLO authenticated before it is refused.
	released map[runKey]time.Time
	wg       sync.WaitGroup // connection handlers
	stopIdle chan struct{}  // closed by Shutdown; ends the idle sweep
	// deleter is the process's one queue of deletions; Shutdown stops it.
	deleter *deleter
	// hist writes the run history's log and sample chunks and merges
	// them (history.go); Shutdown stops it.
	hist *historySink
	// trimGate tells when old checkpoints may be deleted; Shutdown stops it.
	trimGate *trimGate
	// sweepCtx ends at Shutdown, which stops the retention sweeps (sweeps
	// counts their goroutines).
	sweepCtx    context.Context
	sweepCancel context.CancelFunc
	sweeps      sync.WaitGroup
	// adoptMu serialises the slow sweep's passes, and guards absent: when
	// each run directory without a Run was first found absent, on an
	// unbroken chain of passes (sweepAdopt). Never held with mu.
	adoptMu sync.Mutex
	absent  map[runKey]time.Time
	// dueMu serialises the fast sweep's passes, and guards dueAbsent: when
	// each due run whose Run was absent was first found so, on an unbroken
	// chain of passes (sweepEnded). Never held with mu.
	dueMu     sync.Mutex
	dueAbsent map[runKey]time.Time
	// progMu guards progs, the program metrics of each run (program.go).
	// Taken before mu, never while mu is held.
	progMu sync.Mutex
	progs  map[runKey]programNodes
}

// New returns a Server for c, with defaults applied.
func New(c Config) *Server {
	c = c.withDefaults()
	s := &Server{
		cfg:       c,
		pending:   make(chan struct{}, c.MaxPendingConns),
		listeners: map[net.Listener]struct{}{},
		conns:     map[net.Conn]struct{}{},
		sessions:  map[*session]struct{}{},
		runs:      map[runKey]*runState{},
		budget:    runBudget{total: c.RunBudget},
		released:  map[runKey]time.Time{},
		stopIdle:  make(chan struct{}),
		absent:    map[runKey]time.Time{},
		dueAbsent: map[runKey]time.Time{},
		progs:     map[runKey]programNodes{},
	}
	s.sweepCtx, s.sweepCancel = context.WithCancel(context.Background())
	s.deleter = newDeleter(c.Store, c.Metrics, c.Cache, c.Logf)
	s.deleter.start()
	s.hist = newHistorySink(s)
	s.trimGate = newTrimGate(c.CanTrim, c.TrimChanged, c.TrimSettle, c.trimNow)
	c.Metrics.attach(s)
	if c.IdleEvict > 0 {
		go s.sweepIdle(s.stopIdle)
	}
	if c.Runs != nil && !c.retentionManual {
		if c.RetentionSweep > 0 {
			s.sweeps.Add(1)
			go s.retentionLoop("deleting due runs", c.RetentionSweep, s.sweepDue)
		}
		if c.RetentionAdopt > 0 {
			s.sweeps.Add(1)
			go s.retentionLoop("adopting unreported runs", c.RetentionAdopt, s.sweepAdopt)
		}
	}
	return s
}

// Serve accepts connections on l until Shutdown, then returns nil.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return l.Close()
	}
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	for {
		conn, err := l.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			delete(s.listeners, l)
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}
		select {
		case s.pending <- struct{}{}:
		default:
			_ = conn.Close() // too many unauthenticated connections
			continue
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			<-s.pending
			_ = conn.Close()
			continue
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.handle(conn)
	}
}

// Shutdown stops accepting, closes every connection and closes the logs
// without sealing them.
func (s *Server) Shutdown(ctx context.Context) error {
	// The retention sweeps stop first, before any run is dropped: a pass
	// must never find a run "not held" because the shutdown dropped it. A
	// pass in progress ends at its next store call (and no deletion request
	// starts once sweepCtx has ended: retentionGuard), and resumes from the
	// store at the next start.
	s.sweepCancel()
	sweepsDone := make(chan struct{})
	go func() {
		s.sweeps.Wait()
		close(sweepsDone)
	}()
	select {
	case <-sweepsDone:
	case <-ctx.Done():
	}
	s.mu.Lock()
	if !s.closed {
		close(s.stopIdle)
	}
	s.closed = true
	for l := range s.listeners {
		_ = l.Close()
	}
	for c := range s.conns {
		_ = c.Close()
	}
	for sess := range s.sessions {
		sess.fail(nil) // also cancels a HELLO in progress
	}
	runs := s.runs
	s.runs = map[runKey]*runState{}
	for _, r := range runs {
		s.budget.close(r.room)
	}
	s.budget.forget(func(runKey) bool { return true })
	s.mu.Unlock()

	var (
		workers []<-chan struct{}
		logs    []*stream.Log
	)
	for _, r := range runs {
		w, l := r.drop(nil)
		workers, logs = append(workers, w...), append(logs, l...)
	}
	// Deletions still queued are not done: each is derived again from the
	// store by the next pass that would have queued it.
	s.deleter.stop()
	s.trimGate.close()
	for _, l := range logs {
		_ = l.Close() // ends log calls a HELLO in progress may be blocked in
	}
	handlers := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(handlers)
	}()
	select {
	case <-handlers:
	case <-ctx.Done():
		s.hist.stop(ctx)
		return ctx.Err()
	}
	// The sessions have ended: what they queued for the history is
	// written, within historyDrain.
	s.hist.stop(ctx)
	for _, done := range workers {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// NodeStatus reports the state of a node of a run held in memory.
func (s *Server) NodeStatus(namespace, runUID, node string) (NodeStatus, bool) {
	r := s.lookupRun(namespace, runUID)
	if r == nil {
		return NodeStatus{}, false
	}
	return r.status(node)
}

// RunStatus returns every node of a run this process holds that has seen a
// HELLO, each with its program metrics (program.go); false when it holds
// no such run.
func (s *Server) RunStatus(namespace, runUID string) (map[string]NodeStatus, bool) {
	r := s.lookupRun(namespace, runUID)
	if r == nil {
		return nil, false
	}
	out := r.statuses()
	for id, st := range out {
		st.Metrics = s.programMetrics(r.key, id)
		out[id] = st
	}
	return out, true
}

// Evict drops the run from memory: closes its sessions and logs without
// sealing. The run is loaded again from the store if a shim connects.
// Idempotent. It returns ctx's error if ctx ends before the teardown has
// finished; the teardown then continues in the background.
func (s *Server) Evict(ctx context.Context, namespace, runUID string) error {
	r := s.lookupRun(namespace, runUID)
	if r == nil {
		return nil
	}
	return awaitEviction(ctx, r.evict(&wire.ErrorMsg{Kind: wire.KindNotOwner, Message: "run evicted"}))
}

// Reassign evicts every run held in memory that this process no longer
// owns, each live session getting ERROR{not_owner}, and returns how many
// runs it found moved, once their teardown has finished or ctx has ended.
// Runs it still owns are untouched, and so are all runs while the
// membership is not known (Ownership reports ok false): a replica keeps
// serving what it has. The caller reads the new membership before calling
// Reassign. Calls may overlap: each one evicts what it finds moved, and a
// run another call is already evicting is waited for, not missed. Without
// an Ownership it does nothing.
//
// Lock order: Server.mu, then the Ownership's own lock. run asks the
// Ownership again under Server.mu before it adds a run, so a run either is
// in the snapshot taken here or is added under the membership Reassign was
// called for. No lock is held while evictions are waited for, and
// runState.mu is only taken (by evict) after Server.mu is released.
func (s *Server) Reassign(ctx context.Context) (moved int) {
	own := s.cfg.Ownership
	if own == nil {
		return 0
	}
	s.dropForeignPrograms(func(ns, uid string) (bool, bool) {
		_, self, ok := own.Owner(ns, uid)
		return self, ok
	})
	s.mu.Lock()
	runs := make([]*runState, 0, len(s.runs))
	for _, r := range s.runs {
		runs = append(runs, r)
	}
	// A run that waits here and moved waits at its owner from now on.
	elsewhere := map[runKey]bool{}
	for _, k := range s.budget.line() {
		if _, self, ok := own.Owner(k.ns, k.uid); ok && !self {
			elsewhere[k] = true
		}
	}
	s.budget.forget(func(k runKey) bool { return elsewhere[k] })
	s.mu.Unlock()
	var evictions []<-chan struct{}
	for _, r := range runs {
		if _, self, ok := own.Owner(r.key.ns, r.key.uid); self || !ok {
			continue
		}
		evictions = append(evictions, r.evict(errMsg(wire.KindNotOwner, "run moved to another coordinator")))
	}
	for _, done := range evictions {
		if awaitEviction(ctx, done) != nil {
			break
		}
	}
	return len(evictions)
}

// EvictAll evicts every run held in memory, whoever owns it, each live
// session getting ERROR{not_owner}, and returns how many it evicted once
// their teardown has finished or ctx has ended. A replica that is leaving
// calls it so that shims go to the new owners before Shutdown.
func (s *Server) EvictAll(ctx context.Context) int {
	s.mu.Lock()
	runs := make([]*runState, 0, len(s.runs))
	for _, r := range s.runs {
		runs = append(runs, r)
	}
	s.mu.Unlock()
	evictions := make([]<-chan struct{}, 0, len(runs))
	for _, r := range runs {
		evictions = append(evictions, r.evict(errMsg(wire.KindNotOwner, "coordinator shutting down")))
	}
	for _, done := range evictions {
		if awaitEviction(ctx, done) != nil {
			break
		}
	}
	return len(evictions)
}

// errMoved: the run moved to another replica while it was being loaded.
var errMoved = errors.New("coord: run moved to another coordinator")

// errShutDown: the server is shut down.
var errShutDown = errors.New("coord: server shut down")

// ownerCheck returns what a HELLO of id is answered with instead of a
// session when this process does not own id's run: REDIRECT to the owner,
// or ERROR{store} while the membership is not known; nil when it owns the
// run. Only the authenticated identity decides which run is asked about.
func (s *Server) ownerCheck(id Identity) any {
	if s.cfg.Ownership == nil {
		return nil
	}
	addr, self, ok := s.cfg.Ownership.Owner(id.Namespace, id.RunUID)
	switch {
	case !ok:
		return errMsg(wire.KindStore, "membership not known yet")
	case !self:
		return &wire.Redirect{Addr: addr}
	}
	return nil
}

// ownsLocked reports whether this process owns the run k. s.mu is held.
func (s *Server) ownsLocked(k runKey) bool {
	if s.cfg.Ownership == nil {
		return true
	}
	_, self, ok := s.cfg.Ownership.Owner(k.ns, k.uid)
	return ok && self
}

func (s *Server) lookupRun(ns, uid string) *runState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs[runKey{ns, uid}]
}

// run returns the in-memory state of a run, loading its topology first if
// needed. Looking a run up is activity on it, for the idle eviction.
// authAt is when the authentication of the HELLO asking began (zero: not
// asked by a HELLO): errReleased when the run was released since then.
// A topology that says the run has ended is errEnded, and nothing is
// loaded; neither is a run the memory budget has no room for
// (*noRoomError, an ErrNoRoom). Only a HELLO gives such a run a place among
// the waiting ones.
func (s *Server) run(ctx context.Context, ns, uid string, authAt time.Time) (*runState, error) {
	k := runKey{ns, uid}
	s.mu.Lock()
	stale, r := s.staleLocked(k, authAt), s.runs[k]
	s.mu.Unlock()
	switch {
	case stale:
		return nil, errReleased
	case r != nil:
		r.touch(s.cfg.idleNow())
		return r, nil
	}
	t, err := s.cfg.Topology.Get(ctx, ns, uid)
	if err != nil {
		return nil, err
	}
	if t.Namespace != ns || t.RunUID != uid {
		return nil, fmt.Errorf("coord: topology for %s/%s describes %s/%s", ns, uid, t.Namespace, t.RunUID)
	}
	if t.Ended {
		s.budget.forget(func(w runKey) bool { return w == k })
		return nil, errEnded
	}
	r, err = newRun(s, t)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errShutDown
	}
	// Checked again where the run is added: a release that began while
	// the topology was read finds nothing to drop, and this HELLO must not
	// bring the run back after it.
	if s.staleLocked(k, authAt) {
		return nil, errReleased
	}
	if cur := s.runs[r.key]; cur != nil {
		cur.touch(s.cfg.idleNow())
		return cur, nil
	}
	if !s.ownsLocked(r.key) {
		return nil, errMoved
	}
	need := s.cfg.reservation(t)
	room, full := s.budget.admit(k, need, s.cfg.Segment.Now(), !authAt.IsZero())
	if full != nil {
		return nil, full
	}
	r.room = room
	if total := s.budget.total; total > 0 && need > total {
		s.cfg.Logf("run %s/%s (%s) reserves %s, more than the %s this coordinator has for runs: it is loaded alone, and may take the process to its memory limit; raise --memory-limit",
			ns, uid, t.Run, mib(need), mib(total))
	}
	s.runs[r.key] = r
	return r, nil
}

// forgetRun removes r from the server so later HELLOs start afresh.
func (s *Server) forgetRun(r *runState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.runs[r.key] == r {
		delete(s.runs, r.key)
	}
}

// helloFeatures is what the coordinator lists in every HELLO_ACK.
func helloFeatures() []string {
	return []string{names.FeatureStats, names.FeatureFailedAck, names.FeatureGiveBack, names.FeatureHistory}
}

func errMsg(kind, format string, args ...any) *wire.ErrorMsg {
	return &wire.ErrorMsg{Kind: kind, Message: fmt.Sprintf(format, args...)}
}

// handle runs one connection from accept to close.
func (s *Server) handle(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	id, authAt, hello, emsg, framed := s.authenticate(conn)
	if emsg != nil && !framed {
		// No whole first frame arrived (a TCP probe, a port scan): no HELLO
		// to count.
		s.writeDirect(conn, emsg)
		return
	}
	if emsg != nil {
		s.answer(conn, emsg)
		return
	}
	if id.RunEnded {
		// Refused for good, by any replica, before the run is loaded or
		// anything is written: the run's prefix is due for deletion.
		s.answer(conn, errMsg(wire.KindAuth, "the run has ended"))
		return
	}
	if msg := s.ownerCheck(id); msg != nil {
		s.answer(conn, msg)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.helloTimeout)
	r, err := s.run(ctx, id.Namespace, id.RunUID, authAt)
	cancel()
	if errors.Is(err, errMoved) || errors.Is(err, errReleased) {
		s.answer(conn, errMsg(wire.KindNotOwner, "%v", err))
		return
	}
	if errors.Is(err, errEnded) {
		s.answer(conn, errMsg(wire.KindAuth, "the run has ended"))
		return
	}
	if full := (*noRoomError)(nil); errors.As(err, &full) {
		// Not logged: every waiting shim asks again every few seconds.
		s.answer(conn, errMsg(wire.KindNoRoom, "%v", full))
		return
	}
	if errors.Is(err, ErrUnavailable) {
		s.answer(conn, errMsg(wire.KindStore, "run lookup unavailable: %v", err))
		return
	}
	if err != nil {
		s.answer(conn, errMsg(wire.KindAuth, "unknown run: %v", err))
		return
	}
	n := r.nodes[id.Node]
	if n == nil {
		s.answer(conn, errMsg(wire.KindAuth, "node %q is not in the run", id.Node))
		return
	}
	sess := newSession(s, r, n, id, conn)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.sessions[sess] = struct{}{}
	s.mu.Unlock()
	r.sessionStarted()
	sess.serve(hello)
	r.sessionEnded(s.cfg.idleNow())
	s.mu.Lock()
	delete(s.sessions, sess)
	s.mu.Unlock()
}

// authenticate reads the first frame, which must be a HELLO with a valid
// token, and releases the connection's pending slot. authAt is when the
// Authenticator was called, before it read anything. framed reports
// whether a whole first frame was read: a refusal without one answers no
// HELLO.
func (s *Server) authenticate(conn net.Conn) (_ Identity, authAt time.Time, _ *wire.Hello, _ *wire.ErrorMsg, framed bool) {
	defer func() { <-s.pending }()
	if err := conn.SetReadDeadline(time.Now().Add(s.cfg.helloTimeout)); err != nil {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "%v", err), false
	}
	f, err := wire.ReadFrameLimit(conn, maxHelloBytes)
	if err != nil {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "reading HELLO: %v", err), false
	}
	m, err := wire.Decode(f)
	if err != nil {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "decoding HELLO: %v", err), true
	}
	h, ok := m.(*wire.Hello)
	if !ok {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "first frame must be HELLO"), true
	}
	if h.Token == "" {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "empty token"), true
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.helloTimeout)
	defer cancel()
	authAt = time.Now()
	id, err := s.cfg.Auth.Authenticate(ctx, h.Token)
	if errors.Is(err, ErrUnavailable) {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindStore, "authentication unavailable"), true
	}
	if err != nil {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "authentication failed"), true
	}
	if !ValidIdentity(id) {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "invalid identity"), true
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		return Identity{}, time.Time{}, nil, errMsg(wire.KindAuth, "%v", err), true
	}
	return id, authAt, h, nil, true
}

// answer answers a HELLO with msg (an ERROR or a REDIRECT) instead of a
// session, and records the outcome.
func (s *Server) answer(conn net.Conn, msg any) {
	s.cfg.Metrics.hello(msg)
	s.writeDirect(conn, msg)
}

// writeDirect writes msg (an ERROR or a REDIRECT) on a connection that has
// no session.
func (s *Server) writeDirect(conn net.Conn, msg any) {
	f, err := wire.Encode(msg)
	if err != nil {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(finalTimeout))
	_ = wire.WriteFrame(conn, f)
}

// ctlKey identifies a coalescable control frame.
type ctlKey struct {
	typ  wire.Type
	port uint8
}

// session is one authenticated connection of a node attempt. One goroutine
// reads frames, one writes them; per-port watchers send ACK and WINDOW, and
// a delivery goroutine sends the input.
type session struct {
	srv  *Server
	run  *runState
	node *nodeState
	id   Identity
	conn net.Conn

	ctx    context.Context // ends when the session starts closing
	cancel context.CancelFunc
	// hctx bounds the store calls of the HELLO while it holds the node's
	// helloMu (Config.StoreBound); nil outside the HELLO. Reader goroutine
	// only.
	hctx context.Context

	out      chan wire.Frame // ordered frames
	chunks   chan struct{}   // one token per input DATA queued or being read
	ctlMu    sync.Mutex
	ctl      map[ctlKey]wire.Frame // newest ACK/WINDOW per port, not yet written
	ctlOrder []ctlKey
	ctlWake  chan struct{}

	closeMu sync.Mutex // orders closing against write deadlines
	closing chan struct{}
	final   *wire.ErrorMsg // written before closing; set before closing is closed

	// dispatchMu is held while a frame is acted on; once closing is closed
	// and dispatchMu has been taken, no frame is acted on any more.
	dispatchMu sync.Mutex

	shimFailed bool // the shim reported an ERROR; reader goroutine only
	// outputEnded: the shim sent an output EOS; DATA is refused. Reader
	// goroutine only.
	outputEnded bool
	// completed: HELLO found the node complete; frames are ignored. Set by
	// HELLO before frames are dispatched.
	completed bool

	in *input // the node's input; set by HELLO before frames are dispatched

	// failedAck: the shim's HELLO lists names.FeatureFailedAck, so it is
	// answered BATCH_FAILED_ACK. Set by HELLO before frames are dispatched.
	failedAck bool
	// giveBack: the shim's HELLO lists names.FeatureGiveBack, so it may
	// send GIVE_BACK. Set by HELLO before frames are dispatched.
	giveBack bool
	// lostOn: the shim's HELLO lists names.FeatureLost, so a loss is
	// answered ERROR{lost} (ERROR{protocol} otherwise; see lostMsg). Set
	// before HELLO is handled.
	lostOn bool
	// lostMsgs holds every ERROR lostMsg made for this session, whatever
	// kind a shim of its version is sent: finish knows the final ERROR for
	// a loss by it. helloAnswer is the ERROR the HELLO was answered with.
	lostMsgs    sync.Map // *wire.ErrorMsg → struct{}
	helloAnswer atomic.Pointer[wire.ErrorMsg]
	// lostStream names the stream of the first loss whose site knew it
	// (lostMsgOn); lostLogged: the session's loss line is written.
	lostStream atomic.Value // string
	lostLogged atomic.Bool

	// rep is the state of a parallel node's replica session; nil otherwise.
	rep *replica

	statsRate statsRate // reader goroutine only

	trace *sessionTrace // the session's span; nil: not exported

	wg sync.WaitGroup // writer, watchers and delivery
}

func newSession(srv *Server, r *runState, n *nodeState, id Identity, conn net.Conn) *session {
	ctx, cancel := context.WithCancel(context.Background())
	s := &session{
		srv: srv, run: r, node: n, id: id, conn: conn, ctx: ctx, cancel: cancel,
		out: make(chan wire.Frame, outboxFrames), chunks: make(chan struct{}, queuedChunks), ctl: map[ctlKey]wire.Frame{},
		ctlWake: make(chan struct{}, 1), closing: make(chan struct{}),
		trace: newSessionTrace(r, n, id),
	}
	if n.par != nil {
		s.rep = &replica{kick: make(chan struct{}, 1)}
	}
	return s
}

// serve runs the session: HELLO, then the frame reader until the connection
// ends. A parallel node's replica is served by helloParallel and
// dispatchParallel, an ordinary node by hello and dispatch.
func (s *session) serve(h *wire.Hello) {
	s.wg.Add(1)
	go s.writer()
	s.lostOn = wire.HasFeature(h.Features, names.FeatureLost)
	hello, dispatch := s.hello, s.dispatch
	if s.rep != nil {
		hello, dispatch = s.helloParallel, s.dispatchParallel
	}
	emsg := hello(h)
	s.srv.cfg.Metrics.hello(emsg) // a nil *wire.ErrorMsg: accepted
	s.node.mx.helloRefused(emsg)
	if emsg != nil {
		s.helloAnswer.Store(emsg) // finish logs a loss as answered at HELLO
		s.abort(emsg)
	} else {
		s.trace.accept(s.srv.cfg.Segment.Now())
		s.srv.hist.attemptStarted(s.histKey())
	}
	for {
		f, skipped, err := wire.ReadFrameFunc(s.conn, frameLimit)
		if errors.Is(err, wire.ErrTooLarge) {
			s.abort(tooLarge(f.Type, err))
		}
		if err != nil {
			s.drain()
			s.fail(nil)
			break
		}
		if emsg := tooMany(f); emsg != nil {
			s.abort(emsg)
			continue
		}
		s.dispatchMu.Lock()
		if s.isClosing() {
			s.dispatchMu.Unlock()
			continue // fail has ended the reads
		}
		var emsg *wire.ErrorMsg
		switch f.Type {
		case wire.TStats: // in any state, of any session
			emsg = s.onStats(f)
		case wire.TLog, wire.TSample: // likewise
			s.onHistory(f, skipped)
		default:
			emsg = dispatch(f)
		}
		s.dispatchMu.Unlock()
		if emsg != nil {
			s.abort(emsg)
		}
	}
	s.wg.Wait()
	// The span ends with the connection; a lease the session leaves in its
	// grace (parallelEnded) holds it until the lease is claimed or lapses.
	reason, failed := s.endReason()
	defer s.trace.end(s.srv.cfg.Segment.Now(), reason, failed)
	if s.rep != nil {
		s.parallelEnded()
		return
	}
	s.endPressure()
	s.flushOutputs()
	defer func() { go s.run.settleEnded(s.node) }()
	s.run.mu.Lock()
	if s.node.sess == s {
		s.node.sess, s.node.ended = nil, true
		s.node.cleanEnd = s.final == nil && !s.shimFailed
	}
	// The attempt of a complete node has ended for good: its logs are
	// merged (a session of an attempt found complete at HELLO too).
	done := !s.run.dropped && (s.completed || nodeDoneLocked(s.node))
	s.run.mu.Unlock()
	if done {
		s.srv.hist.endMerge(s.histKey())
	}
}

// flushOutputs makes durable what the node's live session delivered, once
// it has ended, rather than after the segment age: the status then shows
// the attempt's whole progress as soon as it shows the session ended, which
// is when the operator's restart rule reads it. Failures leave the bytes
// buffered for the flusher; a closed log (shutdown, fencing) ends the
// flush. Sessions ended by Shutdown are not flushed: it closes the logs as
// they are.
func (s *session) flushOutputs() {
	s.srv.mu.Lock()
	closed := s.srv.closed
	s.srv.mu.Unlock()
	if closed {
		return
	}
	s.run.mu.Lock()
	var logs []*stream.Log
	if s.node.sess == s && !s.run.dropped {
		for _, st := range s.node.outputs {
			if st.log != nil {
				logs = append(logs, st.log)
			}
		}
	}
	s.run.mu.Unlock()
	if len(logs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.srv.cfg.writeTimeout)
	defer cancel()
	for _, l := range logs {
		_ = l.Flush(ctx)
	}
}

func (s *session) isClosing() bool {
	select {
	case <-s.closing:
		return true
	default:
		return false
	}
}

// fail starts closing the session: msg, if not nil, is written as the last
// frame; otherwise the connection is closed at once. Only the first call
// acts.
func (s *session) fail(msg *wire.ErrorMsg) {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.isClosing() {
		return
	}
	s.final = msg
	close(s.closing)
	s.cancel()
	if msg == nil {
		_ = s.conn.Close()
		return
	}
	_ = s.conn.SetWriteDeadline(time.Now().Add(finalTimeout))
	// The reader lets go of a frame that has arrived in part, and drains.
	_ = s.conn.SetReadDeadline(time.Now())
}

// inboundBytes is the most one connection holds of the frame being read, with
// what is decoded from it: the largest LOG or SAMPLE, which is not decoded
// here, or a DATA or STATS frame. A CHECKPOINT with its state decoded takes
// more; the state is counted with the others of its node (checkpointCopies).
const inboundBytes = 512 << 10

// frameLimit is the largest frame of type t a session takes. Each is above
// what a shim of any release sends:
//
//   - DATA has at most 256 KiB of a stream.
//   - A CHECKPOINT has a state of at most MaxStateBytes as it arrives, and a
//     number for every port.
//   - ERROR and BATCH_FAILED quote the program, without a bound; what is beyond
//     the limit is cut off, as they are kept much shorter.
//   - LOG and SAMPLE beyond the limit are dropped and counted (onHistory).
//   - The others have a few numbers, and one for every port.
func frameLimit(t wire.Type) wire.Limit {
	switch t {
	case wire.TData:
		return wire.Limit{Max: deliveryChunk + wire.DataHeaderLen}
	case wire.TCheckpoint:
		return wire.Limit{Max: stream.MaxStateBytes + 64<<10}
	case wire.TError, wire.TBatchFailed:
		return wire.Limit{Max: 64 << 10, Clip: 32 << 10}
	case wire.TLog, wire.TSample:
		return wire.Limit{Max: maxHistoryFrame, Skip: true}
	case wire.TStats:
		return wire.Limit{Max: maxStatsBytes}
	}
	return wire.Limit{Max: 64 << 10}
}

// tooLarge is the ERROR for a frame of type t that exceeds its limit.
func tooLarge(t wire.Type, err error) *wire.ErrorMsg {
	if t == wire.TCheckpoint {
		return errMsg(wire.KindBadControl, "checkpoint: %v", err)
	}
	return errMsg(wire.KindProtocol, "frame of type %d: %v", t, err)
}

// maxMembers bounds the structural commas of a frame, and so the elements and members it
// decodes to, each of which takes more memory than the few bytes it is sent as:
// 64 KiB of them would take more than inboundBytes. The most a shim sends:
//
//   - STATS 771: 257 metrics (256 names and the count of those dropped) of 3
//     members, and the bytes replayed;
//   - READY 259: a number for each of 255 ports, and 5 members of Held;
//   - CHECKPOINT 254 in out, the only part that counts when there are more in
//     all, which its state may have;
//   - COMMIT 255;
//   - any other, a few.
const maxMembers = 1024

// commas counts the commas of every value decoded into it.
type commas int

func (c *commas) UnmarshalJSON(p []byte) error {
	*c += commas(structuralCommas(p))
	return nil
}

// structuralCommas counts the commas of the JSON p outside its strings.
func structuralCommas(p []byte) (n int) {
	inside := false
	for i := 0; i < len(p); i++ {
		switch c := p[i]; {
		case c == '"':
			inside = !inside
		case inside && c == '\\':
			i++ // what it escapes
		case !inside && c == ',':
			n++
		}
	}
	return n
}

// tooMany refuses a frame of more than maxMembers. The state of a CHECKPOINT,
// which is kept as it is, does not count; nor do the frames that are not decoded
// here, or are one message.
func tooMany(f wire.Frame) *wire.ErrorMsg {
	switch f.Type {
	case wire.TData, wire.TLog, wire.TSample, wire.TError, wire.TBatchFailed:
		return nil
	}
	n, kind := structuralCommas(f.Payload), wire.KindProtocol
	if n > maxMembers && f.Type == wire.TCheckpoint {
		var ck struct {
			Out commas `json:"out"`
		}
		if err := json.Unmarshal(f.Payload, &ck); err != nil {
			return errMsg(wire.KindProtocol, "%v", err)
		}
		n, kind = int(ck.Out), wire.KindBadControl
	}
	if n <= maxMembers {
		return nil
	}
	return errMsg(kind, "frame of type %d with %d members; at most %d", f.Type, n, maxMembers)
}

// drain reads and drops what the peer still sends once the session is closing
// with an ERROR, so that the peer gets it, until the peer closes or the time
// for both is over.
func (s *session) drain() {
	if s.isClosing() && s.final != nil {
		_ = s.conn.SetReadDeadline(time.Now().Add(2 * finalTimeout))
		_, _ = io.Copy(io.Discard, s.conn)
	}
}

// abort records msg as the attempt's last error and closes the session
// with it.
func (s *session) abort(msg *wire.ErrorMsg) {
	s.run.mu.Lock()
	current := s.node.attempt == s.id.Attempt
	if p := s.node.par; p != nil {
		current = p.sessions[s.id.Slot] == s
	}
	if current && !s.isClosing() {
		s.node.lastErr = msg
	}
	s.run.mu.Unlock()
	s.fail(msg)
}

// quiesce closes the session with msg and returns once no frame of it is
// being acted on, so it can no longer touch the node's logs.
func (s *session) quiesce(msg *wire.ErrorMsg) {
	s.fail(msg)
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
}

// enqueue queues f for writing in order; false if the session is closing
// instead.
func (s *session) enqueue(f wire.Frame) bool {
	select {
	case s.out <- f:
		return true
	case <-s.closing:
		return false
	}
}

// sendCtl queues a control frame, replacing an unwritten one of the same
// type and port.
func (s *session) sendCtl(msg any) {
	f, err := wire.Encode(msg)
	if err != nil {
		return
	}
	k := ctlKey{f.Type, f.Payload[0]}
	s.ctlMu.Lock()
	if _, ok := s.ctl[k]; !ok {
		s.ctlOrder = append(s.ctlOrder, k)
	}
	s.ctl[k] = f
	s.ctlMu.Unlock()
	select {
	case s.ctlWake <- struct{}{}:
	default:
	}
}

func (s *session) takeCtl() []wire.Frame {
	s.ctlMu.Lock()
	defer s.ctlMu.Unlock()
	fs := make([]wire.Frame, 0, len(s.ctlOrder))
	for _, k := range s.ctlOrder {
		fs = append(fs, s.ctl[k])
	}
	clear(s.ctl)
	s.ctlOrder = s.ctlOrder[:0]
	return fs
}

// writer writes queued frames: ordered ones first, then pending controls.
// A peer that does not take a frame within writeTimeout is disconnected.
func (s *session) writer() {
	defer s.wg.Done()
	defer s.finish()
	for {
		select {
		case f := <-s.out:
			if !s.write(f) {
				return
			}
		case <-s.ctlWake:
		case <-s.closing:
			return
		}
		for drained := false; !drained; {
			select {
			case f := <-s.out:
				if !s.write(f) {
					return
				}
			default:
				drained = true
			}
		}
		if h := s.srv.cfg.writerHook; h != nil {
			h()
		}
		for _, f := range s.takeCtl() {
			if !s.write(f) {
				return
			}
		}
	}
}

func (s *session) write(f wire.Frame) bool {
	s.closeMu.Lock()
	if s.isClosing() {
		s.closeMu.Unlock()
		return false
	}
	_ = s.conn.SetWriteDeadline(time.Now().Add(s.srv.cfg.writeTimeout))
	s.closeMu.Unlock()
	if err := wire.WriteFrame(s.conn, f); err != nil {
		s.fail(nil)
		return false
	}
	if f.Type == wire.TData {
		<-s.chunks
	}
	return true
}

// finish writes the closing ERROR, if any, then half-closes the connection
// and lets the reader drain the peer's frames for finalTimeout. A closing
// ERROR that is a loss is logged first (logLost): every final ERROR leaves
// here, once per session, so every session answered a loss writes its line,
// whichever goroutine met the loss, and one closed for another reason
// (fenced, superseded, shutdown, a retryable error) writes none, even if a
// loss was met after it began closing.
func (s *session) finish() {
	<-s.closing
	if s.final == nil {
		_ = s.conn.Close()
		return
	}
	if _, lost := s.lostMsgs.Load(s.final); lost {
		where := "session"
		if s.helloAnswer.Load() == s.final {
			where = "HELLO"
		}
		s.logLost(where, s.final)
	}
	if f, err := wire.Encode(s.final); err == nil {
		_ = wire.WriteFrame(s.conn, f)
	}
	if cw, ok := s.conn.(interface{ CloseWrite() error }); ok { // TCP or TLS
		_ = cw.CloseWrite()
		_ = s.conn.SetReadDeadline(time.Now().Add(finalTimeout))
		return
	}
	_ = s.conn.Close()
}

// bounded runs a HELLO's work f, which holds the node's helloMu, with
// every store call it makes under one context bounded by StoreBound (see
// storeCtx): a stalled store ends the HELLO with ERROR{store}, which the
// shim retries, instead of holding the lock.
func (s *session) bounded(f func() *wire.ErrorMsg) *wire.ErrorMsg {
	ctx, cancel := context.WithTimeout(s.ctx, s.srv.cfg.StoreBound)
	s.hctx = ctx
	defer func() {
		s.hctx = nil
		cancel()
	}()
	return f()
}

// storeCtx is the context of a store call: the HELLO's bounded context
// during the HELLO, else the session's.
func (s *session) storeCtx() context.Context {
	if s.hctx != nil {
		return s.hctx
	}
	return s.ctx
}

// logLost logs that the session is answered with a final loss, emsg (made
// by lostMsg), where: "HELLO" for the answer to its HELLO, "session" for a
// loss met later. Called by finish only, for the session's final ERROR; the
// CompareAndSwap keeps it to one line per session regardless. The line
// holds the run, the node, the attempt, the stream and the whole
// message. The node's pod may be gone before anyone reads its log,
// Run.status keeps only the first 256 bytes of the reason, and no metric
// names a loss; a loss is final (the node and its run fail), so this
// cannot flood. Retryable answers are never logged here: their shims
// retry, and a line per retry would.
func (s *session) logLost(where string, emsg *wire.ErrorMsg) {
	if !s.lostLogged.CompareAndSwap(false, true) {
		return
	}
	s.srv.cfg.Logf("run %s/%s (%s): node %s, attempt %d, stream %s: %s %s (sent as %s): %s",
		s.id.Namespace, s.id.RunUID, s.run.topo.Run, s.id.Node, s.id.Attempt, s.lostStreamName(),
		where, lostLogPhrase, emsg.Kind, emsg.Message)
}

// lostStreamName is the stream the session's loss concerns: the one its
// site named (lostMsgOn), else every stream of the node, its outputs and
// its input, whose Log this process holds as lost, else "unknown".
func (s *session) lostStreamName() string {
	if v, ok := s.lostStream.Load().(string); ok {
		return v
	}
	var lost []string
	r := s.run
	r.mu.Lock()
	sts := append([]*streamState(nil), s.node.outputs...)
	if in := s.node.spec.Input; in != nil {
		if p := r.nodes[in.Node]; p != nil {
			for _, st := range p.outputs {
				if st.key.Port == in.Port {
					sts = append(sts, st)
				}
			}
		}
	}
	logs := make([]*stream.Log, len(sts))
	for i, st := range sts {
		logs[i] = st.log
	}
	r.mu.Unlock()
	for i, l := range logs {
		if l != nil && l.Lost() != nil {
			lost = append(lost, sts[i].key.Node+"/"+sts[i].key.Port)
		}
	}
	if len(lost) == 0 {
		return "unknown"
	}
	return strings.Join(lost, ",")
}

// abortLost ends the session with a final loss on stream; finish logs it
// (logLost) if it is the session's final ERROR.
func (s *session) abortLost(stream, format string, args ...any) {
	s.abort(s.lostMsgOn(stream, format, args...))
}

// logErr maps a log error to the ERROR for the shim. It logs nothing. ErrFenced first fences
// the whole run.
//
// A contradicted trim marker (stream.ErrContradicted) is final: the stream
// is lost, the node fails for good with the final kind lost (protocol to a
// shim without the feature) and the run is not fenced (this process still
// owns it; the Log is lost, so nothing more is written to the stream).
// Every other reason a stream does not build or open (a gap, a segment
// where the view does not expect it, a marker that cannot be read) stays
// the retryable store error: a listing taken while another owner is
// mid-write may show it and the next listing may not, and a healthy run
// must not fail for good on it.
func (s *session) logErr(err error) *wire.ErrorMsg {
	switch {
	case errors.Is(err, stream.ErrContradicted):
		return s.lostMsg("%v", err)
	case errors.Is(err, stream.ErrSealRefused):
		r := s.run
		r.srv.cfg.Logf("run %s/%s: %v; the run is fenced on this coordinator", r.key.ns, r.key.uid, err)
		r.fence()
		return errMsg(wire.KindNotOwner, "%v", err)
	case errors.Is(err, stream.ErrFenced):
		s.run.fence()
		return errMsg(wire.KindNotOwner, "%v", err)
	case errors.Is(err, stream.ErrSuperseded):
		return errMsg(wire.KindSuperseded, "%v", err)
	case errors.Is(err, stream.ErrSealed):
		return errMsg(wire.KindProtocol, "stream sealed: %v", err)
	case errors.Is(err, stream.ErrOffset):
		return errMsg(wire.KindProtocol, "%v", err)
	default:
		return errMsg(wire.KindStore, "%v", err)
	}
}

// sleep waits d between retries, or less if ctx ends first; it reports
// whether ctx is still live. An injected Config.Sleep runs on its own
// goroutine so that ctx can end the wait.
func (s *Server) sleep(ctx context.Context, d time.Duration) bool {
	f := s.cfg.Sleep
	if f == nil {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return ctx.Err() == nil
		case <-ctx.Done():
			return false
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f(d)
	}()
	select {
	case <-done:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}
