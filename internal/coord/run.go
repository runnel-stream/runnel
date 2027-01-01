package coord

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// runKey identifies a run.
type runKey struct{ ns, uid string }

// runState is the in-memory state of one run: its nodes, their output
// streams and the consumers reading each stream.
type runState struct {
	srv *Server
	key runKey
	// topo is the run's topology as loaded; never changed.
	topo RunTopology
	// mx labels the run's metrics (nil: none are recorded); loadedAt is
	// when it was loaded, by the server's clock.
	mx       *runMx
	loadedAt time.Time
	// room is what the run holds of the memory budget; set before the run
	// is added to the server, never replaced.
	room *roomAccount
	// trace is what the run's session spans share; nil: they are not
	// exported.
	trace *runTrace

	mu      sync.Mutex
	nodes   map[string]*nodeState
	dropped bool // fenced or shut down; the state must not be used further
	torn    bool // dropped, and its logs and workers have stopped (tornDown)
	// reports counts the ReplicaFailed calls on a run loaded for them
	// (roomAccount.borrowed).
	reports int
	// evicted is closed once an eviction has removed the run from the
	// server; nil until evict is called.
	evicted chan struct{}
	// live counts the run's sessions; idleSince is the newest activity
	// on the run (see Config.IdleEvict).
	live      int
	idleSince time.Time
	// janitor cleans the run's objects in the background; drop stops it.
	janitor *janitor
}

// nodeState is one node of a run. Fields below helloMu are guarded by
// runState.mu.
type nodeState struct {
	spec    NodeSpec
	outputs []*streamState // outputs[i] is port ID i+1
	input   *streamState   // the stream the node reads; nil without input
	cons    *consumer      // the node's entry in input.consumers
	mx      *nodeMx        // labels the node's metrics; nil: none
	// helloMu serialises HELLO handling for the node.
	helloMu sync.Mutex
	// helloGen counts the starts and ends of the node's HELLOs (odd: one
	// is running), for the janitor, which drops a decision about the
	// node's checkpoints during which a HELLO ran.
	helloGen atomic.Uint64

	attempt int      // newest attempt seen; 0 none
	sess    *session // live session of the newest attempt
	ended   bool     // the newest attempt's last session ended
	// cleanEnd: that session ended without an ERROR in either direction.
	cleanEnd bool
	lastErr  *wire.ErrorMsg
	ckpt     *checkpoints // checkpoint mode: accepted checkpoints of the newest attempt
	// lastCkpt is when this process last stored a checkpoint of the node.
	lastCkpt time.Time
	// par is set for a parallel node, whose sessions are several (one per
	// replica slot): sess, ended, cleanEnd and ckpt are then unused, and
	// attempt is the newest attempt of any slot.
	par *parallelNode
}

// streamState is one output port's stream. Fields below id are guarded by
// runState.mu.
type streamState struct {
	key  stream.Key
	id   uint8
	mode stream.Mode // the producing node's mode
	mx   *streamMx   // labels the stream's metrics; nil: none

	// log is nil until a HELLO of the producer or of a consumer opens it;
	// both use the same Log.
	log *stream.Log
	// liveEpoch is the epoch this process started or resumed on log; 0 none.
	liveEpoch int
	// started: liveEpoch was started (not resumed) here, at startedAt.
	started   bool
	startedAt uint64

	consumers []*consumer
	limit     uint64 // last granted window limit
	granted   bool
	// loan is what the stream holds beyond its reservation (loan.go), nil:
	// nothing. returning: it is being given back. idleSince is when the stream
	// last had no small segment buffered; askAt when it may ask for a loan
	// again. Both by the wall clock.
	loan      *loan
	returning bool
	idleSince time.Time
	loanFrom  uint64 // durable when loan was made
	askAt     time.Time
	subs      map[int]chan struct{} // woken when a consumer changes
	nextSub   int
	// pressReason is why the producer's live session has no credit since
	// pressSince ("": it has; see pressLocked).
	pressReason string
	pressSince  time.Time
}

// consumer is a node reading a stream through a topology edge.
type consumer struct {
	node  string
	mx    *consumerMx // labels the edge's metrics; nil: none
	limit uint64      // lag limit; 0 = unlimited
	// position is the offset below which the node's newest attempt has
	// confirmed consuming its input.
	position uint64
	// finished: the newest attempt sent its input EOS; it no longer lags.
	finished bool
	// start is where the newest attempt's input began in this process.
	start uint64
	// readErr is the newest failed input read of the live session; empty
	// once a read succeeds.
	readErr string
	// unthrottled: the node is parallel and a running batch waits for input
	// not yet released (the rest of its last record); the lag limit does
	// not hold the producer back for it meanwhile.
	unthrottled bool
}

// newRun builds the state of a run from its topology.
func newRun(srv *Server, t RunTopology) (*runState, error) {
	r := &runState{srv: srv, key: runKey{t.Namespace, t.RunUID}, topo: t, nodes: map[string]*nodeState{},
		idleSince: srv.cfg.idleNow(), mx: srv.cfg.Metrics.forRun(t), loadedAt: srv.cfg.Segment.Now(),
		trace: newRunTrace(srv.cfg.Tracer, t)}
	r.janitor = newJanitor(r)
	for _, spec := range t.Nodes {
		if !SafeName(spec.ID) {
			return nil, fmt.Errorf("coord: run %s/%s: invalid node id %q", t.Namespace, t.RunUID, spec.ID)
		}
		if _, dup := r.nodes[spec.ID]; dup {
			return nil, fmt.Errorf("coord: run %s/%s: duplicate node %q", t.Namespace, t.RunUID, spec.ID)
		}
		switch p := spec.Parallel; {
		case p != nil && spec.Mode != "":
			return nil, fmt.Errorf("coord: run %s/%s: node %q: a parallel node has no mode, got %q", t.Namespace, t.RunUID, spec.ID, spec.Mode)
		case p != nil && spec.Input == nil:
			return nil, fmt.Errorf("coord: run %s/%s: node %q: a parallel node needs an input", t.Namespace, t.RunUID, spec.ID)
		case p != nil && len(spec.Outputs) == 0:
			return nil, fmt.Errorf("coord: run %s/%s: node %q: a parallel node needs at least one output", t.Namespace, t.RunUID, spec.ID)
		case p != nil && (p.MaxReplicas < 1 || p.BatchBytes == 0):
			return nil, fmt.Errorf("coord: run %s/%s: node %q: parallel maxReplicas %d and batchBytes %d must be positive", t.Namespace, t.RunUID, spec.ID, p.MaxReplicas, p.BatchBytes)
		case p != nil:
		case spec.Mode == stream.ModeReplay, spec.Mode == stream.ModeCheckpoint, spec.Mode == stream.ModeAtomic:
		default:
			return nil, fmt.Errorf("coord: run %s/%s: node %q: unknown mode %q", t.Namespace, t.RunUID, spec.ID, spec.Mode)
		}
		if len(spec.Outputs) == 0 && spec.Input == nil {
			return nil, fmt.Errorf("coord: run %s/%s: node %q has neither input nor outputs", t.Namespace, t.RunUID, spec.ID)
		}
		if len(spec.Outputs) > math.MaxUint8 {
			return nil, fmt.Errorf("coord: run %s/%s: node %q: too many outputs", t.Namespace, t.RunUID, spec.ID)
		}
		n := &nodeState{spec: spec, mx: r.mx.node(spec.ID)}
		seen := map[string]bool{}
		for i, port := range spec.Outputs {
			if !SafeName(port) || seen[port] {
				return nil, fmt.Errorf("coord: run %s/%s: node %q: invalid or duplicate port %q", t.Namespace, t.RunUID, spec.ID, port)
			}
			seen[port] = true
			n.outputs = append(n.outputs, &streamState{
				key:  stream.Key{Namespace: t.Namespace, RunUID: t.RunUID, Node: spec.ID, Port: port},
				id:   uint8(i + 1),
				mode: spec.Mode,
				mx:   r.mx.stream(spec.ID, port),
			})
		}
		if spec.Parallel != nil {
			n.par = newParallel(r, n)
		}
		r.nodes[spec.ID] = n
	}
	for _, spec := range t.Nodes {
		in := spec.Input
		if in == nil {
			continue
		}
		if in.Node == spec.ID {
			return nil, fmt.Errorf("coord: run %s/%s: node %q reads its own output", t.Namespace, t.RunUID, spec.ID)
		}
		st := r.stream(in.Node, in.Port)
		if st == nil {
			return nil, fmt.Errorf("coord: run %s/%s: node %q reads unknown port %s/%s", t.Namespace, t.RunUID, spec.ID, in.Node, in.Port)
		}
		limit := srv.cfg.DefaultLagLimit
		if in.LagLimit != nil {
			limit = *in.LagLimit
		}
		c := &consumer{node: spec.ID, limit: limit, mx: r.mx.consumer(in.Node, in.Port, spec.ID)}
		st.consumers = append(st.consumers, c)
		n := r.nodes[spec.ID]
		n.input, n.cons = st, c
	}
	return r, nil
}

// stream returns the stream of node's output port, or nil.
func (r *runState) stream(node, port string) *streamState {
	n := r.nodes[node]
	if n == nil {
		return nil
	}
	for _, st := range n.outputs {
		if st.key.Port == port {
			return st
		}
	}
	return nil
}

// updateConsumer records the read position of consumer on producer's port
// and whether it has finished, waking the producer's window computation.
func (r *runState) updateConsumer(producer, port, consumer string, position uint64, finished bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.stream(producer, port)
	if st == nil {
		return
	}
	for _, c := range st.consumers {
		if c.node == consumer {
			c.position, c.finished = position, finished
		}
	}
	st.wakeLocked()
}

// wakeLocked signals the subscribers of st's consumer changes.
func (st *streamState) wakeLocked() {
	for _, ch := range st.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// subscribeConsumers returns a channel signalled when a consumer of st
// changes.
func (r *runState) subscribeConsumers(st *streamState) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if st.subs == nil {
		st.subs = map[int]chan struct{}{}
	}
	id := st.nextSub
	st.nextSub++
	st.subs[id] = ch
	return ch, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(st.subs, id)
	}
}

// throttledLocked reports whether any unfinished consumer lags more than its
// limit behind released.
func (st *streamState) throttledLocked(released uint64) bool {
	for _, c := range st.consumers {
		if c.finished || c.limit == 0 || c.unthrottled {
			continue
		}
		if released > c.position && released-c.position > c.limit {
			return true
		}
	}
	return false
}

// grantLocked returns the window limit for a producer at durable: durable +
// window, never lower than before, held at its last value while the stream
// is throttled.
func (st *streamState) grantLocked(durable, released, window uint64) uint64 {
	want := durable + window
	if want < durable {
		want = math.MaxUint64
	}
	switch {
	case !st.throttledLocked(released):
		if !st.granted || want > st.limit {
			st.limit = want
		}
	case !st.granted:
		st.limit = durable
	}
	st.granted = true
	return st.limit
}

// status returns node's status; ok is false before its first HELLO.
func (r *runState) status(node string) (NodeStatus, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.statusLocked(node)
}

// statuses returns the status of every node that has seen a HELLO.
func (r *runState) statuses() map[string]NodeStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]NodeStatus{}
	for id := range r.nodes {
		if st, ok := r.statusLocked(id); ok {
			out[id] = st
		}
	}
	return out
}

func (r *runState) statusLocked(node string) (NodeStatus, bool) {
	n := r.nodes[node]
	if n == nil || n.attempt == 0 {
		return NodeStatus{}, false
	}
	if n.par != nil {
		return n.par.statusLocked(), true
	}
	st := NodeStatus{Attempt: n.attempt, Connected: n.sess != nil, LastError: n.lastErr,
		LastCheckpoint: n.lastCkpt}
	allSealed := true
	for _, s := range n.outputs {
		ps := PortStatus{Name: s.key.Port}
		if s.log != nil {
			ps.Durable, ps.Released, ps.Trimmed = s.log.Durable(), s.log.Released(), s.log.TrimPoint()
			ps.Sealed, _ = s.log.Sealed()
		}
		allSealed = allSealed && ps.Sealed
		st.Ports = append(st.Ports, ps)
	}
	inputDone := true
	if n.cons != nil {
		st.InputPosition, inputDone = n.cons.position, n.cons.finished
		st.InputError = n.cons.readErr
	}
	st.Done = n.ended && n.cleanEnd && allSealed && inputDone
	return st, true
}

// drop marks the run unusable and stops its sessions, checkpoint workers,
// parallel nodes' loops and janitor; each live session, every replica of a
// parallel node included, gets msg (nil: closed quietly), and leases are
// forgotten.
// It returns a channel per worker and loop, closed once it has stopped, and
// the logs, for the caller to wait for and close. Only the first call acts;
// any other returns nil (the first always has the janitor's channel).
func (r *runState) drop(msg *wire.ErrorMsg) ([]<-chan struct{}, []*stream.Log) {
	r.mu.Lock()
	if r.dropped {
		r.mu.Unlock()
		return nil, nil
	}
	r.dropped = true
	var (
		sessions []*session
		workers  []*checkpoints
		stopped  []<-chan struct{}
		logs     []*stream.Log
	)
	for _, n := range r.nodes {
		n.mx.releaseExt()
		if n.sess != nil {
			sessions = append(sessions, n.sess)
		}
		if n.ckpt != nil {
			workers = append(workers, n.ckpt)
			stopped = append(stopped, n.ckpt.done)
		}
		if p := n.par; p != nil {
			for _, s := range p.sessions {
				sessions = append(sessions, s)
			}
			// No lease outlives the run's state: the spans of the sessions
			// that held them are exported.
			for l := range p.leases {
				l.releaseTrace()
			}
			if p.loaded {
				p.cancel()
				stopped = append(stopped, p.stopped)
			}
		}
		for _, st := range n.outputs {
			if st.log != nil {
				logs = append(logs, st.log)
			}
		}
	}
	r.mu.Unlock()
	stopped = append(stopped, r.janitor.stop())
	for _, s := range sessions {
		if msg != nil {
			s.abort(msg)
		} else {
			s.fail(nil)
		}
	}
	for _, w := range workers {
		w.cancel()
	}
	return stopped, logs
}

// supersededHere handles a newer attempt of n (newest, from a listing of
// the store's attempt records) than own, the attempt of n whose output a
// release by a stored checkpoint (what: which release) was about to raise:
// nothing is released. When this process knows newest (it serves it, or a
// HELLO of n is running, which may be newest's own between recording
// itself and closing own's session: a hand-over here), that is all.
// Otherwise newest runs on another coordinator and this process is a stale
// owner beside a live attempt that the store has superseded: the run is
// fenced, and it reports true. The fence drops the run here and the next
// HELLO reloads it from the store; while this process's membership view
// still names it the owner it serves the run again, under the rules that
// refuse the superseded attempt (helloLocked) and hold releases a newer
// recorded attempt forbids (inputSource).
func (r *runState) supersededHere(n *nodeState, own, newest int, what string) bool {
	r.mu.Lock()
	here := n.attempt >= newest || n.helloGen.Load()%2 == 1
	r.mu.Unlock()
	if here {
		return false
	}
	r.srv.cfg.Logf("run %s/%s: attempt %d of %s is superseded by attempt %d recorded in the store: %s is refused and the run fenced on this coordinator",
		r.key.ns, r.key.uid, own, n.spec.ID, newest, what)
	r.fence()
	return true
}

// fence handles stream.ErrFenced: every session of the run gets
// ERROR{not_owner} and the run's in-memory state is dropped. The run is
// forgotten first, so the next HELLO loads it afresh; fence cannot wait for
// the checkpoint workers, as a worker calls it.
func (r *runState) fence() {
	r.srv.forgetRun(r)
	workers, logs := r.drop(&wire.ErrorMsg{Kind: wire.KindNotOwner, Message: "run fenced by another writer"})
	if workers == nil {
		return // dropped before: that call gives the memory back
	}
	for _, l := range logs {
		_ = l.Close()
	}
	go func() {
		for _, done := range workers {
			<-done
		}
		r.tornDown()
	}()
}

// tornDown records that the dropped run's logs and workers have stopped. The
// run's memory goes back to the budget then, or when the last of its sessions
// ends, which may still hold frames and buffers.
func (r *runState) tornDown() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.torn = true
	r.giveBackLocked()
}

func (r *runState) giveBackLocked() {
	if r.torn && r.live == 0 {
		r.srv.budget.close(r.room)
	}
}

// evict drops the run's in-memory state, every live session getting msg,
// then in the background closes its logs without sealing, waits for its
// checkpoint workers and only then removes the run from the server. Until
// then a HELLO meets the dropped state and is answered ERROR{not_owner},
// so a reload never overlaps a write of this state. The returned channel
// is closed once the run is removed; every call returns the same one. The
// run's memory is given back once its sessions have ended too (tornDown).
func (r *runState) evict(msg *wire.ErrorMsg) <-chan struct{} {
	r.mu.Lock()
	if r.evicted != nil {
		ch := r.evicted
		r.mu.Unlock()
		return ch
	}
	ch := make(chan struct{})
	r.evicted = ch
	r.mu.Unlock()
	workers, logs := r.drop(msg)
	go func() {
		defer close(ch)
		for _, l := range logs {
			_ = l.Close()
		}
		for _, done := range workers {
			<-done
		}
		r.srv.forgetRun(r)
		if workers != nil {
			r.tornDown()
		}
	}()
	return ch
}
