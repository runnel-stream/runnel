package coord

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// parallelNode is the state of a parallel node (NodeSpec.Parallel): the
// sessions of its replicas by slot, its batches and the leases on them, and
// one batch.Output per output port. Fields below loadMu are guarded by
// runState.mu. Leases live in memory only; the store holds cuts, parts,
// commit markers and release records (package batch).
//
// One goroutine per node, loop, cuts, hands out leases to waiting sessions,
// ends leases that ran out of time, stores failure records, releases
// committed batches in input order and seals the outputs; it is the only
// writer of cuts, failure records, release records and seals. A second one,
// clean, deletes the parts of executions that lost. A session's reader
// goroutine creates the commit marker and its execution's flusher writes
// the parts.
type parallelNode struct {
	r    *runState
	n    *nodeState
	spec ParallelSpec
	key  batch.Key
	wake chan struct{} // signals loop

	loadMu sync.Mutex // serialises loading

	loaded  bool
	input   stream.Source   // the node's input, set by loading
	outputs []*batch.Output // outputs[i] is port ID i+1, set by loading
	// cuts are the cut batches not yet released on every port, in input
	// order; byStart indexes them.
	cuts        []*cut
	byStart     map[uint64]*cut
	cutEnd      uint64 // end of the last cut
	releasedEnd uint64 // end of the last released batch
	// trimStart is the in-start of the node's trim marker this process's
	// view begins at (0: untrimmed): every batch before it is released and
	// its records gone (adoptTrimLocked).
	trimStart uint64
	// refreshAsked has loop read the node again at its next turn: what this
	// process holds is behind a trim marker (askRefresh).
	refreshAsked bool
	committed    int64 // committed batches, released or not
	// committedBytes is the input committed batches cover.
	committedBytes uint64
	leases         map[*lease]struct{}
	sessions       map[int]*session // live session per slot
	attempts       map[int]int      // newest attempt seen per slot
	waiting        []*session       // sessions that sent Ready, in order
	seqs           map[slotAttempt]seqUse
	// seen records when released input beyond the last cut was first seen,
	// for the batch age.
	seen     []sighting
	starving map[*execution]struct{} // executions waiting for unreleased input
	done     bool                    // input consumed, outputs sealed
	broken   *wire.ErrorMsg          // an Output is inconsistent; nothing more is done
	// exhausted is the first batch found with MaxFailures failures
	// (exhaustLocked): from then on no batch is leased and the node is
	// never done.
	exhausted *cut
	// retryAt delays the next store write of loop after a failure.
	retryAt time.Time
	backoff time.Duration
	// charges are the failure records ReplicaFailed asked for, by pod; each
	// is closed once stored.
	charges map[slotAttempt]chan struct{}
	// recs are the executions of the node with a failure record, stored
	// or pending, that may still decide an answer: every record of a batch
	// not yet released (from the load, refresh and chargeLocked) and, of
	// released batches, only a record written for a pod's death report
	// (pod: true), one whose body was not read (found by the load, so it
	// may be one), and each pod's newest record (a repeated BATCH_FAILED
	// names the pod's newest execution). Any other record of a released
	// batch is forgotten (forgetLocked): a repeat for it finds the batch
	// committed. recsByPod indexes recs by pod.
	recs      map[batch.Execution]*failRec
	recsByPod map[slotAttempt]*podRecs
	// forgotten are the records forgetLocked dropped while a refresh's
	// listing is in flight (listing): that refresh may list them again, and
	// they must not come back as unread. Cleared once its merge is done, so
	// it holds at most the records of the batches released during one
	// refresh.
	forgotten map[batch.Execution]struct{}
	listing   bool
	// state is the node's batches as last read from the store, by the load
	// or a refresh; only loop touches it once the node is loaded. quiet is
	// when this process last stored a commit of the node, loaded it or read
	// it again: BatchRefresh later it is read again (refresh). refreshWait
	// are the channels of refreshNow callers, closed after the next one.
	state       *batch.State
	quiet       time.Time
	refreshWait []chan struct{}
	// lastReleased is the newest released batch, once there is one: the
	// cursor of the retained state (retainLocked).
	lastReleased batch.Range
	// refreshes counts the refreshes that read the store and retained the
	// entries the state kept after the last one; for tests.
	refreshes, retained int
	// extra is how many working replicas beyond the first the node has
	// reserved memory for (budget.go); noRoom: a replica waits for memory,
	// so loop looks again after roomRetry; noRoomLogged: that was logged.
	extra int
	conns int // connections beyond the first with memory reserved
	// empty are the attempts whose last READY held no batch, until they are
	// handed one.
	empty                map[slotAttempt]bool
	noRoom, noRoomLogged bool
	// flushers are the running flushers by the execution whose parts they
	// write; clean waits for them before deleting that execution's parts.
	flushers map[execKey]map[*execution]struct{}
	// cleanQ are the losing executions of batches committed here, to be
	// deleted by clean; sweep are the losers a load found, deleted one batch
	// per sweepInterval from nextSweep on.
	cleanQ    []execKey
	sweep     [][]execKey
	nextSweep time.Time
	cleanWake chan struct{}

	ctx     context.Context // ends when the run is dropped
	cancel  context.CancelFunc
	wg      sync.WaitGroup // loop and its signal forwarders
	stopped chan struct{}  // closed once wg is done
}

// cut is one cut batch.
type cut struct {
	batch.Range
	committed bool
	commit    *batch.Commit // the winner, once read or written here
	lease     *lease
	// failed are the executions with a failure record, stored or pending;
	// each channel is closed once its record is stored. pending are the
	// records loop is to store, oldest first; the batch is not leased while
	// there are any.
	failed  map[batch.Execution]chan struct{}
	pending []pendingFailure
	// message is the newest failure's message this process knows; msgRead:
	// it is known or a record was read for it.
	message string
	msgRead bool
	// heldUntil holds back every batch that was cut but not committed when
	// the node was loaded, for its holder to claim it.
	heldUntil time.Time
	// execs are the executions this process knows on the batch (leased,
	// restored, or with parts when loaded), for cleanup once it commits;
	// started those that have parts.
	execs   map[batch.Execution]struct{}
	started map[batch.Execution]struct{}
	cleaned bool // its losers were queued for deletion
}

// failRec is a failure record of an execution: its batch, a channel closed
// once it is stored, and whether it was written for a pod's death report
// (Failure.Pod), as far as this process knows.
type failRec struct {
	start uint64
	done  chan struct{}
	pod   podFlag
}

// podRecs are the records of one pod kept in recs, and the pod's newest
// record (the highest Seq), which stays in recs.
type podRecs struct {
	execs  map[batch.Execution]struct{}
	newest batch.Execution
}

// podFlag is what is known of a record's Failure.Pod.
type podFlag int8

const (
	podUnread podFlag = iota // found by listing; its body was not read
	podNo
	podYes
)

func podFlagOf(pod bool) podFlag {
	if pod {
		return podYes
	}
	return podNo
}

// pendingFailure is a failure record to store; done is closed once stored.
type pendingFailure struct {
	f    batch.Failure
	done chan struct{}
}

// execKey is one execution of the batch at start.
type execKey struct {
	start uint64
	e     batch.Execution
}

// addExec adds e to the set *m, making it first if needed.
func addExec(m *map[batch.Execution]struct{}, e batch.Execution) {
	if *m == nil {
		*m = map[batch.Execution]struct{}{}
	}
	(*m)[e] = struct{}{}
}

// stored is the channel of a failure record that is already stored.
var stored = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// lease is a batch handed to a replica's execution.
type lease struct {
	c     *cut
	e     batch.Execution
	sess  *session  // nil once the session ended
	since time.Time // when the batch was handed out
	ended time.Time // when sess ended; the grace runs from here
	// trace is the span of the session that held the lease, while the
	// lease is in its grace; it holds the span from being exported.
	trace *sessionTrace
}

// releaseTrace lets go of the span l holds in its grace, if any. The
// caller holds runState.mu.
func (l *lease) releaseTrace() {
	if t := l.trace; t != nil {
		l.trace = nil
		t.release()
	}
}

type slotAttempt struct{ slot, attempt int }

// seqUse is the newest execution number a slot's attempt used, and for
// which batch. idle: the attempt showed it no longer holds that batch (a
// plain Ready after it, or its Held claim answered DROP), so a failure of
// the pod is not charged to it.
type seqUse struct {
	seq, start uint64
	idle       bool
}

// sighting: released input up to off was first seen at at.
type sighting struct {
	off uint64
	at  time.Time
}

// replica is a parallel node's session state. Fields are guarded by
// runState.mu.
type replica struct {
	kick     chan struct{} // signals replicaLoop
	waiting  bool          // in the node's waiting list
	readySeq uint64        // Seq of the Ready that put it there
	lease    *lease        // the lease the session holds
	start    *leaseStart   // a lease to start, for replicaLoop
	ex       *execution    // the running lease's execution
	finish   bool          // the node is done: send Finish
	finished bool          // Finish was queued
	// drop is the session's lease that another execution's commit ended:
	// replicaLoop sends DROP for it.
	drop *lease
	// dropped: the execution of droppedSeq was dropped by the coordinator;
	// its frames still in flight are ignored until the next lease.
	dropped    bool
	droppedSeq uint64
}

// leaseStart is a lease handed to a session, with where its input starts
// and, for a lease restored by a reconnect, the parts durable per port.
type leaseStart struct {
	l     *lease
	from  uint64
	parts [][]batch.Part
}

func newParallel(r *runState, n *nodeState) *parallelNode {
	return &parallelNode{
		r: r, n: n, spec: *n.spec.Parallel,
		key:  batch.Key{Prefix: r.srv.cfg.Prefix, Namespace: r.key.ns, RunUID: r.key.uid, Node: n.spec.ID},
		wake: make(chan struct{}, 1), byStart: map[uint64]*cut{}, leases: map[*lease]struct{}{},
		sessions: map[int]*session{}, attempts: map[int]int{}, seqs: map[slotAttempt]seqUse{}, empty: map[slotAttempt]bool{},
		starving: map[*execution]struct{}{}, charges: map[slotAttempt]chan struct{}{}, recs: map[batch.Execution]*failRec{},
		recsByPod: map[slotAttempt]*podRecs{}, forgotten: map[batch.Execution]struct{}{}, flushers: map[execKey]map[*execution]struct{}{}, cleanWake: make(chan struct{}, 1),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (p *parallelNode) kick() { signal(p.wake) }

func (p *parallelNode) hook(event string, port int) {
	if h := p.r.srv.cfg.batchHook; h != nil {
		h(event, port)
	}
}

// inputFrom is where a batch's input delivery starts: the byte before it.
func inputFrom(start uint64) uint64 { return max(start, 1) - 1 }

// inputSource returns the source of stream st, which a node reads: a
// parallel producer's batch.Output (loading that node), or else the
// producer's log, released as far as its stored checkpoints say for a
// checkpoint-mode producer.
func (s *session) inputSource(st *streamState) (stream.Source, *wire.ErrorMsg) {
	r := s.run
	if up := r.nodes[st.key.Node]; up.par != nil {
		if emsg := s.loadParallel(up); emsg != nil {
			return nil, emsg
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		return up.par.outputs[st.id-1], nil
	}
	l, emsg := s.openLog(st)
	if emsg != nil {
		return nil, emsg
	}
	if st.mode == stream.ModeCheckpoint {
		// What the producer's stored checkpoints released stays released,
		// even before the producer reconnects to this process. Their
		// validity depends on the epoch starts, and the release on Durable:
		// while no session of the producer is live here, another
		// coordinator may have written its streams, so they are brought up
		// to date first.
		prod := r.nodes[st.key.Node]
		live, emsg := s.refreshIdle(prod)
		if emsg != nil {
			return nil, emsg
		}
		// What the producer's next attempt would choose (attempt 0), by
		// the rule its own recovery uses.
		ck, _, newest, emsg := s.latestCheckpoint(prod, 0)
		if emsg != nil {
			return nil, emsg
		}
		// Beside a live session of the producer (live, its attempt) the
		// log was not refreshed: it is that attempt's view. A newer attempt
		// recorded in the store started, or may start, elsewhere: the view
		// may hold the live attempt's bytes beyond where that attempt cut
		// the stream, and the checkpoint chosen from it may be one the live
		// attempt stored after the newer one chose (a zombie's). Nothing is
		// released then. The records were listed after the checkpoints
		// (stream.LatestValidCheckpointRecorded), at no extra request, so
		// when no newer attempt was recorded, a newer attempt recorded
		// later lists the checkpoints after this listing and resumes at or
		// above the chosen one (see supersededHere and saveCheckpoints).
		if live != 0 && newest > live {
			if s.run.supersededHere(prod, live, newest, "a reader's release") {
				return nil, errMsg(wire.KindNotOwner, "run fenced: attempt %d of %s is superseded by attempt %d", live, prod.spec.ID, newest)
			}
			return l, nil
		}
		// Only over a view that holds both the checkpoint's own epoch and
		// the newest recorded attempt's (newest: 0 for a run without
		// records):
		//   - ck.Epoch: beside a live session of the producer here (or when
		//     the refresh skipped for a write in flight) the log is not
		//     refreshed, and if another coordinator ran a newer attempt, the
		//     log lacks that epoch's start and still holds the older
		//     attempt's bytes beyond it, which the store replaced. Every
		//     attempt starts its epoch on each output before it
		//     checkpoints, so a view that knows the epoch has listed its
		//     start.
		//   - newest: an attempt recorded may have chosen before ck was
		//     stored (ck a late checkpoint of an older attempt, a zombie's,
		//     still in the store after the fence) and cut, or be about to
		//     cut, the stream below ck's outs: with its marker not yet in
		//     the store (pending) ck is valid in any view. A view that holds
		//     newest's epoch judged ck against newest's start. An attempt
		//     recorded after this listing lists the checkpoints after it,
		//     so it resumes at or above ck.
		// Otherwise nothing is released now; the release is made by the
		// newer attempt's own start (startEpoch releases its checkpoint
		// over the same log on the coordinator that serves it), or by the
		// next HELLO whose view holds that epoch.
		if ck != nil && max(ck.Epoch, newest) <= l.MaxEpoch() {
			l.Release(ck.Out[st.key.Port])
		}
	}
	return l, nil
}

// refreshIdle refreshes the open output logs of n while no session of n is
// live in this process (see stream.Log.Refresh). Otherwise it refreshes
// nothing and returns the live session's attempt.
func (s *session) refreshIdle(n *nodeState) (live int, emsg *wire.ErrorMsg) {
	r := s.run
	r.mu.Lock()
	var logs []*stream.Log
	if n.sess == nil {
		for _, st := range n.outputs {
			if st.log != nil {
				logs = append(logs, st.log)
			}
		}
	} else {
		live = n.sess.id.Attempt
	}
	r.mu.Unlock()
	for _, l := range logs {
		if err := l.Refresh(s.storeCtx()); err != nil {
			return 0, s.logErr(err)
		}
	}
	return live, nil
}

// loadParallel rebuilds n from the store, once: its batches (batch.Load),
// its outputs (batch.OpenOutput) and their released prefix, which is the
// newest batch every port has a release record of, or else the node's trim
// marker, before which every batch is released; committed batches after
// it are released again by loop, in order. Failure records count again;
// every cut, uncommitted batch is held back for BatchLeaseGrace, for the
// replica that may still be working on it to claim it; losers are queued
// for the sweep; a batch with MaxFailures of them exhausts the node. It
// then starts loop and clean.
func (s *session) loadParallel(n *nodeState) *wire.ErrorMsg {
	r, p := s.run, n.par
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	r.mu.Lock()
	loaded := p.loaded
	r.mu.Unlock()
	if loaded {
		return nil
	}
	src, emsg := s.inputSource(n.input)
	if emsg != nil {
		return emsg
	}
	store := s.srv.cfg.Store
	// Bounded: this runs under the node's helloMu, which every slot of the
	// node shares, so a stalled store must not hold it (the HELLO is
	// answered with the retryable store error and retried).
	ctx, cancel := context.WithTimeout(s.storeCtx(), s.srv.cfg.writeTimeout)
	defer cancel()
	st, err := batch.Load(ctx, store, p.key)
	if err != nil {
		return errMsg(wire.KindStore, "loading batches of %s: %v", n.spec.ID, err)
	}
	outs := make([]*batch.Output, len(n.outputs))
	released := len(st.Cuts) // batches released on every port
	for i, port := range n.spec.Outputs {
		if outs[i], err = batch.OpenOutput(ctx, store, p.key, port, s.srv.cfg.Cache); err != nil {
			return errMsg(wire.KindStore, "opening output %s of %s: %v", port, n.spec.ID, err)
		}
		in, ok := outs[i].Newest()
		if !ok {
			released = 0
			continue
		}
		j := sort.Search(len(st.Cuts), func(j int) bool { return st.Cuts[j].Start >= in })
		if j == len(st.Cuts) || st.Cuts[j].Start != in {
			return errMsg(wire.KindStore, "output %s of %s releases batch %d, which is not cut", port, n.spec.ID, in)
		}
		released = min(released, j+1)
	}

	var subs []func()
	unsubscribe := func() {
		for _, f := range subs {
			f()
		}
	}
	inCh, unsub := src.Subscribe()
	subs = append(subs, unsub)
	consChs := make([]<-chan struct{}, len(n.outputs))
	for i, ost := range n.outputs {
		consChs[i], unsub = r.subscribeConsumers(ost)
		subs = append(subs, unsub)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped {
		unsubscribe()
		return errMsg(wire.KindNotOwner, "run state dropped")
	}
	p.input, p.outputs = src, outs
	now := s.srv.cfg.Segment.Now()
	p.state, p.quiet = st, now
	p.addRecsLocked(st)
	// The outputs, opened after the load, may begin at a newer marker than
	// st (outTrim; adopted below). The committed count starts from that
	// marker's count of the batches before it (0 untrimmed, or for a marker
	// written before the count existed) and adds the committed batches
	// from it on: a trim and a reload do not lower it.
	outTrim, outBatches := st.TrimStart, uint64(0)
	for i, o := range outs {
		if i == 0 || o.TrimStart() < outTrim {
			outTrim, outBatches = o.TrimStart(), o.TrimBatches()
		}
	}
	p.committed = int64(outBatches)
	// Before the trim marker every batch is released and committed.
	p.trimStart, p.releasedEnd, p.cutEnd, p.committedBytes = st.TrimStart, st.TrimStart, st.TrimStart, st.TrimStart
	for i, c := range st.Cuts {
		if st.Committed[c.Start] {
			if c.Start >= outTrim {
				p.committed++
			}
			p.committedBytes += c.End - c.Start
		}
		p.cutEnd = c.End
		if i < released {
			p.releasedEnd, p.lastReleased = c.End, c
			continue
		}
		k := &cut{Range: c, committed: st.Committed[c.Start]}
		for _, e := range st.Failures[c.Start] {
			if k.failed == nil {
				k.failed = map[batch.Execution]chan struct{}{}
			}
			k.failed[e] = stored
		}
		for _, e := range st.Started[c.Start] {
			addExec(&k.execs, e)
			addExec(&k.started, e)
		}
		// A batch is cut only when it is handed out, so every cut,
		// uncommitted batch was leased to someone, who may still be working
		// on it with nothing in the store yet (a worker reading it, output
		// younger than the part age), or may be gone: this process cannot
		// tell. Each is held back for the lease grace, counted from now,
		// for its holder to claim (Ready{Held}, granted at once, parts or
		// none), and is freed early only when ReplicaFailed charges it.
		// Whatever executions have parts or failure records changes
		// nothing: a later holder of a failed batch has no record yet.
		if !k.committed {
			k.heldUntil = now.Add(s.srv.cfg.BatchLeaseGrace)
		}
		p.cuts = append(p.cuts, k)
		p.byStart[c.Start] = k
		p.exhaustLocked(k)
	}
	losers := make([]uint64, 0, len(st.Losers))
	for start := range st.Losers {
		losers = append(losers, start)
	}
	slices.Sort(losers)
	for _, start := range losers {
		var keys []execKey
		for _, e := range st.Losers[start] {
			keys = append(keys, execKey{start, e})
		}
		p.sweep = append(p.sweep, keys)
	}
	if err := p.adoptTrimLocked(outTrim, outBatches); err != nil {
		unsubscribe()
		return errMsg(wire.KindStore, "loading batches of %s: %v", n.spec.ID, err)
	}
	n.cons.position, n.cons.finished = p.releasedEnd, false
	p.retainLocked() // the load's state shrinks to what is not released
	n.input.wakeLocked()
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.stopped = make(chan struct{})
	p.loaded = true
	forward := func(ch <-chan struct{}) {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for {
				select {
				case <-ch:
					p.kick()
				case <-p.ctx.Done():
					return
				}
			}
		}()
	}
	forward(inCh)
	for _, ch := range consChs {
		forward(ch)
	}
	p.wg.Add(2)
	go p.loop()
	go p.clean()
	go func() {
		p.wg.Wait()
		unsubscribe()
		close(p.stopped)
	}()
	p.kick()
	return nil
}

// helloParallel answers the HELLO of a replica: the slot must be in the
// node's range; a newer attempt of the slot supersedes the slot's older
// session and frees its leases at once, a reconnect of the same attempt
// replaces its stale session and leaves its lease to be claimed; an older
// attempt is superseded. Sessions of other slots are untouched. The answer
// names the output ports and the process mode; a node already done is
// told to finish right after.
func (s *session) helloParallel(h *wire.Hello) *wire.ErrorMsg {
	r, n, p := s.run, s.node, s.node.par
	a, slot := s.id.Attempt, s.id.Slot
	if slot < 0 || slot >= p.spec.MaxReplicas {
		// Refused for good, so logged like the authenticator's refusals
		// (quoted, as those are). Slot -1: the pod has no replica label.
		s.srv.cfg.Logf("refused a HELLO: %q", fmt.Sprintf("replica slot %d is outside 0..%d of node %s/%s/%s (attempt %d)",
			slot, p.spec.MaxReplicas-1, r.key.ns, r.key.uid, n.spec.ID, a))
		return errMsg(wire.KindAuth, "replica slot %d is outside 0..%d of node %s", slot, p.spec.MaxReplicas-1, n.spec.ID)
	}
	n.helloMu.Lock()
	defer n.helloMu.Unlock()
	return s.bounded(func() *wire.ErrorMsg { return s.helloParallelLocked(h) })
}

// helloParallelLocked is helloParallel under the node's helloMu, its store
// calls bounded.
func (s *session) helloParallelLocked(h *wire.Hello) *wire.ErrorMsg {
	r, n, p := s.run, s.node, s.node.par
	a, slot := s.id.Attempt, s.id.Slot
	r.mu.Lock()
	dropped := r.dropped
	r.mu.Unlock()
	if dropped {
		return errMsg(wire.KindNotOwner, "run state dropped")
	}
	if emsg := s.loadParallel(n); emsg != nil {
		return emsg
	}

	r.mu.Lock()
	cur := p.attempts[slot]
	switch {
	case r.dropped:
		r.mu.Unlock()
		return errMsg(wire.KindNotOwner, "run state dropped")
	case a < cur:
		r.mu.Unlock()
		return errMsg(wire.KindSuperseded, "attempt %d of slot %d is older than attempt %d", a, slot, cur)
	case p.broken != nil:
		emsg := p.broken
		r.mu.Unlock()
		return emsg
	}
	old := p.sessions[slot]
	var put *session // out, in favour of s
	if now := s.srv.cfg.Segment.Now(); old == nil && !p.reserveConnLocked(slot, now) {
		if h.Reconnect {
			put = p.yieldConnLocked(slotAttempt{slot, a}, now)
		}
		if put == nil {
			r.mu.Unlock()
			return noConnRoom(n)
		}
	}
	p.sessions[slot] = s // before its leases are freed: its connection is kept
	if a > cur {
		for l := range p.leases {
			if l.e.Slot == slot && l.e.Attempt < a {
				p.freeLocked(l) // its pod is gone
			}
		}
	}
	if old != nil {
		p.unwaitLocked(old)
	}
	p.attempts[slot] = a
	n.attempt = max(n.attempt, a)
	done := p.done
	s.rep.finished = done
	r.mu.Unlock()
	p.kick() // freed leases go to waiting replicas without waiting for old
	if put != nil {
		put.quiesce(noConnRoom(n))
	}
	if old != nil {
		if a > cur {
			old.quiesce(errMsg(wire.KindSuperseded, "superseded by attempt %d of slot %d", a, slot))
		} else {
			old.quiesce(nil)
		}
	}

	s.failedAck = wire.HasFeature(h.Features, names.FeatureFailedAck)
	s.giveBack = wire.HasFeature(h.Features, names.FeatureGiveBack)
	ack := &wire.HelloAck{HasInput: true, Parallel: &wire.ParallelAck{Process: p.spec.Process}, Features: helloFeatures()}
	for _, st := range n.outputs {
		ack.Outputs = append(ack.Outputs, wire.PortState{Name: st.key.Port, ID: st.id})
	}
	if emsg := s.enqueueMsg(ack); emsg != nil {
		return emsg
	}
	if done {
		if emsg := s.enqueueMsg(&wire.Finish{}); emsg != nil {
			return emsg
		}
	}
	s.wg.Add(1)
	go s.replicaLoop()
	return nil
}

func noConnRoom(n *nodeState) *wire.ErrorMsg {
	return errMsg(wire.KindNoRoom, "%s: one more replica of node %s cannot connect yet", WaitingForRoom, n.spec.ID)
}

// enqueueMsg encodes msg and queues it in order.
func (s *session) enqueueMsg(msg any) *wire.ErrorMsg {
	f, err := wire.Encode(msg)
	if err != nil {
		return errMsg(wire.KindProtocol, "encoding %T: %v", msg, err)
	}
	s.enqueue(f)
	return nil
}

// parallelEnded records the end of a replica's session, once its
// goroutines have stopped: the slot has no session unless a newer one took
// it, and the session's lease, unless freed or claimed by then, starts its
// grace.
func (s *session) parallelEnded() {
	r, p := s.run, s.node.par
	now := s.srv.cfg.Segment.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.sessions[s.id.Slot] == s {
		delete(p.sessions, s.id.Slot)
	}
	if p.done && !r.dropped {
		// The replica's attempt of a done node has ended for good.
		s.srv.hist.endMerge(s.histKey())
	}
	p.unwaitLocked(s)
	if l := s.rep.lease; l != nil && l.sess == s {
		l.sess, l.ended = nil, now
		if !r.dropped { // a dropped run's leases are never freed
			l.releaseTrace()
			l.trace = s.trace
			s.trace.hold()
		}
	}
	s.rep.lease, s.rep.ex, s.rep.start = nil, nil, nil
	p.settleConnsLocked()
	p.kick()
}

// unwaitLocked removes s from the waiting list.
func (p *parallelNode) unwaitLocked(s *session) {
	if !s.rep.waiting {
		return
	}
	s.rep.waiting = false
	p.waiting = slices.DeleteFunc(p.waiting, func(w *session) bool { return w == s })
}

// recordSeqLocked records that e was used for the batch at start, unless
// a newer Seq of its slot's attempt is known: the record never goes down.
func (p *parallelNode) recordSeqLocked(e batch.Execution, start uint64) {
	k := slotAttempt{e.Slot, e.Attempt}
	switch u, ok := p.seqs[k]; {
	case !ok || e.Seq > u.seq || (e.Seq == u.seq && start != u.start):
		p.seqs[k] = seqUse{seq: e.Seq, start: start}
	}
}

// idleLocked records that slot's attempt holds no batch of execution seq
// (or none at all, any: true): see seqUse.idle.
func (p *parallelNode) idleLocked(k slotAttempt, seq uint64, any bool) {
	if u, ok := p.seqs[k]; ok && (any || u.seq == seq) {
		u.idle = true
		p.seqs[k] = u
	}
}

// freeLocked ends lease l: its batch is free again unless committed.
func (p *parallelNode) freeLocked(l *lease) {
	l.releaseTrace()
	delete(p.leases, l)
	if l.c.lease == l {
		l.c.lease = nil
	}
	p.settleLocked()
	p.settleConnsLocked()
}

// statusLocked is the node's status. The caller holds runState.mu.
func (p *parallelNode) statusLocked() NodeStatus {
	n := p.n
	st := NodeStatus{Attempt: n.attempt, Connected: len(p.sessions) > 0, Done: p.done, LastError: n.lastErr,
		InputPosition: p.releasedEnd, InputError: n.cons.readErr}
	for i, ost := range n.outputs {
		ps := PortStatus{Name: ost.key.Port}
		if p.loaded {
			ps.Durable = p.outputs[i].End()
			ps.Released = ps.Durable
			ps.Trimmed = p.outputs[i].TrimPoint()
			_, _, ps.Sealed = p.outputs[i].Sealed()
		}
		st.Ports = append(st.Ports, ps)
	}
	ps := &ParallelStatus{Committed: p.committed, Busy: []int{}, Connected: []int{}}
	if p.input != nil {
		if rel := p.input.Released(); rel > p.committedBytes {
			ps.Backlog = rel - p.committedBytes
		}
	}
	now := p.r.srv.cfg.Segment.Now()
	var oldest time.Duration
	for l := range p.leases {
		ps.Running++
		if !slices.Contains(ps.Busy, l.e.Slot) {
			ps.Busy = append(ps.Busy, l.e.Slot)
		}
		oldest = max(oldest, now.Sub(l.since))
	}
	ps.OldestRunningSeconds = int64(oldest / time.Second)
	if c := p.worstLocked(); c != nil {
		ps.Worst = &BatchFailure{InputOffset: c.Start, Failures: len(c.failed), Message: c.message}
	}
	if c := p.exhausted; c != nil {
		ps.Exhausted = &BatchFailure{InputOffset: c.Start, Failures: len(c.failed), Message: c.message}
	}
	for slot := range p.sessions {
		ps.Connected = append(ps.Connected, slot)
	}
	slices.Sort(ps.Busy)
	slices.Sort(ps.Connected)
	st.Parallel = ps
	return st
}
