package coord

import (
	"context"
	"errors"
	"sync"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// janitor is a run's background cleaner: it looks for objects of the run
// that no live run can need and queues them on the process's deleter. Each
// rule decides from a fresh listing of the store taken for that decision
// (the rule's own comment says why it is safe). Its duties:
//   - on a kick (a stream was opened, an epoch start became durable): the
//     segments of dead epochs (stream.Log.DeadSegments) of every ordinary
//     output stream this process holds open;
//   - on its timer (Config.TrimInterval): the old checkpoints
//     (stream.CheckpointsToDelete) of every checkpoint-mode node that
//     stored a checkpoint in this process since the last look; and, for a
//     run whose pipeline sets retention.trimConsumed, the consumed input of
//     every trimmable ordinary stream this process holds open, then the
//     records of every parallel node it has loaded (trimPass).
//
// Its goroutine starts at the first kick or stored checkpoint and ends when
// the run is dropped (drop, which fence and evict call): a run's janitor
// never outlives the run's state.
type janitor struct {
	r    *runState
	wake chan struct{}

	mu      sync.Mutex
	started bool
	stopped bool
	// dirty names the checkpoint-mode nodes that stored a checkpoint since
	// their last look (or whose last look decided nothing).
	dirty map[string]bool
	// memos remember, per node, the attempt and outs of stored checkpoints
	// by key (stream.CheckpointMemo, at most janitorMemoKeys each), for
	// cleanup and for the HELLO's choice: only reads are spared, never a
	// listing.
	memos  map[string]*stream.CheckpointMemo
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed when the goroutine has returned
}

func newJanitor(r *runState) *janitor {
	ctx, cancel := context.WithCancel(context.Background())
	return &janitor{r: r, wake: make(chan struct{}, 1), ctx: ctx, cancel: cancel, done: make(chan struct{}),
		dirty: map[string]bool{}, memos: map[string]*stream.CheckpointMemo{}}
}

// janitorMemoKeys is how many checkpoint keys a janitor remembers the
// attempt and outs of, per node: enough for a walk across 16 384
// checkpoints to make progress over HELLOs cut short by their bound. An
// entry is its key (about 90 bytes), the map entry and a map of the outs
// (one entry per port), some 300 bytes with a port or two: about 5 MiB per
// checkpoint-mode node at most, reached only with that many checkpoints
// listed (cleanup keeps the directory short).
const janitorMemoKeys = 16384

// kick asks the janitor for a pass: a stream was opened or an epoch start
// became durable. Kicks coalesce; it never blocks.
func (j *janitor) kick() {
	j.mu.Lock()
	if j.stopped {
		j.mu.Unlock()
		return
	}
	j.startLocked()
	j.mu.Unlock()
	signal(j.wake)
}

// startLocked starts the goroutine unless it runs. The caller holds j.mu.
func (j *janitor) startLocked() {
	if !j.started {
		j.started = true
		go j.loop()
	}
}

// checkpointStored notes that this process stored ck, node's checkpoint
// under key: the node is looked at by the next timed pass. It never
// blocks.
func (j *janitor) checkpointStored(node, key string, ck *stream.Checkpoint) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.stopped {
		return
	}
	j.dirty[node] = true
	j.memoLocked(node).Remember(key, ck)
	j.startLocked()
}

// memo is node's memo (stream.CheckpointMemo).
func (j *janitor) memo(node string) *stream.CheckpointMemo {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.memoLocked(node)
}

// memoLocked is node's memo. The caller holds j.mu.
func (j *janitor) memoLocked(node string) *stream.CheckpointMemo {
	m := j.memos[node]
	if m == nil {
		m = stream.NewCheckpointMemo(janitorMemoKeys)
		j.memos[node] = m
	}
	return m
}

// stop ends the janitor; the returned channel is closed once its
// goroutine has returned (at once when it never started).
func (j *janitor) stop() <-chan struct{} {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.stopped {
		j.stopped = true
		j.cancel()
		if !j.started {
			close(j.done)
		}
	}
	return j.done
}

func (j *janitor) loop() {
	defer close(j.done)
	var tick <-chan time.Time
	if d := j.r.srv.cfg.TrimInterval; d > 0 {
		t := time.NewTicker(d)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-j.ctx.Done():
			return
		case <-j.wake:
			j.pass()
		case <-tick:
			j.checkpointPass()
			j.trimPass()
		}
	}
}

// checkpointPass queues the old checkpoints of every node that stored one
// since its last look. A node whose look decided nothing (a failure, a
// HELLO meanwhile) is looked at again by the next pass.
func (j *janitor) checkpointPass() {
	if !j.r.srv.canTrim() {
		// A coordinator of the previous version may serve the run: it
		// starts attempts without recording them (stream.CheckpointsToDelete).
		// The dirty nodes stay for a later pass.
		return
	}
	j.mu.Lock()
	nodes := j.dirty
	j.dirty = map[string]bool{}
	j.mu.Unlock()
	for node := range nodes {
		if j.ctx.Err() != nil {
			return
		}
		if !j.cleanCheckpoints(node) {
			j.markDirty(node)
		}
	}
}

// cleanCheckpoints queues what stream.CheckpointsToDelete returns for node,
// whose comment says why no live run can need it, and reports whether it
// decided (false: look again later). It decides nothing
//   - while one of the node's logs in this process has an epoch start
//     pending: the HELLO's choice counts that start, which is not in the
//     store, and could fall below the choice made from the store;
//   - while one of the node's logs is fenced (another process owns the
//     run, or the stream is lost: its trim marker is contradicted) or
//     superseded (another writer is live): the store's owner decides, and
//     a lost stream is not cleaned at all (CheckpointsToDelete refuses it
//     too, from the store);
//   - when a HELLO of the node ran during the decision: an attempt that
//     listed the checkpoints before the decision's listing and writes its
//     epoch marker after it may invalidate the choice the decision kept
//     (the one window of the safety argument).
//
// It holds neither the run's lock nor the node's HELLO lock while it
// lists, reads or waits.
func (j *janitor) cleanCheckpoints(id string) bool {
	r := j.r
	var logs []*stream.Log
	r.mu.Lock()
	n, dropped := r.nodes[id], r.dropped
	if n != nil {
		for _, st := range n.outputs {
			if st.log != nil {
				logs = append(logs, st.log)
			}
		}
	}
	r.mu.Unlock()
	if dropped || n == nil {
		return true
	}
	gen := n.helloGen.Load()
	if gen%2 == 1 {
		return false // a HELLO is running
	}
	for _, l := range logs {
		if l.StartPending() || l.Fenced() || l.Superseded() {
			return false
		}
	}
	memo := j.memo(id)
	srv := r.srv
	ctx, cancel := context.WithTimeout(j.ctx, srv.cfg.StoreBound)
	objs, err := stream.CheckpointsToDelete(ctx, srv.cfg.Store, srv.cfg.Prefix, r.key.ns, r.key.uid, id, n.spec.Outputs,
		stream.CheckpointsKept, memo)
	cancel()
	switch {
	case j.ctx.Err() != nil:
		return true
	case err != nil:
		srv.cfg.Logf("run %s/%s: looking for old checkpoints of %s: %v", r.key.ns, r.key.uid, id, err)
		return false
	case n.helloGen.Load() != gen:
		return false
	case !srv.canTrim():
		// The gate closed during the decision (a member of the previous
		// version appeared): it is dropped.
		return false
	}
	for _, o := range objs {
		memo.Forget(o.Key)
	}
	// The job carries the gate as its guard: one that closes while the job
	// waits in the deleter's queue drops it before its next request. A job
	// that fails or is dropped is derived again from the store: the node
	// is looked at again by the next pass.
	j.enqueue(reasonCheckpoint, objs, srv.canTrim, func() { j.markDirty(id) })
	return true
}

// pass queues the dead segments of every ordinary output stream of the run
// this process holds open (a parallel node's outputs are batch records, not
// such streams).
func (j *janitor) pass() {
	r := j.r
	type open struct {
		key stream.Key
		log *stream.Log
	}
	var logs []open
	r.mu.Lock()
	if !r.dropped {
		for _, n := range r.nodes {
			if n.par != nil {
				continue
			}
			for _, st := range n.outputs {
				if st.log != nil {
					logs = append(logs, open{st.key, st.log})
				}
			}
		}
	}
	r.mu.Unlock()
	srv := r.srv
	for _, o := range logs {
		ctx, cancel := context.WithTimeout(j.ctx, srv.cfg.StoreBound)
		dead, err := o.log.DeadSegments(ctx)
		cancel()
		switch {
		case j.ctx.Err() != nil:
			return
		case err != nil:
			srv.cfg.Logf("run %s/%s: looking for dead segments of %s/%s: %v", r.key.ns, r.key.uid, o.key.Node, o.key.Port, err)
		default:
			j.enqueue(reasonEpoch, dead, nil, nil)
		}
	}
}

// trimCandidate is a stream trimPass looks at: its key and log, its
// producer and the nodes that read it.
type trimCandidate struct {
	key       stream.Key
	log       *stream.Log
	producer  *nodeState
	consumers []*nodeState
}

// trimPass trims the consumed input of every trimmable ordinary stream of
// the run this process holds open (design B3), when the run's pipeline sets
// retention.trimConsumed and the trim gate is open: every coordinator of
// the membership records the attempts of checkpoint-mode nodes, and has for
// the settle period (trimGate), which safeOffset's and producerBound's
// arguments rest on. A parallel node's output is not such a stream: its
// records are trimmed after the ordinary streams of the pass
// (trimParallel). Each stream and each parallel node is decided on its own
// (trimStream, trimParallel).
func (j *janitor) trimPass() {
	r := j.r
	if !r.topo.TrimConsumed || !r.srv.canTrim() {
		return
	}
	var cands []trimCandidate
	var pars []*nodeState
	r.mu.Lock()
	if !r.dropped {
		for _, n := range r.nodes {
			if n.par != nil {
				pars = append(pars, n)
				continue
			}
			for _, st := range n.outputs {
				if st.log == nil || !trimmable(r.topo, n.spec.ID, st.key.Port) {
					continue
				}
				c := trimCandidate{key: st.key, log: st.log, producer: n}
				for _, cn := range topoConsumers(r.topo, n.spec.ID, st.key.Port) {
					c.consumers = append(c.consumers, r.nodes[cn.ID])
				}
				cands = append(cands, c)
			}
		}
	}
	r.mu.Unlock()
	for _, c := range cands {
		if j.ctx.Err() != nil {
			return
		}
		j.trimStream(c)
	}
	for _, n := range pars {
		if j.ctx.Err() != nil {
			return
		}
		j.trimParallel(n)
	}
}

// trimReady reports whether the janitor may decide anything for l: it is
// not fenced (another process owns the run, or the stream is lost: its
// trim marker is contradicted), not superseded (another writer is live),
// has no epoch start pending (an epoch start whose marker may have landed
// and that the store may not show yet) and no seal pending.
func trimReady(l *stream.Log) bool {
	return !l.Fenced() && !l.Superseded() && !l.StartPending() && !l.SealPending() && l.Lost() == nil
}

// trimStream trims c's stream to what trimUpTo decides from the store, and
// queues what lies below the new trim point on the deleter. trimUpTo's
// comment (safeOffset, producerBound) says why no live run can need it;
// Log.Trim writes the marker before it returns anything to delete, so a
// deletion cut short anywhere opens to the same stream, and its next call
// returns again what is still below the marker (the next pass finishes a
// dropped or failed job).
//
// It decides nothing
//   - while the stream's log is not trimReady;
//   - while a HELLO of the producer or of one of the consumers runs in
//     this process, or when one ran during the decision: a HELLO's choice
//     may count an epoch start the store does not show yet. The arguments
//     cover such an attempt (it is recorded, and has stored nothing), and
//     the check costs nothing;
//   - when the decision's listings fail or do not build (a stream that does
//     not build is refused by Log.Trim's own listing).
//
// The gate, the HELLOs and the log are checked again before Log.Trim, and
// the gate once more inside it, immediately before the marker is written
// (Trim's guard): the marker write is the irreversible step, and a guard on
// the delete job would come too late for it. The job carries the gate as
// its guard too. What the gate cannot see is stated in trimGate's limits.
//
// It holds neither the run's lock nor a node's HELLO lock while it lists,
// reads or waits.
func (j *janitor) trimStream(c trimCandidate) {
	r := j.r
	srv := r.srv
	nodes := append([]*nodeState{c.producer}, c.consumers...)
	gens := make([]uint64, len(nodes))
	for i, n := range nodes {
		if n == nil {
			return
		}
		if gens[i] = n.helloGen.Load(); gens[i]%2 == 1 {
			return // a HELLO is running
		}
	}
	if !trimReady(c.log) {
		return
	}
	ctx, cancel := context.WithTimeout(j.ctx, srv.cfg.StoreBound)
	defer cancel()
	upTo, ok, err := trimUpTo(ctx, srv.cfg.Store, srv.cfg.Prefix, r.topo, c.producer.spec, c.key.Port, j.memo,
		srv.cfg.trimNoProducerBound)
	switch {
	case j.ctx.Err() != nil:
		return
	case err != nil:
		srv.cfg.Logf("run %s/%s: deciding the trim point of %s/%s: %v", r.key.ns, r.key.uid, c.key.Node, c.key.Port, err)
		return
	case !ok:
		return
	}
	for i, n := range nodes {
		if n.helloGen.Load() != gens[i] {
			return
		}
	}
	r.mu.Lock()
	dropped := r.dropped
	r.mu.Unlock()
	if dropped || !trimReady(c.log) || !srv.canTrim() {
		return
	}
	// The gate is checked once more inside Trim, immediately before the
	// marker is written (after Trim's own listing).
	_, garbage, err := c.log.Trim(ctx, upTo, srv.canTrim)
	if err != nil {
		if j.ctx.Err() == nil && !errors.Is(err, stream.ErrTrimNotNow) {
			srv.cfg.Logf("run %s/%s: trimming %s/%s to %d: %v", r.key.ns, r.key.uid, c.key.Node, c.key.Port, upTo, err)
		}
		return
	}
	// A job dropped (the gate closed, a full queue) or failed leaves
	// garbage below the durable marker, which the next pass's Trim returns
	// again. The segments that start below retention.recordBytes stay: the
	// port's recorded data.
	j.enqueue(reasonTrim, stream.KeepRecorded(garbage, r.topo.RecordBytes), srv.canTrim, nil)
}

// markDirty has the next timed pass look at node's checkpoints.
func (j *janitor) markDirty(node string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.dirty[node] = true
}

// enqueue queues on the deleter those of objs that no job still holds
// (deleter.enqueueOnce: also a job of an earlier janitor of the run),
// guarded by guard (nil: none; see deleter.enqueueGuarded); failed (when
// not nil) is called if that job fails or is dropped.
func (j *janitor) enqueue(reason string, objs []objstore.ObjectInfo, guard func() bool, failed func()) {
	j.r.srv.deleter.enqueueOnce(reason, objs, guard, func(err error) {
		if err != nil && failed != nil {
			failed()
		}
	})
}

// canTrim reports whether the trim gate is open (see trimGate).
func (s *Server) canTrim() bool { return s.trimGate.open() }
