package coord

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// trimParallel trims the records of n, a parallel node this process has
// loaded, when the run's pipeline sets retention.trimConsumed and the trim
// gate is open (checked by trimPass): the records of its released batches
// whose output no consumer can read again (design B3, "A parallel node's
// own records"), and so, for a downstream consumer, its consumed input.
//
// The rule. From fresh listings of the store, in this order: each port's
// trim point, the smallest safe offset of the port's consumers
// (parallelTrimPoints: a checkpoint consumer's newest own checkpoint, a
// parallel consumer's first unreleased batch less one byte); then the
// node's release records and its trim marker (batch.ListReleased). The
// batches kept begin at the first one that is not released on every port,
// or whose output on some port does not lie wholly below that port's trim
// point (parallelTrimStart); the newest released batch is always kept. A
// port without a consumer, or a consumer without a safe offset, keeps the
// whole node. batch.Trim writes the marker (per port: where the port's
// output then begins and the checksum before it, both from the release
// records listed, never from this process's memory), asking the gate once
// more immediately before the write, and only then lists the garbage: the
// cut, commit, failure, part and release objects of the batches before
// the marker, from offset 0, and older markers.
//
// Why no live run can need what it deletes (core section 8; design B3):
//   - A trimmed batch is released (every port has its record), so it was
//     committed before the listing, and it never runs again under an owner
//     of this version that loaded or refreshed the node from a listing of
//     commits taken after that: such an owner holds it as released or
//     committed and neither leases it nor accepts a claim of it. Its commit
//     marker, failure records, losers' and winner's parts and cut decide
//     nothing any more: the release records fixed its place and length on
//     every port.
//   - Its output lies wholly below every consumer's safe offset on every
//     port, so no consumer reads it again (safeOffset's and
//     parallelSafeOffset's arguments; a read below a port's trim point is
//     stream.ErrTrimmed, never other bytes).
//   - What the store keeps carries what the deleted records carried for
//     the rest of the run: the marker gives each port's beginning and the
//     checksum before it, so sealed.json keeps its meaning (the newest
//     record's running checksum is whole-stream), and the kept newest
//     released batch gives the end of the released input and output.
//   - Two owners that decide the same trim write the same marker (its body
//     is derived from immutable records): both succeed. Owners deciding
//     different trims each write a marker that is safe by itself; views
//     begin at the highest.
//   - A stale owner (its view predates the commit; the two-owner window,
//     carry-in 3) may lease a trimmed batch again, execute it, commit and
//     win (the trim deleted the commit it would have lost to) and write
//     parts, a commit, failure records, a cut or release records below the
//     marker. Every view built from the store passes over objects of
//     batches before the marker, present or not (batch.Load, Refresh,
//     OpenOutput), and the next pass returns them as garbage
//     (batch.Leftovers). What its memory does next is bounded: an input
//     read below the trim point ends its lease (session.inputTrimmed); a
//     cut or commit it obtains is checked against the store's marker
//     afterwards, and one below it is never used (assign, onCommit,
//     release): it reads the node again and adopts the marker
//     (adoptTrimLocked). Since the deletion of a record follows the marker,
//     a create that won because the record was gone, or a read of a stale
//     record written after it, is followed by a listing that shows the
//     marker. So no release record at or above the marker is ever written
//     from such a commit, and no cut at or above it from a chain that
//     diverged.
//
// It decides nothing when the node is not loaded here or is broken; while a
// HELLO of a checkpoint consumer runs in this process or ran during the
// decision (as trimStream); when a listing fails. With nothing to move it
// still lists what is left below the marker (a dropped or failed delete
// job, a stale owner's writes) and queues it. The jobs carry the gate as
// their guard. What the gate cannot see is stated in trimGate's limits.
//
// It holds neither the run's lock nor a node's HELLO lock while it lists,
// reads or waits.
func (j *janitor) trimParallel(n *nodeState) {
	r := j.r
	srv := r.srv
	p := n.par
	r.mu.Lock()
	ready := p.loaded && p.broken == nil && !r.dropped
	outs, known := p.outputs, p.trimStart
	var consumers []*nodeState
	for _, port := range n.spec.Outputs {
		for _, cn := range topoConsumers(r.topo, n.spec.ID, port) {
			consumers = append(consumers, r.nodes[cn.ID])
		}
	}
	r.mu.Unlock()
	if !ready {
		return
	}
	gens := make([]uint64, len(consumers))
	for i, c := range consumers {
		if c == nil {
			return
		}
		if gens[i] = c.helloGen.Load(); gens[i]%2 == 1 {
			return // a HELLO is running
		}
	}
	ctx, cancel := context.WithTimeout(j.ctx, srv.cfg.StoreBound)
	defer cancel()
	logf := func(format string, args ...any) {
		if j.ctx.Err() == nil {
			srv.cfg.Logf("run %s/%s: trimming parallel node %s: %s", r.key.ns, r.key.uid, n.spec.ID, fmt.Sprintf(format, args...))
		}
	}
	points, ok, err := parallelTrimPoints(ctx, srv.cfg.Store, srv.cfg.Prefix, r.topo, n.spec, j.memo)
	if err != nil {
		logf("deciding the trim points: %v", err)
		return
	}
	v, err := batch.ListReleased(ctx, srv.cfg.Store, p.key, n.spec.Outputs)
	if err != nil {
		logf("listing the release records: %v", err)
		return
	}
	if v.TrimStart > known {
		// Another owner trimmed: the node reads the store again and adopts
		// the marker, whatever this pass decides.
		p.askRefresh()
	}
	i := 0
	if ok {
		i = parallelTrimStart(v, points)
	}
	for k, c := range consumers {
		if c.helloGen.Load() != gens[k] {
			return
		}
	}
	r.mu.Lock()
	dropped := r.dropped
	r.mu.Unlock()
	if dropped || !srv.canTrim() {
		return
	}
	if i == 0 {
		if v.TrimStart == 0 {
			return
		}
		garbage, err := batch.Leftovers(ctx, srv.cfg.Store, p.key, n.spec.Outputs)
		if err != nil {
			logf("listing what is left below the marker at %d: %v", v.TrimStart, err)
			return
		}
		j.enqueue(reasonTrim, batch.KeepRecorded(p.key, n.spec.Outputs, garbage, r.topo.RecordBytes), srv.canTrim, nil)
		return
	}
	rec, err := v.Marker(ctx, srv.cfg.Store, p.key, i)
	if err != nil {
		logf("reading the release records before batch %d: %v", v.Batches[i].In, err)
		return
	}
	inStart := v.Batches[i].In
	// The gate is checked once more inside Trim, immediately before the
	// marker is written (after Trim's own listing).
	garbage, err := batch.Trim(ctx, srv.cfg.Store, p.key, inStart, rec, srv.canTrim)
	if err != nil {
		if !errors.Is(err, batch.ErrTrimNotNow) {
			logf("to batch %d: %v", inStart, err)
		}
		return
	}
	// This process's view begins at the marker too: its outputs drop the
	// records before it (readers below get ErrTrimmed), and its state the
	// batches before it.
	for k, port := range n.spec.Outputs {
		if err := outs[k].Adopt(inStart, rec.Ports[port], rec.Batches); err != nil {
			p.breakNode(err)
			return
		}
	}
	r.mu.Lock()
	err = p.adoptTrimLocked(inStart, rec.Batches)
	r.mu.Unlock()
	if err != nil {
		p.breakNode(err)
		return
	}
	// A job dropped (the gate closed, a full queue) or failed leaves garbage
	// below the durable marker, which the next pass lists again. The
	// release records and parts of the batches whose output starts below
	// retention.recordBytes on a port stay: the port's recorded data.
	j.enqueue(reasonTrim, batch.KeepRecorded(p.key, n.spec.Outputs, garbage, r.topo.RecordBytes), srv.canTrim, nil)
}

// adoptTrimLocked makes the node's view begin at the trim marker at
// trimIn, a durable marker this process wrote or found (its outputs have
// adopted it): every batch before it is released, by whoever trimmed, and
// its records are gone or count for nothing. Cuts before it leave the
// node's batches, their leases end (a live holder is sent DROP), failures
// still to be stored for them are dropped (whoever waits for one is
// answered as stored: the batch is released, nothing more counts against
// it); the released end, the end of the cut input and the consumer's
// position move up to it. The node is then read again (refresh), to learn
// the batches from the marker on. A cut that straddles the marker means
// this process's chain is not the store's: an error, which breaks the
// node. The caller holds runState.mu.
//
// batches is the marker's count of the batches before it. A process that
// had not released past the marker (a stale owner, which never saw some of
// those batches) takes its committed count from it: those batches, plus the
// committed batches it holds from the marker on (none of them is released,
// since it had released less). A process that had released past the marker
// counted every batch below it itself (from the count it loaded with and
// each commit since) and keeps its count.
func (p *parallelNode) adoptTrimLocked(trimIn, batches uint64) error {
	if trimIn <= p.trimStart {
		return nil
	}
	behind := p.releasedEnd <= trimIn
	i := 0
	for i < len(p.cuts) && p.cuts[i].Start < trimIn {
		if c := p.cuts[i]; c.End > trimIn {
			return fmt.Errorf("batch [%d, %d) held here straddles the trim marker at %d", c.Start, c.End, trimIn)
		}
		i++
	}
	p.trimStart = trimIn
	if p.releasedEnd < trimIn {
		p.releasedEnd, p.lastReleased = trimIn, batch.Range{}
		p.n.cons.position = max(p.n.cons.position, trimIn)
		p.n.input.wakeLocked()
	}
	if p.cutEnd < trimIn {
		p.committedBytes += trimIn - p.cutEnd
		p.cutEnd = trimIn
		p.pruneSightingsLocked()
	}
	for _, c := range p.cuts[:i] {
		if l := c.lease; l != nil {
			p.freeLocked(l)
			if o := l.sess; o != nil && o.rep.lease == l {
				o.rep.drop = l // its replicaLoop sends DROP
				signal(o.rep.kick)
			}
		}
		if !c.committed {
			c.committed = true
			p.committed++
			p.committedBytes += c.End - c.Start
		}
		for _, pf := range c.pending {
			close(pf.done)
		}
		c.pending = nil
		delete(p.byStart, c.Start)
		if p.exhausted == c {
			p.exhausted = nil
		}
		for e := range c.failed {
			p.forgetLocked(e)
		}
	}
	p.cuts = slices.Clone(p.cuts[i:])
	if behind {
		p.committed = int64(batches)
		for _, c := range p.cuts {
			if c.committed {
				p.committed++
			}
		}
	}
	if p.exhausted == nil {
		for _, c := range p.cuts {
			p.exhaustLocked(c)
		}
	}
	p.refreshAsked = true
	p.kick()
	return nil
}

// askRefresh has loop read the node's batches again at its next turn: what
// this process holds is behind a trim marker in the store.
func (p *parallelNode) askRefresh() {
	r := p.r
	r.mu.Lock()
	p.refreshAsked = true
	r.mu.Unlock()
	p.kick()
}

// belowTrim reports whether the batch at start lies before the node's
// highest trim marker in the store (one LIST): released by whoever
// trimmed. A cut or commit obtained for such a batch (a create that won
// because the trim deleted the object, or another stale owner's leftover)
// must not be used. Asked only for a run that trims (TrimConsumed); a run
// that does not has no marker.
func (p *parallelNode) belowTrim(ctx context.Context, start uint64) (bool, error) {
	if !p.r.topo.TrimConsumed {
		return false, nil
	}
	ts, err := batch.TrimStart(ctx, p.r.srv.cfg.Store, p.key)
	if err != nil {
		return false, err
	}
	return start < ts, nil
}

// inputTrimmed answers a read of ex's input at off below the input's trim
// point (at), err the read's error. By the trimming rules
// (parallelSafeOffset) the input is trimmed only below batches that are
// released, so the batch is checked from the store first: its release
// records on every port, or a trim marker of the node above its start
// (batch.ListReleased: the records, then the markers).
//   - Released: the lease ends as for another owner's commit (its holder is
//     sent DROP, nothing is charged) and the batch counts as committed with
//     a winner not known here: release reads its commit marker, or finds
//     the node trimmed past it and reads the node again. A stale owner's
//     lease of a batch the other owner released and trimmed ends here.
//   - Not released: its input is lost (a defect, or objects changed by
//     hand): the session ends with the final lost, the batch, the offset
//     and the trim point named first; the replica fails for good.
//   - The store cannot tell now: the session ends with the retryable store
//     error, its lease waiting out its grace.
//
// A batch listed as released is released: release records are written
// only after the commit and, at or above the node's marker, only with the
// committed execution's output (onCommit, release).
func (s *session) inputTrimmed(ex *execution, off, at uint64, err error) {
	r, p := s.run, s.node.par
	c := ex.l.c
	ctx, cancel := context.WithTimeout(s.storeCtx(), s.srv.cfg.StoreBound)
	defer cancel()
	v, lerr := batch.ListReleased(ctx, s.srv.cfg.Store, p.key, s.node.spec.Outputs)
	if lerr != nil {
		s.abort(errMsg(wire.KindStore, "batch %d meets its input's trim point %d at %d; listing its release records: %v", c.Start, at, off, lerr))
		return
	}
	released := v.TrimStart > c.Start || slices.ContainsFunc(v.Batches, func(b batch.ReleasedBatch) bool { return b.In == c.Start })
	if !released {
		if at <= off {
			// The source's view had not learned the trim (the read found
			// its object gone): the trim point as the store has it.
			at = s.storedTrimPoint(ctx, at)
		}
		s.setReadErr(err.Error())
		s.abortLost(s.inputName(), "batch [%d, %d): input offset %d is below trim point %d and the batch is not released: those bytes are deleted (%v)",
			c.Start, c.End, off, at, err)
		return
	}
	s.srv.cfg.Logf("run %s/%s: parallel node %s: batch %d meets the trim point of its input (%v): released by another owner; dropped",
		s.id.Namespace, s.id.RunUID, s.id.Node, ex.start, err)
	r.mu.Lock()
	defer r.mu.Unlock()
	l := ex.l
	if !c.committed {
		c.committed = true
		p.committed++
		p.committedBytes += c.End - c.Start
		if other := c.lease; other != nil && other != l {
			p.freeLocked(other)
			if o := other.sess; o != nil && o != s && o.rep.lease == other {
				o.rep.drop = other
				signal(o.rep.kick)
			}
		}
	}
	p.freeLocked(l)
	if s.rep.lease == l {
		s.rep.drop = l // replicaLoop stops the execution and sends DROP
		signal(s.rep.kick)
	}
	p.kick()
}

// storedTrimPoint is the trim point of the session's input as the store
// holds it: the highest trim marker of an ordinary stream; known when the
// listing fails or the input is a parallel node's output (whose index
// adopts the marker when a read finds its object gone).
func (s *session) storedTrimPoint(ctx context.Context, known uint64) uint64 {
	in := s.node.input
	if up := s.run.nodes[in.key.Node]; up == nil || up.par != nil {
		return known
	}
	objs, err := s.srv.cfg.Store.List(ctx, stream.PortPrefix(s.srv.cfg.Prefix, in.key))
	if err != nil {
		return known
	}
	for _, o := range objs {
		if at, ok := stream.ParseTrimKey(o.Key); ok {
			known = max(known, at)
		}
	}
	return known
}
