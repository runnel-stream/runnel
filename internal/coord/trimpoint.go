package coord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// trimmable reports whether a stream may be trimmed at all (design B3, "Which streams").
//
// Its producer is in checkpoint or atomic mode, or is a parallel node (a
// replay producer verifies what it regenerates against its own stream
// from offset 0); it has at least one consumer (output nobody reads is the
// run's result); and every consumer is in checkpoint mode or is a parallel
// node (a replay or atomic consumer restarts from offset 0). Whether a
// trimmable stream is trimmed, and how far, is decided by trimUpTo for an
// ordinary producer's stream (Log.Trim) and by parallelTrimPoints for a
// parallel producer's ports (its records, batch.Trim).
func trimmable(t RunTopology, producer, port string) bool {
	p := topoNode(t, producer)
	if p == nil || !hasPort(p.Outputs, port) {
		return false
	}
	if p.Parallel == nil && p.Mode != stream.ModeCheckpoint && p.Mode != stream.ModeAtomic {
		return false
	}
	consumers := topoConsumers(t, producer, port)
	if len(consumers) == 0 {
		return false
	}
	for _, c := range consumers {
		if c.Parallel == nil && c.Mode != stream.ModeCheckpoint {
			return false
		}
	}
	return true
}

// topoNode returns the node id of t, or nil.
func topoNode(t RunTopology, id string) *NodeSpec {
	for i := range t.Nodes {
		if t.Nodes[i].ID == id {
			return &t.Nodes[i]
		}
	}
	return nil
}

// topoConsumers returns the nodes of t that read producer's port.
func topoConsumers(t RunTopology, producer, port string) []NodeSpec {
	var out []NodeSpec
	for _, n := range t.Nodes {
		if in := n.Input; in != nil && in.Node == producer && in.Port == port {
			out = append(out, n)
		}
	}
	return out
}

func hasPort(ports []string, port string) bool {
	for _, p := range ports {
		if p == port {
			return true
		}
	}
	return false
}

// safeOffset computes, from the store alone, the offset below which the consumer can never read again.
//
// For a checkpoint consumer it is the in of the newest checkpoint stored by
// the node's newest recorded attempt (newestOwnCheckpoint); ok is false
// while that attempt has stored none, or no attempt is recorded. For a
// parallel consumer it is parallelSafeOffset's. A replay or atomic consumer
// restarts from 0 and has none.
//
// Why no attempt of the consumer, live or later, reads below it (core
// section 8, "checkpoint"; design B3). It is the argument of checkpoint
// cleanup (stream.CheckpointsToDelete) applied to the input side. Let N be
// the newest attempt in the records listing La, and C N's newest
// checkpoint in the checkpoint listing Lc, taken before La.
//   - N itself never reads below C.in. A checkpoint is accepted only with
//     in at or below the input already delivered to the attempt
//     (session.onCheckpoint), and delivery only moves forward; a reconnect
//     of N resumes at the input its shim has received, at or above every in
//     it checkpointed (a lower one is refused at HELLO as below the trim
//     point, never served a gap).
//   - Every later attempt e resumes at or above C.in. e records itself
//     before it lists the checkpoints it chooses from (session.helloLocked,
//     stream.RecordAttempt). Its record is not in La (N is the newest
//     there), so it was written after La was listed, and e's listing comes
//     after Lc and holds C. C stays valid for e: an epoch above N on the
//     consumer's outputs is started by such a later attempt, at its choice's
//     out, which by induction over those attempts in the order of their
//     epoch markers orders at or above C, so at or above C's outs; N's own
//     epochs were durable before C was accepted. So e's choice is C or
//     orders above it by (attempt, sequence number), and e resumes at its
//     choice's in, which is at or above C.in: checkpoints of one attempt
//     have growing ins, and a later attempt's first checkpoint has an in at
//     or above the in it resumed from (the checkpoint worker starts from
//     the chosen checkpoint).
//   - Checkpoints of older attempts are not used, however late they land
//     and whatever sequence number they carry: the choice orders by attempt
//     first, so they never outrank C.
//   - The order of the listings: an attempt recorded after Lc but before La
//     is N (so it has stored nothing in Lc and there is no safe offset); one
//     recorded after La lists after Lc. Were the records listed first, an
//     attempt recorded between the two listings would be missed and could
//     have chosen from a listing without C.
//
// What it rests on: every coordinator that may serve the run records the
// attempts of checkpoint-mode nodes before it chooses (the trim gate,
// Config.CanTrim and TrimSettle; checked by the caller), and the listing
// order above. It holds whatever this process remembers: two coordinators
// that both believe they own the run decide from the same store.
// Where the trimming member's gate cannot see a coordinator of the
// previous version yet (a rollback, before this process has seen its
// Lease; trimGate's stated limits), an unrecorded attempt can resume below
// the trim point. It is never served a gap: a coordinator of this version
// refuses it for good (lost); one of the previous version cannot open a
// trimmed stream at all and answers retried store errors (the run is
// stuck until it is served by this version again or stopped).
//
// A consumer that has finished (its node completed) is treated the same
// way, holding the trim point at its last checkpoint: for a node without
// outputs completion is not in the store at all, and for one with outputs
// a seal does not exclude an attempt whose HELLO, in another process,
// listed before the seal. That keeps at most one checkpoint interval of the
// stream, until the run's retention deletes it.
func safeOffset(ctx context.Context, s objstore.Store, prefix string, t RunTopology, consumer NodeSpec) (off uint64, ok bool, err error) {
	return safeOffsetMemo(ctx, s, prefix, t, consumer, nil)
}

// safeOffsetMemo is safeOffset with memo (nil: none), the consumer's memo of
// checkpoint attempts, which spares reads of checkpoints whose attempt it
// knows (stream.CheckpointMemo); the set of checkpoints and records is
// listed every time.
func safeOffsetMemo(ctx context.Context, s objstore.Store, prefix string, t RunTopology, consumer NodeSpec,
	memo *stream.CheckpointMemo) (uint64, bool, error) {
	if consumer.Parallel != nil {
		return parallelSafeOffset(ctx, s, prefix, t, consumer)
	}
	if consumer.Mode != stream.ModeCheckpoint {
		return 0, false, nil
	}
	ck, err := newestOwnCheckpoint(ctx, s, prefix, t.Namespace, t.RunUID, consumer.ID, memo)
	if err != nil || ck == nil {
		return 0, false, err
	}
	return ck.In, true, nil
}

// parallelSafeOffset is the safe offset of a parallel consumer on its
// input: one byte before the input offset of its first batch that is not
// released, from one fresh listing of its release records (its trim marker
// listed after them) and the cut of its newest released batch, read under a
// marker listing taken after the read (batch.ReleaseView.FirstUnreleased:
// a trim past that batch meanwhile, which could let a stale owner's longer
// cut stand in for the true one, is an error, and no decision is made);
// ok is false while nothing is
// released, and for a parallel node without outputs (its released batches
// leave no records to list).
//
// Why no execution of the consumer, live or later, reads below it (core
// section 8; design B3). A batch is delivered from one byte before its
// start (inputFrom), so every batch at or after the first unreleased one F
// reads at or above F−1. A batch before F is released: every port has its
// record, and a release record is written only after the batch's commit
// marker, so the batch was committed before the listing. Who could deliver
// it again?
//   - An owner of this version that loaded the node, or refreshed it, from a
//     listing of commit markers taken after that commit: it holds the batch
//     as released or committed, and leases neither (assign, claim). Its
//     view only grows (Refresh lists from where it is; a commit is never
//     undone).
//   - A stale owner, whose view of the node predates the commit (the
//     two-owner window, carry-in 3): it may lease the batch again, and
//     nothing it reads from the store before the lease orders it after the
//     decision (a lease reads nothing; that is the one gap in the chain of
//     listings). Its delivery then reads below the trim point and gets
//     stream.ErrTrimmed, which for a parallel lease means exactly that the
//     batch was released by someone else (the trim point is at or below
//     F−1 of some decision, so the batch started before that F): the lease
//     ends as for another owner's commit, nothing is charged and the node
//     is read again (session.inputTrimmed). Its bytes are not needed: the
//     released batch's output is the committed one, already in the store.
//   - A replica's reconnect claims (Held) only a batch its owner holds as
//     not committed: as above.
//
// What it rests on: release records are written only after the commit
// (parallelNode.release), in input order, every port of a batch before the
// next; a batch is never released twice with different output (the commit
// marker decides it, and an owner that wins a commit below the node's trim
// marker never releases with it: onCommit, release). It holds whatever this
// process remembers.
func parallelSafeOffset(ctx context.Context, s objstore.Store, prefix string, t RunTopology, consumer NodeSpec) (uint64, bool, error) {
	if len(consumer.Outputs) == 0 {
		return 0, false, nil
	}
	k := batch.Key{Prefix: prefix, Namespace: t.Namespace, RunUID: t.RunUID, Node: consumer.ID}
	v, err := batch.ListReleased(ctx, s, k, consumer.Outputs)
	if err != nil {
		return 0, false, err
	}
	f, err := v.FirstUnreleased(ctx, s, k)
	if err != nil || f == 0 {
		return 0, false, err
	}
	return inputFrom(f), true, nil
}

// producerBound is the offset of producer's port that no attempt of the
// producer of this version starts an epoch below (ruling P15; Log.Trim's
// contract, "What its caller must do"); ok is false when there is none
// yet. The trim point of the stream never exceeds it.
//
//   - checkpoint mode: the out on port of the newest checkpoint stored by
//     the producer's newest recorded attempt (newestOwnCheckpoint); none
//     while that attempt has stored none. The argument is safeOffset's on
//     the output side: N never truncates below an out it checkpointed (its
//     released output, never retracted), and every later attempt records
//     itself before it lists, so it sees C (or the attempt is N itself, with
//     nothing stored, and there is no bound), chooses C or a checkpoint
//     ordering above it, and starts its epoch at that choice's out, at or
//     above C's out on every port. That is what keeps a second owner whose
//     choice resumes the producer from an older checkpoint (its HELLO listed
//     before C was stored) from starting an epoch below the marker: while
//     its attempt is the newest recorded and has stored nothing, there is
//     no bound and no trim. The bound holds for a sealed stream too, which
//     costs at most the bytes after the producer's last checkpoint: a seal
//     does not exclude an attempt whose HELLO, in another process, listed
//     before the seal and starts its epoch after it.
//   - atomic mode: nothing before the seal (an atomic producer releases
//     nothing before it, and every attempt starts its epoch at 0); after
//     it, the sealed length. An attempt that finds the stream sealed starts
//     no epoch. One whose HELLO listed before the seal and starts its epoch
//     at 0 after it loses, between coordinators of this version: the seal
//     and the start both claim the sealed epoch's successor key, and the
//     seal holds it. Only a coordinator from before successor keys could
//     still start that epoch; with a trim that is detected (the epoch
//     starts below the marker: the stream is lost). The bound is read from
//     sealed.json alone, so a stream whose seal wrote its successor key and
//     not sealed.json (a cut seal) has no bound and is not trimmed: a
//     deliberate cost, which the operations guide lists. Atomic attempts
//     are not recorded, so nothing better can be derived from the store.
//   - a parallel producer has no Log of this kind: its records are trimmed
//     by the janitor's trimParallel (parallelTrimPoints), not by Log.Trim;
//     a replay producer is never trimmed.
//
// memo (nil: none) is the producer's memo of checkpoint attempts.
func producerBound(ctx context.Context, s objstore.Store, prefix string, t RunTopology, producer NodeSpec, port string,
	memo *stream.CheckpointMemo) (uint64, bool, error) {
	switch {
	case producer.Parallel != nil:
		return 0, false, nil
	case producer.Mode == stream.ModeCheckpoint:
		ck, err := newestOwnCheckpoint(ctx, s, prefix, t.Namespace, t.RunUID, producer.ID, memo)
		if err != nil || ck == nil {
			return 0, false, err
		}
		out, ok := ck.Out[port]
		return out, ok, nil
	case producer.Mode == stream.ModeAtomic:
		k := stream.Key{Namespace: t.Namespace, RunUID: t.RunUID, Node: producer.ID, Port: port}
		data, _, err := s.Get(ctx, stream.SealedKey(prefix, k))
		switch {
		case errors.Is(err, objstore.ErrNotFound):
			return 0, false, nil
		case err != nil:
			return 0, false, fmt.Errorf("coord: reading the seal of %s/%s: %w", producer.ID, port, err)
		}
		length, _, err := stream.ParseSealedMarker(data)
		if err != nil {
			return 0, false, fmt.Errorf("coord: the seal of %s/%s: %w", producer.ID, port, err)
		}
		return length, true, nil
	}
	return 0, false, nil
}

// newestOwnCheckpoint returns the newest checkpoint (by sequence number)
// stored by node's newest recorded attempt, or nil when that attempt has
// stored none or no attempt is recorded, decided from one fresh listing
// taken in this order: the node's checkpoints, then its attempt records
// (safeOffset says why that order). It reads checkpoints from the highest
// sequence number down until it meets one of that attempt, skipping
// without a read those memo (nil: none) knows to be of another attempt.
// A checkpoint of an attempt above the newest recorded one (one a
// coordinator of the previous version started) decides nothing: nil.
func newestOwnCheckpoint(ctx context.Context, s objstore.Store, prefix, ns, run, node string,
	memo *stream.CheckpointMemo) (*stream.Checkpoint, error) {
	seqs, err := stream.ListCheckpoints(ctx, s, prefix, ns, run, node)
	if err != nil || len(seqs) == 0 {
		return nil, err
	}
	attempts, err := stream.ListAttempts(ctx, s, prefix, ns, run, node)
	if err != nil || len(attempts) == 0 {
		return nil, err
	}
	newest := attempts[len(attempts)-1]
	for i := len(seqs) - 1; i >= 0; i-- {
		key := stream.CheckpointKey(prefix, ns, run, node, seqs[i])
		if a, ok := memo.Attempt(key); ok && a < newest {
			continue
		}
		ck, err := readCheckpoint(ctx, s, key, seqs[i])
		if err != nil {
			return nil, err
		}
		memo.Remember(key, ck)
		switch {
		case ck.Epoch > newest:
			return nil, nil
		case ck.Epoch == newest:
			return ck, nil
		}
	}
	return nil, nil
}

// readCheckpoint reads the checkpoint stored under key, which must carry
// sequence number seq. A checkpoint deleted since its listing is an error:
// the caller decides nothing.
func readCheckpoint(ctx context.Context, s objstore.Store, key string, seq uint64) (*stream.Checkpoint, error) {
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("coord: reading checkpoint %s: %w", key, err)
	}
	var ck stream.Checkpoint
	if err := json.Unmarshal(data, &ck); err != nil {
		return nil, fmt.Errorf("coord: decoding checkpoint %s: %w", key, err)
	}
	if ck.Seq != seq {
		return nil, fmt.Errorf("coord: checkpoint %s holds sequence number %d", key, ck.Seq)
	}
	return &ck, nil
}

// trimUpTo is how far producer's port may be trimmed (Log.Trim's upTo),
// decided from the store alone: the smallest safe offset of its consumers
// (safeOffset) and the producer's bound (producerBound), each from its own
// fresh listing. ok is false when any of them has none: the stream's trim
// point does not move. memo returns a node's memo of checkpoint attempts.
// noProducerBound drops the producer's bound (a test hook that switches
// prevention off, so that detection can be watched; never set otherwise).
func trimUpTo(ctx context.Context, s objstore.Store, prefix string, t RunTopology, producer NodeSpec, port string,
	memo func(node string) *stream.CheckpointMemo, noProducerBound bool) (uint64, bool, error) {
	consumers := topoConsumers(t, producer.ID, port)
	if len(consumers) == 0 {
		return 0, false, nil
	}
	upTo, ok, err := producerBound(ctx, s, prefix, t, producer, port, memo(producer.ID))
	if noProducerBound {
		upTo, ok, err = ^uint64(0), true, nil
	}
	if err != nil || !ok {
		return 0, false, err
	}
	for _, c := range consumers {
		off, ok, err := safeOffsetMemo(ctx, s, prefix, t, c, memo(c.ID))
		if err != nil || !ok {
			return 0, false, err
		}
		upTo = min(upTo, off)
	}
	return upTo, true, nil
}

// parallelTrimPoints is, per output port of the parallel producer, the
// port's trim point: the smallest safe offset of its consumers (safeOffset,
// each from its own fresh listing). ok is false when any port has no
// consumer (output nobody reads is the run's result: the whole node stays
// untrimmed) or any consumer has no safe offset. memo returns a node's memo
// of checkpoint attempts.
func parallelTrimPoints(ctx context.Context, s objstore.Store, prefix string, t RunTopology, producer NodeSpec,
	memo func(node string) *stream.CheckpointMemo) (map[string]uint64, bool, error) {
	if len(producer.Outputs) == 0 {
		return nil, false, nil
	}
	points := map[string]uint64{}
	for _, port := range producer.Outputs {
		consumers := topoConsumers(t, producer.ID, port)
		if len(consumers) == 0 {
			return nil, false, nil
		}
		point := ^uint64(0)
		for _, c := range consumers {
			off, ok, err := safeOffsetMemo(ctx, s, prefix, t, c, memo(c.ID))
			if err != nil || !ok {
				return nil, false, err
			}
			point = min(point, off)
		}
		points[port] = point
	}
	return points, true, nil
}

// parallelTrimStart is the index in v.Batches of the first batch a trim of
// the node keeps: the first one whose output on some port does not lie
// wholly below that port's trim point (points), and never past the newest
// released batch, which is always kept (its records carry the port's end
// and running checksum, and its cut the end of the released input). 0: the
// trim point does not move.
func parallelTrimStart(v *batch.ReleaseView, points map[string]uint64) int {
	n := len(v.Batches)
	for i := 0; i+1 < n; i++ {
		// Batches[i+1] is released on every port, so every port has a record
		// after this batch's: End is where this batch's output ends.
		for port, point := range points {
			if v.Batches[i].End[port] > point {
				return i
			}
		}
	}
	return max(n-1, 0)
}
