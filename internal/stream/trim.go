package stream

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// ErrTrimNotNow is returned by Trim when its guard no longer holds
// immediately before the marker would be written: nothing was written, and
// the trim is decided again later.
var ErrTrimNotNow = errors.New("stream: trim: its guard no longer holds; nothing written")

// ErrTrimmed is returned by a read below the stream's trim point (its
// Index.Start): those bytes were consumed by everyone who can read them and
// are gone. ReadAt wraps it with the offset asked for and the trim point.
// It is never retried: no rule serves those bytes again.
var ErrTrimmed = errors.New("stream: below the trim point")

// TrimMarker is the body of a trim marker (TrimKey): the CRC-32C of all the
// stream's bytes below the marker's offset, as 8 hex digits, so that the
// checksum of the whole stream (sealed.json) can still be computed once
// those bytes are deleted; and the highest epoch of the stream when the
// trim was decided, so that an epoch started later below the marker,
// which the checksum cannot account for, is detected (see checkTrimEpochs).
//
// A marker without the epoch field (none exists outside the tests of the
// first version of this format) reads as epoch 0: the stream refuses to
// build as soon as any epoch above 0 starts below it, which every stream
// has (epoch 1 starts at 0), so such a stream does not build at all.
type TrimMarker struct {
	CRC32C string `json:"crc32c"` // checksum of all bytes below the offset
	Epoch  *int   `json:"epoch"`  // the highest epoch the trim was decided from
}

// ErrContradicted is why a stream in which an epoch started below its
// highest trim marker, after the trim was decided, does not build: the
// marker is contradicted, the bytes it summarises are no longer the
// stream's, and no retry brings them back. It is final, unlike every other
// reason a stream does not build (a gap, a segment where the view does not
// expect it), which a listing taken while another owner is mid-write may
// show and the next listing may not. The error names the marker (offset,
// epoch) and the offending epoch and its start, before this text and the
// stream's name, so that a message cut short (the operator keeps the first
// 1024 bytes of a termination message) keeps the facts. A Log that meets it
// is lost (Lost): fenced, every write and read answered with it.
var ErrContradicted = errors.New("stream: the trim marker is contradicted by a later epoch")

// checkTrimEpochs refuses ix when an epoch above ix.StartEpoch (the highest
// epoch when the trim to ix.Start was decided) starts below ix.Start. Such
// an epoch cut bytes the marker's checksum summarises, so the stream would
// seal to a checksum that is not its own, and its bytes below the marker
// would be ignored: it does not build, never silently. Two owners that both
// believe they own the run can produce it (see Trim's contract for what
// the caller must do to prevent it); an epoch older than the trim, or one
// that starts exactly at the trim point or above, is fine. Epoch-start
// markers are never deleted, so the check survives every deletion.
//
// Known limit: an epoch at or below the marker's epoch whose start-marker
// put timed out and landed late, below the trim marker, is exempt (its
// epoch was already known when the trim was decided). That needs a stale
// retry of a timed-out epoch-marker put, a hazard that exists without
// trimming (a late marker contradicting the stream).
func checkTrimEpochs(ix Index) error {
	for e, at := range ix.EpochStart {
		if e > ix.StartEpoch && at < ix.Start {
			return fmt.Errorf("epoch %d starts at %d, below the trim marker at %d, which was written when the highest epoch was %d: %w",
				e, at, ix.Start, ix.StartEpoch, ErrContradicted)
		}
	}
	return nil
}

// trimInfo is what a trim marker's body says.
type trimInfo struct {
	crc   uint32
	epoch int
}

// trimmedErr is ErrTrimmed for a read at off of a stream that begins at
// start.
func trimmedErr(off, start uint64) error {
	return fmt.Errorf("offset %d is below %d, where the stream now begins: %w", off, start, ErrTrimmed)
}

// encodeTrimMarker returns the body of a trim marker for t.
func encodeTrimMarker(t trimInfo) ([]byte, error) {
	body, err := json.Marshal(TrimMarker{CRC32C: fmt.Sprintf("%08x", t.crc), Epoch: &t.epoch})
	if err != nil {
		return nil, fmt.Errorf("stream: encode trim marker: %w", err)
	}
	return body, nil
}

// parseTrimMarker decodes the body of a trim marker.
func parseTrimMarker(data []byte) (trimInfo, error) {
	var m TrimMarker
	if err := json.Unmarshal(data, &m); err != nil {
		return trimInfo{}, fmt.Errorf("stream: trim marker: %w", err)
	}
	c, err := strconv.ParseUint(m.CRC32C, 16, 32)
	if err != nil || len(m.CRC32C) != 8 {
		return trimInfo{}, fmt.Errorf("stream: trim marker: malformed crc32c %q", m.CRC32C)
	}
	epoch := 0 // see TrimMarker: an old marker reads as epoch 0
	if m.Epoch != nil {
		epoch = *m.Epoch
	}
	if epoch < 0 {
		return trimInfo{}, fmt.Errorf("stream: trim marker: negative epoch %d", epoch)
	}
	return trimInfo{crc: uint32(c), epoch: epoch}, nil
}

// readView is BuildView of objs, the listing of k's port, with StartCRC
// and StartEpoch read from the trim marker the view begins at, unless known
// (which may be nil) already holds them for the marker at that offset
// (markers are immutable), and checked by checkTrimEpochs. A marker that a
// newer trim deleted between the listing and this read is an error:
// listing again finds the newer one. Everything that adopts a view or
// decides a deletion from a listing goes through it (Open, SettleStart,
// Refresh, StartEpoch's check, Seal's check, Trim, DeadSegments, missing,
// StoredNode, CheckpointsToDelete), so
// a stream with an epoch below its trim marker is refused by all of them.
func readView(ctx context.Context, s objstore.Store, prefix string, k Key, objs []objstore.ObjectInfo,
	known func(start uint64) (trimInfo, bool)) (Index, []objstore.ObjectInfo, error) {
	// The epoch check comes first, from the markers alone: such a stream
	// often does not build for another reason too (the epoch below the
	// marker cut the segment the view began with), and the reason that
	// names the cause is the one reported.
	pre := Index{EpochStart: map[int]uint64{}}
	for _, o := range objs {
		if off, ok := ParseTrimKey(o.Key); ok {
			pre.Start = max(pre.Start, off)
		} else if e, at, ok := ParseEpochKey(o.Key); ok {
			if cur, seen := pre.EpochStart[e]; !seen || at < cur {
				pre.EpochStart[e] = at // conflicting markers are BuildView's error
			}
		}
	}
	if pre.Start > 0 {
		t, ok := trimInfo{}, false
		if known != nil {
			t, ok = known(pre.Start)
		}
		if !ok {
			key := TrimKey(prefix, k, pre.Start)
			data, _, err := s.Get(ctx, key)
			if err != nil {
				return Index{}, nil, fmt.Errorf("stream: read trim marker %s: %w", key, err)
			}
			if t, err = parseTrimMarker(data); err != nil {
				return Index{}, nil, fmt.Errorf("stream: %s: %w", key, err)
			}
		}
		pre.StartCRC, pre.StartEpoch = t.crc, t.epoch
		if err := checkTrimEpochs(pre); err != nil {
			return Index{}, nil, err
		}
	}
	ix, dead, err := BuildView(objs)
	if err != nil {
		return Index{}, nil, err
	}
	ix.StartCRC, ix.StartEpoch = pre.StartCRC, pre.StartEpoch
	return ix, dead, nil
}

// view is readView for this Log: a contradicted marker (ErrContradicted)
// makes it lost.
func (l *Log) view(ctx context.Context, objs []objstore.ObjectInfo, known func(uint64) (trimInfo, bool)) (Index, []objstore.ObjectInfo, error) {
	ix, dead, err := readView(ctx, l.store, l.prefix, l.key, objs, known)
	if errors.Is(err, ErrContradicted) {
		l.mu.Lock()
		l.loseLocked(err)
		l.mu.Unlock()
	}
	return ix, dead, err
}

// loseLocked makes the Log lost: the stream's trim marker is contradicted
// (err wraps ErrContradicted). It is fenced, so nothing more is written to
// the stream by this process, and every write and every read gets err,
// final. The caller holds l.mu.
func (l *Log) loseLocked(err error) {
	if l.lost == nil {
		l.lost = fmt.Errorf("%w (stream %s/%s)", err, l.key.Node, l.key.Port) // the facts first: see ErrContradicted
	}
	l.fenced = true
	l.notifyLocked()
}

// fencedErrLocked is the error of an operation refused because the Log is
// fenced: why it is lost, if it is, else ErrFenced. The caller holds l.mu.
func (l *Log) fencedErrLocked() error {
	if l.lost != nil {
		return l.lost
	}
	return ErrFenced
}

// Lost returns why the Log is lost (an error wrapping ErrContradicted), or
// nil. A lost Log is also Fenced; the difference is that losing is final
// for the run's nodes that write or read the stream, where a fence only
// means another process owns the run.
func (l *Log) Lost() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lost
}

// knownStartLocked is readView's known for this Log: what the trim marker
// its view begins at says. The caller holds l.mu.
func (l *Log) knownStartLocked() func(uint64) (trimInfo, bool) {
	start, t := l.start, trimInfo{crc: l.startCRC, epoch: l.startEpoch}
	return func(at uint64) (trimInfo, bool) { return t, at == start && start > 0 }
}

// TrimPoint is where the Log's view of the stream begins: the offset of
// its highest trim marker, 0 if none. Reads below it fail with ErrTrimmed.
func (l *Log) TrimPoint() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.start
}

// Trim moves the beginning of the stream to the greatest segment start <= upTo that is <= Released():
// it writes the marker, then returns the objects to delete (segments that end at or below the new start, older markers).
//
// guard (nil: none) is evaluated immediately before the marker is written,
// after Trim's own listing and checksum reads: when it is false, Trim
// writes nothing and returns ErrTrimNotNow. The marker write is the
// irreversible step of a trim, so a condition the caller decided under
// that may stop holding meanwhile (coord's trim gate) is checked there,
// not only before the call or on the delete job.
//
// What Trim does. It decides from a fresh listing of the port, never from
// the Log's view alone: the new start S is a segment start of the
// listing's view (which must build, epoch check included: readView) that
// the Log's view also holds as the same object, above the listing's trim
// point, at or below upTo and at or below Released(). It writes the marker
// TrimKey(S) by conditional create, with the CRC-32C of all bytes below S
// (the previous marker's checksum combined, wire.CRC32CCombine, with the
// checksums of the segments it replaces, each from memory or Head, or
// from its valid prefix for a segment a higher epoch cut, as Seal
// computes it) and the highest epoch of the listing. An existing marker
// with the same checksum is success (an earlier attempt landed, or another
// owner decided the same trim); another checksum is corruption and an
// error. Only once the marker is durable does it return the garbage: every
// segment object of the listing that starts below S (whatever its epoch or
// size), lowest first, then every lower trim marker. It deletes nothing.
// When nothing can move it returns the current trim point and what is
// still left below it, so it is idempotent and the next pass finishes a
// deletion a crash cut short.
//
// What Trim guarantees, by itself:
//   - Marker before deletion: every view built from the store from the
//     marker on begins at the highest marker and ignores what lies below,
//     present or not (BuildView), so deleting any subset of the garbage, in
//     any order, cut short anywhere, opens to the same view. A read below S
//     is ErrTrimmed, never a gap and never other bytes.
//   - Never above Released, always at a segment start of a view the Log
//     shares with the store, so the marker's checksum covers exactly the
//     stream's first S bytes as the store holds them.
//   - Detection, never silence: should an epoch newer than the marker's
//     epoch start below S anyway (the caller broke the rule below, or
//     objects were changed by hand), every view built from the store
//     refuses the stream (checkTrimEpochs): nothing seals it, trims it
//     further or deletes from it, its readers get an error, and the owner
//     that started that epoch is fenced as soon as it sees the marker.
//
// What its caller must do (Task 9; Trim cannot, from one Log's memory,
// since Released is not a fact two owners share). upTo must be, from one
// fresh listing of the store taken for this trim:
//   - at or below the safe offset of every consumer of the stream (design
//     B3: a checkpoint consumer's newest checkpoint of its newest recorded
//     attempt; none stored, no trim), so no consumer resumes below S;
//   - at or below the output offset, on this port, of the newest checkpoint
//     stored by the producer's newest recorded attempt, and there must be
//     no trim while that attempt has stored none.
//
// How the rule applies to streams whose producer does not resume from
// checkpoints. A sealed stream gets no new epoch (an attempt of its node
// finds it sealed and starts none), so its producer bound is its sealed
// length. An atomic producer releases nothing before its seal, so nothing
// can be trimmed before it (Trim never passes Released, which is 0), and
// after it the sealed rule applies. A producer that is a parallel node has
// no segments and no Log of this kind: its records are not trimmed by
// Log.Trim at all (coord's janitor trims them, with batch.Trim). Trim
// itself enforces the Released bound in all three cases; it refuses only
// replay streams.
//
// Why the two together mean no attempt of this version starts an epoch
// below the marker. A new attempt of the producer records itself before it
// lists the checkpoints it resumes from (stream.RecordAttempt), and it
// resumes at the output offset of the best checkpoint by (attempt,
// sequence number). If the trimmer's listing holds that attempt's record,
// the attempt has stored no checkpoint yet or its newest one bounds upTo,
// so S is at or below every offset that attempt or a later one can resume
// from (each resumes at or above the newest checkpoint of the attempt
// before it). If the listing does not hold the record, the record was
// written after the listing, so the attempt's own listing of checkpoints
// comes after the trimmer's and sees the checkpoint that bounded upTo (or
// a better one), and it resumes at or above S. In checkpoint mode an epoch
// starts at the offset it resumes from; an atomic producer releases
// nothing before its seal and a sealed stream gets no new epoch; a replay
// stream is never trimmed. An epoch may start exactly at S.
//
// A pending epoch start of this Log (its marker write was tried and may
// have landed) does not stop a trim: Released is clamped to the pending
// start, so S is at or below it; if the listing shows the pending marker,
// the segments it cuts are dead in the listing and are not chosen; if it
// does not, a trim to exactly the pending start is the allowed edge, and a
// marker that lands later starts its epoch at S, not below.
//
// A replay stream is never trimmed: its producer verifies what it
// regenerates against its own stream from offset 0. Trim of a fenced,
// closed or superseded Log is an error.
func (l *Log) Trim(ctx context.Context, upTo uint64, guard func() bool) (newStart uint64, garbage []objstore.ObjectInfo, err error) {
	if l.mode == ModeReplay {
		return 0, nil, fmt.Errorf("stream: trim %s/%s: a replay stream is never trimmed", l.key.Node, l.key.Port)
	}
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	// The write token: no epoch start, flush, seal or refresh changes the
	// view while the trim decides from it.
	if err := l.acquire(ctx); err != nil {
		return 0, nil, err
	}
	defer l.releaseToken()
	l.mu.Lock()
	switch {
	case l.fenced:
		err = l.fencedErrLocked()
	case l.ctx.Err() != nil:
		err = errClosed
	case errors.Is(l.blockErr, ErrSuperseded):
		err = l.blockErr
	}
	limit := min(upTo, l.released)
	known := l.knownStartLocked()
	l.mu.Unlock()
	if err != nil {
		return 0, nil, fmt.Errorf("stream: trim: %w", err)
	}

	objs, err := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if err != nil {
		return 0, nil, fmt.Errorf("stream: trim: %w", err)
	}
	ix, _, err := l.view(ctx, objs, known)
	if err != nil {
		return 0, nil, fmt.Errorf("stream: trim: %w", err)
	}
	newStart, crc, epoch := ix.Start, ix.StartCRC, ix.StartEpoch
	l.mu.Lock()
	for _, s := range ix.Segments {
		if s.Start > ix.Start && s.Start <= limit && l.holdsLocked(s) {
			newStart = s.Start
		}
	}
	l.mu.Unlock()

	if newStart > ix.Start {
		for _, s := range ix.Segments {
			if s.Start >= newStart {
				break
			}
			c, err := l.validCRC(ctx, s)
			if err != nil {
				return 0, nil, fmt.Errorf("stream: trim: %w", err)
			}
			crc = wire.CRC32CCombine(crc, c, int64(s.ValidLen))
		}
		epoch = ix.MaxEpoch
		if guard != nil && !guard() {
			return 0, nil, ErrTrimNotNow
		}
		if epoch, err = l.putTrimMarker(ctx, newStart, trimInfo{crc: crc, epoch: epoch}); err != nil {
			return 0, nil, err
		}
	}

	l.mu.Lock()
	if newStart > l.start {
		l.trimViewLocked(newStart, crc, epoch)
	}
	l.mu.Unlock()
	return newStart, trimGarbage(objs, newStart), nil
}

// KeepRecorded is garbage, a trim's garbage (Log.Trim), without the
// segments that start below keep: the first keep bytes of the stream
// (retention.recordBytes) stay in the store below the trim point, as the
// run's recorded data. Every view passes over segments below its trim
// marker, present or not (BuildView), so keeping them changes no view, and
// a later Trim returns them again, to be dropped again here. Trim markers
// below the start go as before. keep 0 keeps nothing.
func KeepRecorded(garbage []objstore.ObjectInfo, keep uint64) []objstore.ObjectInfo {
	if keep == 0 {
		return garbage
	}
	out := make([]objstore.ObjectInfo, 0, len(garbage))
	for _, o := range garbage {
		if _, at, ok := ParseSegmentKey(o.Key); ok && at < keep {
			continue
		}
		out = append(out, o)
	}
	return out
}

// holdsLocked reports whether the Log's view holds s, the same object at
// the same place. The caller holds l.mu.
func (l *Log) holdsLocked(s Segment) bool {
	i, ok := slices.BinarySearchFunc(l.segs, s.Start, func(x Segment, at uint64) int { return cmp.Compare(x.Start, at) })
	return ok && l.segs[i].Key == s.Key
}

// putTrimMarker creates the marker t of a trim to start, and returns the
// epoch the stored marker records. An existing marker with the same
// checksum is success, and its epoch is the one that counts (another owner
// may have decided the same trim from a listing with a newer epoch, which
// started at or above start, or from one without it: either epoch is
// correct, and the stored one is what every view reads); with another
// checksum the stream is corrupt (two computations of the checksum of the
// same bytes differ).
func (l *Log) putTrimMarker(ctx context.Context, start uint64, t trimInfo) (int, error) {
	key := TrimKey(l.prefix, l.key, start)
	body, err := encodeTrimMarker(t)
	if err != nil {
		return 0, err
	}
	err = l.store.PutIfAbsent(ctx, key, body, wire.CRC32C(body))
	if !errors.Is(err, objstore.ErrExists) {
		if err != nil {
			return 0, fmt.Errorf("stream: trim: write %s: %w", key, err)
		}
		return t.epoch, nil
	}
	data, _, err := l.store.Get(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("stream: trim: read existing %s: %w", key, err)
	}
	have, err := parseTrimMarker(data)
	if err != nil || have.crc != t.crc {
		return 0, fmt.Errorf("stream: trim: %s holds %q, the bytes below %d checksum to %q: the stream is corrupt", key, data, start, body)
	}
	return have.epoch, nil
}

// trimViewLocked makes the Log's view begin at start, a segment start of
// it (or its end), whose bytes below have the CRC-32C crc: segments below
// start leave the view, and so does what readers hold of them. A read in
// flight that located one of them before keeps the bytes it located
// (correct bytes of the stream) or, if the object is deleted before it
// fetched it, gets ErrTrimmed (see missing); a reader's next read locates
// through the view again, and below start that is ErrTrimmed. Cache
// entries of deleted objects are forgotten by the deleter. The caller
// holds l.mu.
func (l *Log) trimViewLocked(start uint64, crc uint32, epoch int) {
	i := 0
	for i < len(l.segs) && l.segs[i].Start < start {
		if j := slices.Index(l.ahead, l.segs[i].Key); j >= 0 {
			l.ahead = slices.Delete(l.ahead, j, j+1)
		}
		i++
	}
	l.segs = slices.Clone(l.segs[i:])
	for r := range l.readers {
		if r.held != nil && r.held.start < start {
			r.held = nil
		}
		if r.next != nil && r.next.start < start {
			r.next = nil
		}
	}
	if h := l.newest; h != nil && h.start < start {
		l.newest = nil
	}
	l.start, l.startCRC, l.startEpoch = start, crc, epoch
}

// trimGarbage returns what a trim to start leaves to delete in objs, the
// listing of a port: the segment objects that start below start, lowest
// first, then the trim markers below start. Epoch-start markers are kept.
func trimGarbage(objs []objstore.ObjectInfo, start uint64) []objstore.ObjectInfo {
	type item struct {
		o  objstore.ObjectInfo
		at uint64
	}
	var segs, markers []item
	for _, o := range objs {
		if _, at, ok := ParseSegmentKey(o.Key); ok && at < start {
			segs = append(segs, item{o, at})
		} else if at, ok := ParseTrimKey(o.Key); ok && at < start {
			markers = append(markers, item{o, at})
		}
	}
	byOffset := func(a, b item) int { return cmp.Or(cmp.Compare(a.at, b.at), cmp.Compare(a.o.Key, b.o.Key)) }
	slices.SortFunc(segs, byOffset)
	slices.SortFunc(markers, byOffset)
	out := make([]objstore.ObjectInfo, 0, len(segs)+len(markers))
	for _, it := range append(segs, markers...) {
		out = append(out, it.o)
	}
	return out
}
