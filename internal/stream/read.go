package stream

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"runnel.stream/runnel/internal/objstore"
)

// ErrEOF is returned by ReadAt at the sealed end of the stream.
var ErrEOF = errors.New("stream: end of sealed stream")

// ErrSegmentLost is returned by ReadAt when a segment of the Log's view is
// missing from the store and the store's own view of the stream still
// needs it (or no longer builds): no rule deleted it, it is lost. Retrying
// does not bring it back.
var ErrSegmentLost = errors.New("stream: segment missing from the store")

// maxAhead bounds how many segments a Log remembers as fetched for its
// readers (see Log.ahead).
const maxAhead = 16

// heldSegment is the whole object of a segment held outside the cache's
// budget: the newest segment a Log wrote, or the segment a reader reads
// (and the one fetched ahead for it). data is the cached slice, never
// modified.
type heldSegment struct {
	key   string
	start uint64
	data  []byte
}

// Reader reads a Source forward. It keeps the object it is reading outside
// the cache's budget until it moves on, so a reader is served from the store
// at most once per object however small its reads and however full the
// cache; two readers of one Source do not take it from each other. One
// goroutine uses a Reader at a time; Close drops what it holds.
type Reader interface {
	// ReadAt is Source.ReadAt.
	ReadAt(ctx context.Context, off uint64, max int) ([]byte, error)
	Close()
}

// logReader is a Reader of a Log; held and next are guarded by Log.mu.
type logReader struct {
	l      *Log
	held   *heldSegment  // the segment it last read from the store or cache
	next   *aheadSegment // the segment after it, being fetched ahead for it
	closed bool
}

// aheadSegment is a segment fetched ahead for a reader: once done is
// closed, data is its object, or nil if the fetch failed (data is written
// under Log.mu before done is closed).
type aheadSegment struct {
	key   string
	start uint64
	done  chan struct{}
	data  []byte
	// release gives back the memory reserved for it (Options.ReserveAhead)
	// once the fetch is over and no reader's next slot holds it. Guarded by
	// Log.mu, as are fetched and dropped.
	release          func()
	fetched, dropped bool
}

// settleLocked releases a's memory once nothing of it is left to hold.
func (a *aheadSegment) settleLocked() {
	if a.fetched && a.dropped && a.release != nil {
		a.release()
		a.release = nil
	}
}

// dropNextLocked empties r's next slot.
func (r *logReader) dropNextLocked() {
	if a := r.next; a != nil {
		r.next, a.dropped = nil, true
		a.settleLocked()
	}
}

// NewReader returns a Reader of l, which l's Close also ends.
func (l *Log) NewReader() Reader {
	r := &logReader{l: l}
	l.mu.Lock()
	l.readers[r] = struct{}{}
	l.mu.Unlock()
	return r
}

// ReaderHeld is what one reader of a Log holds outside the cache: the segment it
// reads, and the one fetched ahead for it, for which memory was reserved
// (Options.ReserveAhead) or not.
type ReaderHeld struct {
	Segment, Ahead int
	Reserved       bool
}

// ReadersHeld is what every reader of l holds now.
func (l *Log) ReadersHeld() (all []ReaderHeld) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for r := range l.readers {
		var h ReaderHeld
		if r.held != nil {
			h.Segment = len(r.held.data)
		}
		if r.next != nil {
			h.Ahead, h.Reserved = len(r.next.data), r.next.release != nil
		}
		all = append(all, h)
	}
	return all
}

func (r *logReader) ReadAt(ctx context.Context, off uint64, max int) ([]byte, error) {
	return r.l.read(ctx, r, off, max)
}

func (r *logReader) Close() {
	r.l.mu.Lock()
	defer r.l.mu.Unlock()
	delete(r.l.readers, r)
	r.closed, r.held = true, nil
	r.dropNextLocked()
}

// ReadAt returns between 1 and max bytes starting at off, all below
// Released(). It may return fewer bytes than are available (at most up to the
// end of one segment), so callers loop. It blocks until a byte at off is
// released; it returns ErrEOF when off is the sealed end, ctx.Err() when ctx
// ends, and ErrFenced or an error when the log is fenced or closed while it
// waits. Below the trim point it returns ErrTrimmed at once, naming off
// and the trim point. A failed fetch from the store is returned as is. The
// bytes returned are the caller's own.
//
// The offset is resolved to a segment key through the Log's current view
// before anything is read, so bytes of a segment the view no longer holds
// (truncated at an epoch start) are never served. The newest segment this
// Log wrote is served from the Log itself; any other through the shared
// cache (Options.Cache), which fetches it from the store on a miss. A read
// that crosses the middle of a segment that had to be fetched starts one
// fetch of the next segment of the view in the background (see readAhead).
//
// ReadAt itself reads as one Reader shared by every caller of it (as the
// single cold segment of a stream was before the cache); a caller reading
// forward on its own takes a Reader of its own (NewReader).
func (l *Log) ReadAt(ctx context.Context, off uint64, max int) ([]byte, error) {
	return l.read(ctx, l.shared, off, max)
}

// read is ReadAt by reader r.
func (l *Log) read(ctx context.Context, r *logReader, off uint64, max int) ([]byte, error) {
	if max <= 0 {
		return nil, fmt.Errorf("stream: read at %d: max %d must be positive", off, max)
	}
	wake, unsubscribe := l.Subscribe()
	defer unsubscribe()
	for {
		l.mu.Lock()
		if err := l.lost; err != nil {
			l.mu.Unlock()
			return nil, err // final: see ErrContradicted
		}
		if off < l.start {
			// First: below the trim point is neither a loss nor a fence
			// nor something to wait for.
			start := l.start
			l.mu.Unlock()
			return nil, trimmedErr(off, start)
		}
		if l.sealed && off >= l.sealLen {
			length := l.sealLen
			l.mu.Unlock()
			if off == length {
				return nil, ErrEOF
			}
			return nil, fmt.Errorf("stream: read at %d: beyond sealed end %d", off, length)
		}
		if off < l.released {
			seg, within, ok := Index{Segments: l.segs, End: l.durable, Start: l.start}.Locate(off)
			if !ok {
				released, durable := l.released, l.durable
				l.mu.Unlock()
				return nil, fmt.Errorf("stream: internal: released %d beyond valid view %d", released, durable)
			}
			end := min(seg.ValidLen, l.released-seg.Start, within+uint64(max))
			if h := l.newest; h != nil && h.key == seg.Key {
				out := append([]byte(nil), h.data[within:end]...)
				l.mu.Unlock()
				return out, nil
			}
			if a := r.next; a != nil && a.key == seg.Key {
				// Moved on to the segment being fetched ahead for r: wait
				// for that fetch rather than ask the cache, which may
				// already have let it go. The one before is done with.
				r.held = nil
				l.mu.Unlock()
				select {
				case <-a.done:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				l.mu.Lock()
				if r.next == a {
					if a.data != nil && !r.closed {
						r.held = &heldSegment{key: a.key, start: a.start, data: a.data}
					}
					r.dropNextLocked()
				}
				l.mu.Unlock()
				continue
			}
			if h := r.held; h != nil && h.key == seg.Key {
				out := append([]byte(nil), h.data[within:end]...)
				l.mu.Unlock()
				l.readAhead(r, seg, false, within, end)
				return out, nil
			}
			// Let go of before the fetch, so that r never holds two.
			r.held = nil
			r.dropNextLocked()
			l.mu.Unlock()
			return l.readCached(ctx, r, seg, within, end)
		}
		var err error
		switch {
		case l.lost != nil:
			err = l.lost
		case l.fenced:
			err = ErrFenced
		case l.ctx.Err() != nil:
			err = errClosed
		}
		l.mu.Unlock()
		if err != nil {
			return nil, err
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.ctx.Done():
		}
	}
}

// readCached returns seg's bytes [within, end) through the cache, and has
// r hold seg's object from then on.
func (l *Log) readCached(ctx context.Context, r *logReader, seg Segment, within, end uint64) ([]byte, error) {
	_, hit := l.cache.Peek(seg.Key)
	data, err := l.cache.Get(ctx, seg.Key, l.fetch(seg))
	if errors.Is(err, objstore.ErrNotFound) {
		return nil, l.missing(ctx, seg, seg.Start+within, err)
	}
	if err != nil {
		return nil, err
	}
	out := append([]byte(nil), data[within:end]...)
	l.mu.Lock()
	if !r.closed && !l.closing {
		r.held = &heldSegment{key: seg.Key, start: seg.Start, data: data}
		r.dropNextLocked()
	}
	l.mu.Unlock()
	l.readAhead(r, seg, !hit, within, end)
	return out, nil
}

// fetch reads seg's whole object from the store (its checksum is verified
// there) and checks its size against the index.
func (l *Log) fetch(seg Segment) func(context.Context) ([]byte, error) {
	return func(ctx context.Context) ([]byte, error) {
		data, _, err := l.store.Get(ctx, seg.Key)
		if err != nil {
			return nil, fmt.Errorf("stream: read segment %s: %w", seg.Key, err)
		}
		if uint64(len(data)) != seg.Len {
			return nil, fmt.Errorf("stream: segment %s has %d bytes, index says %d", seg.Key, len(data), seg.Len)
		}
		return data, nil
	}
}

// readAhead runs after a read by r of seg's bytes [within, end) that found
// seg in the cache or held (cold false) or not. A segment that had to be
// fetched, by a read or ahead of one, is remembered; when a read crosses
// the middle of a remembered segment, the next segment of the current view
// is fetched in the background, unless the Log holds it, the cache has it
// or cannot keep it (a budget of 0 fetches nothing ahead), or the Log is
// closing. The fetch is a Get with the Log's context: it shares a fetch
// already running, and ends at Close. What it fetched enters the cache
// and, while r still reads seg, r's next slot, so that other readers
// filling the cache do not take it from r before r gets there.
func (l *Log) readAhead(r *logReader, seg Segment, cold bool, within, end uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if cold {
		l.rememberLocked(seg.Key)
	}
	mid := seg.Len / 2
	if within > mid || end <= mid || l.closing {
		return
	}
	i := slices.Index(l.ahead, seg.Key)
	if i < 0 {
		return
	}
	l.ahead = slices.Delete(l.ahead, i, i+1)
	j, ok := slices.BinarySearchFunc(l.segs, seg.Start, func(s Segment, at uint64) int { return cmp.Compare(s.Start, at) })
	if !ok || l.segs[j].Key != seg.Key || j+1 == len(l.segs) {
		return // seg left the view, or is its last segment
	}
	next := l.segs[j+1]
	if h := l.newest; h != nil && h.key == next.Key {
		return
	}
	if int64(next.Len) > l.cache.Budget() {
		return
	}
	if _, ok := l.cache.Peek(next.Key); ok {
		return
	}
	a := &aheadSegment{key: next.Key, start: next.Start, done: make(chan struct{})}
	arrived := func() {}
	if f := l.opts.ReserveAhead; f != nil {
		fetched, release, ok := f(int64(next.Len), func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if r.next == a {
				r.dropNextLocked()
			}
		})
		if !ok {
			return
		}
		a.release, arrived = release, fetched
	}
	l.rememberLocked(next.Key)
	r.dropNextLocked()
	if h := r.held; !r.closed && h != nil && h.key == seg.Key {
		r.next = a
	} else {
		a.dropped = true
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		data, err := l.cache.Get(l.ctx, next.Key, l.fetch(next))
		l.mu.Lock()
		defer l.mu.Unlock()
		if err == nil && !l.closing {
			a.data = data
		}
		a.fetched = true
		arrived()
		a.settleLocked()
		close(a.done)
	}()
}

// rememberLocked notes key as fetched for a reader (see readAhead),
// forgetting the oldest beyond maxAhead.
func (l *Log) rememberLocked(key string) {
	if slices.Contains(l.ahead, key) {
		return
	}
	if len(l.ahead) == maxAhead {
		l.ahead = slices.Delete(l.ahead, 0, 1)
	}
	l.ahead = append(l.ahead, key)
}

// forgetFromLocked drops what the Log, its readers and the cache hold of
// the segments of the view at or above at, which truncation or a divergent
// store removes from the view: their keys would never be read again (keys
// name the epoch), so their bytes only take room.
func (l *Log) forgetFromLocked(at uint64) {
	for r := range l.readers {
		if r.held != nil && r.held.start >= at {
			r.held = nil
		}
		if r.next != nil && r.next.start >= at {
			r.dropNextLocked()
		}
	}
	for _, s := range l.segs {
		if s.Start >= at {
			l.cache.Forget(s.Key)
			if i := slices.Index(l.ahead, s.Key); i >= 0 {
				l.ahead = slices.Delete(l.ahead, i, i+1)
			}
		}
	}
	if h := l.newest; h != nil && h.start >= at {
		l.cache.Forget(h.key)
		l.newest = nil
	}
}

// missing handles err, the store's answer that seg, a segment of this Log's
// view below Released that a read at off located, does not exist. Two
// rules delete segments: a trim deletes those below its marker (Trim), and
// the dead-epoch rule those a newer epoch's start cuts off entirely
// (DeadSegments). So either seg was trimmed (by this Log after the read
// located it, or by another owner), or this Log's view is behind the
// store's (another writer started an epoch since this Log last read the
// store, or a late marker landed, and seg was deleted as dead), or seg is
// lost. It lists the stream afresh to tell which, in that order, without
// adopting anything and whatever writes of this Log are in flight:
//   - the listing holds the start of an epoch above seg's at or below
//     seg's start: seg is dead in the store's view, which this Log has not
//     seen, and the store differs from this Log below Released. A Refresh
//     answers that by fencing the Log; it is fenced here (ErrFenced), and
//     its readers and writers end as for any stale owner. This comes first,
//     also below the listing's trim point: a Log whose view never saw the
//     epoch is a stale owner's, whose attempt the current owner superseded,
//     and a stale attempt is fenced, never answered a loss (epoch markers
//     are never deleted, so a trim leaves this evidence in place);
//   - the read is below the listing's trim point: seg was trimmed:
//     ErrTrimmed, naming off and the trim point (never a fence: the bytes
//     were consumed by everyone who could read them, and only a stale
//     attempt, or a defect, reads there). A read at or above it whose
//     segment is gone falls through: the views differ there;
//   - otherwise no deletion rule explains seg's absence (a gap where it
//     was, a stored stream that ends below it, a late marker contradicting
//     the stream, or a listing that has not caught up): ErrSegmentLost;
//   - the listing fails: err with that, retryable.
//
// A segment this Log's own view located is never dead in that view, so
// the current owner's reads below its trim point stay ErrTrimmed.
func (l *Log) missing(ctx context.Context, seg Segment, off uint64, err error) error {
	objs, lerr := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if lerr != nil {
		return fmt.Errorf("%w (listing the stream to see why: %v)", err, lerr)
	}
	ix, _, berr := l.view(ctx, objs, nil)
	if errors.Is(berr, ErrContradicted) {
		return berr // final, and the Log is lost: see ErrContradicted
	}
	if berr != nil {
		// A gap where the segment was, or a late marker contradicting the
		// stream: either way it is not a failure a retry gets past.
		return fmt.Errorf("%w: %s at %d, and the stream as stored does not build (%v): %v", ErrSegmentLost, seg.Key, seg.Start, berr, err)
	}
	cut, dead := uint64(0), false
	for e, at := range ix.EpochStart {
		if e > seg.Epoch && at <= seg.Start && (!dead || at < cut) {
			cut, dead = at, true
		}
	}
	if !dead && off < ix.Start {
		return trimmedErr(off, ix.Start)
	}
	if !dead {
		return fmt.Errorf("%w: %s at %d, which no newer epoch in the store cuts off: %v", ErrSegmentLost, seg.Key, seg.Start, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.fenced {
		l.fenced = true
		l.notifyLocked()
	}
	return fmt.Errorf("%w: segment %s at %d, below released %d, is cut off by an epoch start at %d this log had not seen",
		ErrFenced, seg.Key, seg.Start, l.released, cut)
}
