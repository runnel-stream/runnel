package stream

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/wire"
)

var (
	// ErrFenced means another writer created one of our object keys with
	// different content. The log stops accepting writes for good.
	ErrFenced = errors.New("stream: fenced by another writer")
	// ErrOffset is returned by Append at an offset beyond Next().
	ErrOffset = errors.New("stream: append offset beyond next")
	// ErrNoEpoch is returned by Append before StartEpoch or ResumeEpoch.
	ErrNoEpoch = errors.New("stream: no epoch started")
	// ErrSealed is returned by writes after Seal.
	ErrSealed = errors.New("stream: sealed")
	// ErrSuperseded is returned by appends to an epoch that Refresh found
	// superseded by a higher epoch in the store.
	ErrSuperseded = errors.New("stream: epoch superseded")
	// ErrSealRefused is returned by a Seal refused because another writer
	// started a newer epoch: the Log knows an epoch newer than the one it
	// seals, the seal's listing shows an epoch newer than the Log knows
	// (see sealedBody), or the epoch's successor key announces a start
	// (see sealLost). It comes with ErrFenced: the Log is fenced.
	ErrSealRefused = errors.New("stream: seal refused")
	// ErrStartLost: the epoch start did not happen, because its
	// predecessor's successor key says something else or another writer
	// already produced in the epoch. The Log has adopted the store's view
	// and has no pending start. It wraps neither ErrFenced nor ErrSealed.
	ErrStartLost = errors.New("stream: epoch start lost")

	errClosed = errors.New("stream: log closed")
)

const (
	// DefaultSegmentBytes is the default of Options.SegmentBytes.
	DefaultSegmentBytes = 8 << 20
	defaultSegmentAge   = time.Second
	initialBackoff      = 100 * time.Millisecond
	maxBackoff          = 5 * time.Second
	maxPollInterval     = 100 * time.Millisecond
	// defaultRefreshInterval paces a following Log's refreshes.
	defaultRefreshInterval = 3 * time.Second
	defaultRefreshTimeout  = 10 * time.Second
)

// Points at which Options.SuccessorHook is called.
const (
	PointStartKey    = "start:key"    // before the successor key is written
	PointStartMarker = "start:marker" // key decided for this start, before the epoch marker
	PointStartList   = "start:list"   // marker durable, before the listing
	PointSealKey     = "seal:key"     // listing done, before the successor key is written
	PointSealMarker  = "seal:marker"  // key decided for this seal, before sealed.json
)

// Options tunes a Log. Zero fields take defaults.
type Options struct {
	SegmentBytes int           // default 8 << 20
	SegmentAge   time.Duration // default time.Second
	Now          func() time.Time
	// Sleep waits d or until ctx ends; used for write-retry backoff.
	Sleep func(ctx context.Context, d time.Duration) error
	// RefreshInterval paces a following Log's refreshes (see Follow);
	// default 3 s.
	RefreshInterval time.Duration
	// RefreshTimeout bounds every Refresh, waiting for one in flight
	// included; default 10 s.
	RefreshTimeout time.Duration
	// RefreshWaitHook, if set, is called (for tests) when a Refresh finds
	// another refresh of the Log in flight and starts waiting for it.
	RefreshWaitHook func()
	// TokenBusyHook, if set, is called (for tests) when a Refresh finds a
	// write of the Log in flight (the write token held), before it skips
	// or, in RefreshAfterWrites, waits.
	TokenBusyHook func()
	// FlushHook, if set, is called (for tests) by Flush while it holds the
	// write token, before it writes.
	FlushHook func()
	// SegmentWritten, if set, is told of every segment object written, with
	// the time from its first attempt to durable, retries included (wall
	// clock, not Now). It must not block.
	SegmentWritten func(d time.Duration)
	// Cache is where the Log puts every segment it writes and reads every
	// segment it does not hold itself; the coordinator shares one among
	// all its Logs. Nil: a cache of the Log's own that keeps nothing (its
	// readers still share fetches).
	Cache *segcache.Cache
	// OnRelease, if set, is told by how much the released offset advanced,
	// each time this Log's own writes advance it (a flush in replay mode,
	// Release, Seal); not when Open or Refresh find it further on. It is
	// called with the Log's lock held and must not block.
	OnRelease func(n uint64)
	// SuccessorHook, if set, is called (for tests) by StartEpoch, Seal and
	// SealNewest at the Point… constants, holding the write token and not
	// the Log's lock.
	SuccessorHook func(k Key, point string)
	// ReserveAhead, if set, is asked before a segment of n bytes is fetched
	// ahead for a Reader; with ok false it is not. fetched is called once the
	// fetch is over, if it is made, and release once,
	// when that memory is free again, or the Reader has moved on to the
	// segment. back may be called at any time, on a goroutine of its own, to
	// have the Reader let go of it. The three are called with
	// the Log's lock held and must not block or call the Log.
	ReserveAhead func(n int64, back func()) (fetched, release func(), ok bool)
}

// Sizes bound the memory of a Log's writer side (SetSizes).
type Sizes struct {
	// Segment is how many buffered bytes are written at once, as one
	// segment; at most Options.SegmentBytes, which 0 stands for.
	Segment int
	// Buffer is the most the append buffer's array takes, for a caller that
	// never has more bytes than that buffered. 0: as append grows it. A
	// positive Buffer also has the Log drop its newest segment before it
	// copies the next one to write, so that it holds one of them at a time;
	// readers then depend on the cache for it.
	Buffer int
}

func (o Options) withDefaults() Options {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = DefaultSegmentBytes
	}
	if o.SegmentAge <= 0 {
		o.SegmentAge = defaultSegmentAge
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Sleep == nil {
		o.Sleep = sleepCtx
	}
	if o.RefreshInterval <= 0 {
		o.RefreshInterval = defaultRefreshInterval
	}
	if o.RefreshTimeout <= 0 {
		o.RefreshTimeout = defaultRefreshTimeout
	}
	if o.Cache == nil {
		o.Cache = segcache.New(0, nil)
	}
	return o
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// epochStart is an epoch start's epoch and offset, and pred, the newest
// epoch the Log knew when the start began: the epoch whose successor key
// the start claims.
type epochStart struct {
	epoch int
	at    uint64
	pred  int
}

// sealedMarker is the content of sealed.json.
type sealedMarker struct {
	Bytes  uint64 `json:"bytes"`
	CRC32C string `json:"crc32c"`
}

// Log is the writer side of one stream: it buffers appended bytes, flushes
// them as segment objects, and controls the released offset below which
// consumers may read. All methods are safe for concurrent use.
type Log struct {
	store  objstore.Store
	prefix string
	key    Key
	mode   Mode
	opts   Options

	ctx    context.Context // ends at Close
	cancel context.CancelFunc
	wg     sync.WaitGroup
	kick   chan struct{} // wakes the background flusher
	token  chan struct{} // held by whoever writes objects (flush, epoch change, seal), and by Refresh
	// refresh serialises Refresh: held for a whole refresh, taken before the
	// token (see Refresh for the lock order).
	refresh chan struct{}

	mu         sync.Mutex
	segs       []Segment         // valid view, contiguous from start to durable
	start      uint64            // where the view begins: the highest trim marker's offset, 0 if none
	startCRC   uint32            // CRC-32C of the stream's bytes [0, start), from that marker
	startEpoch int               // the highest epoch when that trim was decided, from that marker
	crcs       map[string]uint32 // whole-object CRC by segment key, when known
	durable    uint64
	released   uint64
	maxEpoch   int
	starts     map[int]uint64 // confirmed epoch-start markers: epoch → offset
	epoch      int            // epoch new segments are written under
	blockErr   error          // non-nil: why Append is refused
	fenced     bool
	lost       error // why the stream is lost (ErrContradicted); see Lost
	sealed     bool
	sealLen    uint64
	// An attempted successor key or marker write may have landed even
	// though it reported an error, so nothing may be written that
	// contradicts it: until it is settled only the same StartEpoch
	// (startPending) or Seal (sealPending) may run.
	startPending *epochStart
	sealPending  bool
	sealEpoch    int  // the epoch a pending seal seals, whose successor key it claims
	sealRunning  bool // a Seal holds the token

	sizes    Sizes     // see SetSizes; Segment is always set
	writing  int       // size of the copy the running flush writes
	planned  piece     // the newest piece a flush has tried to write
	buf      []byte    // bytes [durable, durable+len(buf))
	firstAt  time.Time // when buf's oldest byte was appended
	flushing bool
	snapEnd  uint64    // end offset of the bytes the running flush writes
	tailAt   time.Time // when the first byte past snapEnd was appended

	subs   map[int]chan struct{}
	nextID int

	follow      func() bool // see Follow
	refreshedAt time.Time   // the last refresh by following, or Open

	// Segment bytes for ReadAt: the newest segment this Log wrote, held
	// here outside the cache's budget so that a consumer keeping up is
	// never served from the store; every other segment through cache.
	cache  *segcache.Cache
	newest *heldSegment
	// ahead lists the keys of segments fetched for a reader whose middle
	// no read has crossed yet (see readAhead), at most maxAhead.
	ahead []string
	// closing is set by Close before it waits: no fetch ahead starts then.
	closing bool
	// readers are the open Readers, shared (ReadAt's) among them.
	readers map[*logReader]struct{}
	shared  *logReader
}

// Open loads the stream of k under prefix and starts the background flusher.
// Appends are refused until StartEpoch or ResumeEpoch. The stream is
// sealed when the successor key of its newest epoch says so, or, when that
// key is not listed or announces a start, when sealed.json is listed (see
// readSealed); a listed key that cannot be read fails the Open.
func Open(ctx context.Context, s objstore.Store, prefix string, k Key, mode Mode, o Options) (*Log, error) {
	if !validMode(mode) {
		return nil, fmt.Errorf("stream: unknown mode %q", mode)
	}
	objs, err := s.List(ctx, PortPrefix(prefix, k))
	if err != nil {
		return nil, fmt.Errorf("stream: open: %w", err)
	}
	ix, _, err := readView(ctx, s, prefix, k, objs, nil)
	if errors.Is(err, ErrContradicted) {
		return nil, err // final, its facts first: see ErrContradicted
	}
	if err != nil {
		return nil, fmt.Errorf("stream: open: %w", err)
	}
	l := &Log{
		store: s, prefix: prefix, key: k, mode: mode, opts: o.withDefaults(),
		kick: make(chan struct{}, 1), token: make(chan struct{}, 1), refresh: make(chan struct{}, 1),
		segs: ix.Segments, start: ix.Start, startCRC: ix.StartCRC, startEpoch: ix.StartEpoch, crcs: map[string]uint32{}, durable: ix.End,
		maxEpoch: ix.MaxEpoch, starts: maps.Clone(ix.EpochStart), blockErr: ErrNoEpoch,
		subs: map[int]chan struct{}{},
	}
	sealed, err := readSealed(ctx, s, prefix, k, objs, ix)
	if err != nil {
		return nil, fmt.Errorf("stream: open: %w", err)
	}
	if sealed {
		l.sealed, l.sealLen, l.blockErr = true, ix.End, ErrSealed
	}
	// No checkpoint is known here: checkpoint mode starts at 0 and the
	// coordinator releases to its checkpoint (CheckpointRelease).
	l.released = RecoveredRelease(mode, l.sealed, l.durable, nil, k.Port)
	l.refreshedAt = l.opts.Now()
	l.cache = l.opts.Cache
	l.sizes.Segment = l.opts.SegmentBytes
	l.shared = &logReader{l: l}
	l.readers = map[*logReader]struct{}{l.shared: {}}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	l.wg.Add(1)
	go l.flusher()
	return l, nil
}

// Close stops the background flusher and any fetch ahead, without flushing
// or sealing.
func (l *Log) Close() error {
	l.mu.Lock()
	l.closing = true
	for r := range l.readers {
		r.held = nil
		r.dropNextLocked()
	}
	l.mu.Unlock()
	l.cancel()
	l.wg.Wait()
	return nil
}

// StartEpoch flushes what the previous epoch buffered, durably records that
// epoch starts at offset at, truncates the valid view to at, and accepts
// appends from at. epoch must exceed every epoch seen; at must lie between
// Released() and Durable() (released bytes are never retracted), and in
// replay mode must equal Durable().
//
// Invariant (epochs and trimming): no epoch starts below the trim point.
// Within one Log: Trim never moves the trim point past Released, Released
// never moves back, and an epoch never starts below Released; at is also
// checked against the trim point this Log knows, for a Log opened on a
// trimmed stream whose Released has not yet been raised to its checkpoint
// (it starts at 0 in checkpoint mode). Across owners, this Log's view may
// be behind another owner's trim: what prevents an epoch start below that
// marker is Trim's caller (see Trim's contract); what detects one is the
// listing after this start's marker lands (listChecked), which
// fences this Log, and every view built from the store after it
// (checkTrimEpochs). An epoch may start exactly at the trim point.
//
// A start below the trim point this Log knows is refused with an error
// wrapping ErrTrimmed, before anything is written: it is final (the bytes
// below are gone), and the caller fails the node for good.
//
// The start first claims the successor key of P, the newest epoch the Log
// knows, saying "epoch starts at at" (claimSuccessor); only then does it
// write the epoch marker, and then it lists the stream once. Of two writers
// that both follow P, only one can start:
//   - the key says something else (a seal, another epoch, this epoch at
//     another offset): the start did not happen. Another start the key
//     announces is completed if it needs it, the Log adopts the store's
//     view and the error wraps ErrStartLost;
//   - the key says this start, but the listing after the marker shows a
//     segment of epoch, or epoch's own successor key (another writer started
//     the same epoch at the same offset and produced in it, or went on from
//     it: sealed the stream, or started the next epoch): the start is not
//     applied, the Log adopts the store's view and the error wraps
//     ErrStartLost.
//
// A lost start leaves nothing pending and does not by itself fence the Log
// (adopting the store's view fences it, as Refresh does, when the store
// differs from it below Released); the caller decides again from the
// adopted view.
//
// Once the key write has been attempted a failure leaves appends refused
// (ErrNoEpoch) and the start pending: the key, or the marker, may have
// landed. The way on is retrying with the same epoch and at (the retry
// claims the same predecessor's key), or, for a higher epoch, SettleStart
// first: the view a higher epoch's offset is chosen from must be refreshed
// after the pending start is settled (Refresh skips a log with one), so
// StartEpoch itself refuses while a start of another epoch is pending.
func (l *Log) StartEpoch(ctx context.Context, epoch int, at uint64) error {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.releaseToken()

	l.mu.Lock()
	if err := l.writeErrLocked(); err != nil {
		l.mu.Unlock()
		return err
	}
	retry := l.startPending != nil
	pred := l.maxEpoch
	switch {
	case retry && (l.startPending.epoch != epoch || l.startPending.at != at):
		p := *l.startPending
		l.mu.Unlock()
		return fmt.Errorf("stream: start epoch %d at %d: unconfirmed start of epoch %d at %d must be retried first",
			epoch, at, p.epoch, p.at)
	case retry:
		pred = l.startPending.pred
	case epoch <= l.maxEpoch:
		l.mu.Unlock()
		return fmt.Errorf("stream: start epoch %d: not above epoch %d", epoch, l.maxEpoch)
	}
	prev := l.blockErr
	l.blockErr = ErrNoEpoch
	l.mu.Unlock()

	err := l.flushHeld(ctx, true)
	l.mu.Lock()
	switch {
	case err != nil:
	case at > l.durable:
		err = fmt.Errorf("stream: start epoch %d at %d: beyond durable %d", epoch, at, l.durable)
	case at < l.start:
		// Before the released check: a start below the trim point is final
		// (ErrTrimmed), whatever else is wrong with it.
		err = fmt.Errorf("stream: start epoch %d at %d: %w", epoch, at, trimmedErr(at, l.start))
	case at < l.released:
		err = fmt.Errorf("stream: start epoch %d at %d: below released %d", epoch, at, l.released)
	case l.mode == ModeReplay && at != l.durable:
		err = fmt.Errorf("stream: start epoch %d at %d: replay must start at durable %d", epoch, at, l.durable)
	}
	if err != nil {
		if !retry {
			l.blockErr = prev
		}
		l.mu.Unlock()
		return err
	}
	p := epochStart{epoch: epoch, at: at, pred: pred}
	l.startPending = &p
	l.mu.Unlock()

	l.successorHook(PointStartKey)
	want := StartSuccessor(epoch, at)
	got, err := l.claimSuccessor(ctx, pred, want)
	if err != nil {
		return err // pending; see above
	}
	if got != want {
		if _, err := l.settleHeld(ctx, p); err != nil {
			return err // still pending
		}
		return fmt.Errorf("stream: start of epoch %d at %d: %w: epoch %d is followed by %s", epoch, at, ErrStartLost, pred, got)
	}

	l.successorHook(PointStartMarker)
	if err := l.putObject(ctx, EpochKey(l.prefix, l.key, epoch, at), nil); err != nil {
		return err // pending; see above
	}
	l.successorHook(PointStartList)
	ix, objs, err := l.listChecked(ctx, epoch, at)
	if err != nil {
		return err // pending; see above
	}
	next := SuccessorKey(l.prefix, l.key, epoch)
	followed := slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool { return o.Key == next })
	if followed || slices.ContainsFunc(objs, func(o objstore.ObjectInfo) bool {
		e, _, ok := ParseSegmentKey(o.Key)
		return ok && e == epoch
	}) {
		// Another writer started this same epoch at the same offset and
		// has produced in it, or has gone on from it (sealed the stream, or
		// started the next epoch): the epoch is its, not this Log's.
		sealed, err := readSealed(ctx, l.store, l.prefix, l.key, objs, ix)
		if err != nil {
			return fmt.Errorf("stream: start of epoch %d at %d: %w", epoch, at, err)
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		l.startPending = nil
		if l.refreshableLocked() {
			if err := l.adoptLocked(ix, sealed); err != nil {
				return err
			}
		}
		if followed {
			return fmt.Errorf("stream: start of epoch %d at %d: %w: another writer already went on from epoch %d (%s exists)",
				epoch, at, ErrStartLost, epoch, next)
		}
		return fmt.Errorf("stream: start of epoch %d at %d: %w: epoch %d already produced by another writer", epoch, at, ErrStartLost, epoch)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.startPending = nil
	l.truncateLocked(at)
	l.maxEpoch, l.epoch, l.blockErr = epoch, epoch, nil
	l.starts[epoch] = at
	l.notifyLocked()
	return nil
}

// successorHook calls Options.SuccessorHook, if set, at point.
func (l *Log) successorHook(point string) {
	if h := l.opts.SuccessorHook; h != nil {
		h(l.key, point)
	}
}

// listChecked lists the stream once its marker for epoch at at
// is durable (or, with epoch 0, before a seal) and makes the Log lost
// (fenced; see Lost) when an epoch starts below a trim marker another owner
// wrote after this Log last read the store (ErrContradicted). What it can
// see: every trim marker durable before its listing. What it cannot: a
// trim decided before this marker landed whose marker lands after the
// listing; that one is refused by the next view built from the store
// (every Open, Refresh, Trim, dead-segment pass, checkpoint cleanup and read
// API listing goes through readView), never sealed or trimmed over
// silently. A check that cannot be made (the listing, or the read of the
// marker, fails; or the listing does not build for another reason, which
// a retry may get past) fails the operation retryably: an epoch start
// stays pending and is retried as such, a seal is retried; neither
// proceeds unchecked. It returns the listing and its index. The caller
// holds the token, not l.mu.
func (l *Log) listChecked(ctx context.Context, epoch int, at uint64) (Index, []objstore.ObjectInfo, error) {
	what := fmt.Sprintf("start of epoch %d at %d", epoch, at)
	if epoch == 0 {
		what = "seal"
	}
	objs, err := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if err != nil {
		return Index{}, nil, fmt.Errorf("stream: %s: checking against trim markers: %w", what, err)
	}
	ix, _, err := l.view(ctx, objs, nil)
	if err != nil {
		return Index{}, nil, fmt.Errorf("stream: %s: checking against trim markers: %w", what, err)
	}
	return ix, objs, nil
}

// SettleStart settles an unconfirmed start of an epoch at or below upTo:
// one of a lower epoch, which no attempt would ever retry once its own is
// gone, or one of upTo itself, whose attempt is starting again. It reads
// the store and writes one thing only, the missing marker of a start that
// the successor key says happened (see settleHeld):
//   - the pending marker is in the store, or the successor key of the
//     start's predecessor holds exactly this start: the start happened.
//     The marker is written if it is missing and the start applied;
//   - the key holds something else: the start did not happen. Another
//     start the key announces is completed if it needs it, the pending
//     start is dropped and the store's view adopted at once, as Refresh
//     adopts it (or the Log is fenced when the store differs from it below
//     Released);
//   - there is no key: the pending start is dropped and the store's view
//     adopted, as above.
//
// A failed read or write leaves it pending and is retryable. A pending
// start above upTo, or none, is left alone. Refresh, which skips a log
// with a pending start, then brings the view up to date before a higher
// epoch's offset is chosen from it.
func (l *Log) SettleStart(ctx context.Context, upTo int) error {
	l.mu.Lock()
	p := l.startPending
	l.mu.Unlock()
	if p == nil || p.epoch > upTo {
		// Nothing to settle: the token is not waited for (a running Seal or
		// flush holds it, and a pending start excludes both).
		return nil
	}
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.releaseToken()
	l.mu.Lock()
	p = l.startPending
	err := l.writeErrLocked()
	l.mu.Unlock()
	switch {
	case p == nil || p.epoch > upTo:
		return nil // nothing to settle (a sealed or fenced log has no pending start to settle either)
	case err != nil:
		return err
	}
	_, err = l.settleHeld(ctx, *p)
	return err
}

// applyPendingStart applies p, the pending epoch start, as confirmed. The
// caller holds the token, not l.mu.
func (l *Log) applyPendingStart(p epochStart) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.startPending = nil
	l.truncateLocked(p.at)
	l.maxEpoch = max(l.maxEpoch, p.epoch)
	l.starts[p.epoch] = p.at
	l.notifyLocked()
}

// ResumeEpoch continues a live attempt: epoch must be the highest epoch in
// the stream. Appends are accepted from Durable(); no marker is written.
func (l *Log) ResumeEpoch(ctx context.Context, epoch int) error {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.releaseToken()

	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writeErrLocked(); err != nil {
		return err
	}
	if p := l.startPending; p != nil {
		return fmt.Errorf("stream: resume epoch %d: unconfirmed start of epoch %d at %d must be retried first",
			epoch, p.epoch, p.at)
	}
	if epoch < 1 || epoch != l.maxEpoch {
		return fmt.Errorf("stream: resume epoch %d: highest epoch is %d", epoch, l.maxEpoch)
	}
	l.epoch, l.blockErr = epoch, nil
	return nil
}

// Append adds p at stream offset offset. Bytes below Next() are a resend and
// are skipped; offset beyond Next() is ErrOffset.
func (l *Log) Append(offset uint64, p []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writeErrLocked(); err != nil {
		return err
	}
	if l.blockErr != nil {
		return l.blockErr
	}
	next := l.nextLocked()
	if offset > next {
		return fmt.Errorf("%w: offset %d, next %d", ErrOffset, offset, next)
	}
	end := offset + uint64(len(p))
	if end <= next {
		return nil
	}
	now := l.opts.Now()
	switch {
	case len(l.buf) == 0:
		l.firstAt = now
	case l.flushing && next == l.snapEnd:
		l.tailAt = now
	}
	l.buf = AppendWithin(l.buf, p[next-offset:], l.sizes.Buffer)
	if len(l.buf) >= l.sizes.Segment {
		select {
		case l.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// minBuffer is the smallest array AppendWithin makes.
const minBuffer = 64 << 10

// AppendWithin is append(buf, p...) that grows buf's array by doubling and
// never beyond limit bytes, unless the content itself is larger; with limit 0
// it is append.
func AppendWithin(buf, p []byte, limit int) []byte {
	need := len(buf) + len(p)
	if limit <= 0 || need <= cap(buf) {
		return append(buf, p...)
	}
	grown := make([]byte, len(buf), max(min(max(2*cap(buf), minBuffer), limit), need))
	copy(grown, buf)
	return append(grown, p...)
}

// SetSizes changes what the Log's writer side may hold from now on. What it
// holds already may be more until the bytes buffered are durable: see Within.
func (l *Log) SetSizes(z Sizes) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if z.Segment <= 0 || z.Segment > l.opts.SegmentBytes {
		z.Segment = l.opts.SegmentBytes
	}
	if z == l.sizes {
		return
	}
	l.sizes = z
	l.fitLocked()
	if len(l.buf) >= z.Segment {
		select {
		case l.kick <- struct{}{}:
		default:
		}
	}
}

// fitLocked lets go of what is larger than the sizes and not needed.
func (l *Log) fitLocked() {
	z := l.sizes
	if z.Buffer <= 0 {
		return
	}
	if cap(l.buf) > z.Buffer && len(l.buf) <= z.Buffer {
		l.buf = append(make([]byte, 0, len(l.buf)), l.buf...)
	}
	if l.newest != nil && len(l.newest.data) > z.Segment {
		l.newest = nil
	}
}

// piece is the content of one segment object: n bytes at start, of epoch.
type piece struct {
	epoch int
	start uint64
	n     int
}

// plannedLocked is the size the next object must have because a flush has
// tried to write it already, 0 if none has. A PUT that failed may have landed,
// its reply lost, so its key gets those bytes or none, whatever the sizes and
// the buffer have become since: other bytes would meet the stored object and
// fence the Log.
func (l *Log) plannedLocked() int {
	if p := l.planned; p.n > 0 && p.epoch == l.epoch && p.start == l.durable && p.n <= len(l.buf) {
		return p.n
	}
	return 0
}

// Within reports whether the writer side holds no more than z: an append
// buffer of z.Buffer bytes and one segment of z.Segment.
func (l *Log) Within(z Sizes) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return cap(l.buf) <= z.Buffer && max(l.writing, l.plannedLocked()) <= z.Segment &&
		(l.newest == nil || len(l.newest.data) <= z.Segment)
}

// Next is the next offset Append accepts.
func (l *Log) Next() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextLocked()
}

func (l *Log) nextLocked() uint64 { return l.durable + uint64(len(l.buf)) }

// Buffered is the number of appended bytes not yet durable.
func (l *Log) Buffered() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buf)
}

// Durable is the length of the valid view held in object storage.
func (l *Log) Durable() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.durable
}

// Fenced reports whether another writer has fenced the log.
func (l *Log) Fenced() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.fenced
}

// MaxEpoch is the highest epoch seen in the stream, 0 if none.
func (l *Log) MaxEpoch() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxEpoch
}

// EpochStart returns the offset of epoch's confirmed epoch-start marker;
// ok is false when the epoch has none.
func (l *Log) EpochStart(epoch int) (at uint64, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at, ok = l.starts[epoch]
	return at, ok
}

// EpochStartsAbove returns the start offsets of the epochs above epoch:
// confirmed epoch-start markers and an unconfirmed one, which may have
// landed. The order is unspecified.
func (l *Log) EpochStartsAbove(epoch int) []uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := epochStartsAbove(l.starts, epoch)
	if p := l.startPending; p != nil && p.epoch > epoch {
		out = append(out, p.at)
	}
	return out
}

// Superseded reports whether Refresh found the epoch this Log was writing
// superseded by a higher one in the store (appends get ErrSuperseded).
func (l *Log) Superseded() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return errors.Is(l.blockErr, ErrSuperseded)
}

// StartPending reports whether an epoch start of this Log is unconfirmed:
// its successor key or marker write was tried and may have landed (see
// StartEpoch).
func (l *Log) StartPending() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.startPending != nil
}

// Released is the offset below which consumers may read.
func (l *Log) Released() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.released
}

// Release raises the released offset to upTo, clamped to Durable() and, while
// an epoch start is unconfirmed, to that epoch's start. It acts only in
// checkpoint mode.
func (l *Log) Release(upTo uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mode != ModeCheckpoint {
		return
	}
	v := min(upTo, l.durable)
	if p := l.startPending; p != nil {
		// That marker may have landed and cut the stream at p.at.
		v = min(v, p.at)
	}
	if v > l.released {
		l.advanceReleasedLocked(v)
		l.notifyLocked()
	}
}

// advanceReleasedLocked raises the released offset to v, if v is above
// it, and tells OnRelease by how much.
func (l *Log) advanceReleasedLocked(v uint64) {
	if v <= l.released {
		return
	}
	if f := l.opts.OnRelease; f != nil {
		f(v - l.released)
	}
	l.released = v
}

// Flush writes everything buffered when it is called.
func (l *Log) Flush(ctx context.Context) error {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.releaseToken()
	if h := l.opts.FlushHook; h != nil {
		h()
	}
	return l.flushHeld(ctx, true)
}

// Seal seals the stream as the epoch this Log writes (the last StartEpoch or
// ResumeEpoch); a Log that writes none seals at the newest epoch it knows.
// It flushes, claims that epoch's successor key saying "sealed" with the
// length and CRC-32C of the whole valid stream (claimSuccessor), then writes
// sealed.json with the same values, and releases everything. It is
// idempotent. Of a trimmed stream it records what it would have recorded
// untrimmed: the trim marker's checksum of the bytes below the trim point,
// combined with the segments that remain.
//
// A seal is refused (an error wrapping ErrSealRefused and ErrFenced; the Log
// is fenced, nothing is released) when another writer started a newer epoch:
//   - the Log already knows an epoch newer than the one it seals (it is
//     superseded): refused before anything is written;
//   - the seal's listing shows an epoch newer than the Log knows (see
//     sealedBody);
//   - the successor key already announces a start: that start is completed
//     if it needs it (completeStart), and the seal refused as the listing
//     refuses it.
//
// A key that holds a seal with other values fences the Log (ErrFenced).
//
// Once the key write has been attempted a failure leaves writes refused
// (ErrSealed) and the seal pending: the key, or sealed.json, may have
// landed. Only the seal may be retried, and the retry seals the epoch the
// pending seal remembers.
func (l *Log) Seal(ctx context.Context) error {
	return l.seal(ctx, false)
}

// SealNewest seals at the newest epoch the Log knows, whatever epoch it
// wrote before: for a caller that completes that epoch's output with no
// writer of the stream live in this process (the coordinator's
// sealRemaining). Otherwise it is Seal.
func (l *Log) SealNewest(ctx context.Context) error {
	return l.seal(ctx, true)
}

// seal is Seal, or with newest SealNewest.
func (l *Log) seal(ctx context.Context, newest bool) error {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	if err := l.acquire(ctx); err != nil {
		return err
	}
	defer l.releaseToken()

	l.mu.Lock()
	l.sealRunning = true
	defer func() {
		l.mu.Lock()
		l.sealRunning = false
		l.mu.Unlock()
	}()
	if l.sealed {
		l.mu.Unlock()
		return nil
	}
	if l.fenced {
		err := l.fencedErrLocked()
		l.mu.Unlock()
		return err
	}
	if p := l.startPending; p != nil {
		l.mu.Unlock()
		return fmt.Errorf("stream: seal: unconfirmed start of epoch %d at %d must be retried first", p.epoch, p.at)
	}
	epoch := l.maxEpoch
	switch {
	case l.sealPending:
		epoch = l.sealEpoch
	case !newest && l.epoch != 0:
		epoch = l.epoch
	}
	if epoch < l.maxEpoch {
		// Superseded: another writer started a newer epoch after this one, and
		// a seal of this epoch would end the stream under it.
		l.fenced = true
		l.notifyLocked()
		err := fmt.Errorf("%w: seal of epoch %d of %s/%s is refused: this Log knows epoch %d (%w)",
			ErrSealRefused, epoch, l.key.Node, l.key.Port, l.maxEpoch, ErrFenced)
		l.mu.Unlock()
		return err
	}
	prev := l.blockErr
	l.blockErr = ErrSealed
	l.mu.Unlock()

	length, crc, body, err := l.sealedBody(ctx)
	l.mu.Lock()
	if err != nil {
		switch {
		case l.fenced:
			// Refused by the listing (ErrSealRefused), or fenced on the way:
			// nothing of this seal is tried again, so a retried seal is no
			// longer pending, as sealLost leaves it.
			l.sealPending = false
		case !l.sealPending:
			l.blockErr = prev
		}
		l.mu.Unlock()
		return err
	}
	l.sealPending, l.sealEpoch = true, epoch
	l.mu.Unlock()

	l.successorHook(PointSealKey)
	want := SealSuccessor(length, crc)
	got, err := l.claimSuccessor(ctx, epoch, want)
	if err != nil {
		return err // pending; see above
	}
	if got != want {
		return l.sealLost(ctx, epoch, want, got)
	}

	l.successorHook(PointSealMarker)
	err = l.putObject(ctx, SealedKey(l.prefix, l.key), body)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		return err // writes stay refused; see above
	}
	l.sealPending = false
	l.advanceReleasedLocked(length)
	l.sealed, l.sealLen, l.released = true, length, length
	l.notifyLocked()
	return nil
}

// sealedBody flushes and returns the stream length, its CRC-32C and the
// sealed.json content. The checksum starts from the trim marker's (that of
// the bytes below the trim point; 0 untrimmed) and combines the view's
// segments from there.
func (l *Log) sealedBody(ctx context.Context) (uint64, uint32, []byte, error) {
	if err := l.flushHeld(ctx, true); err != nil {
		return 0, 0, nil, err
	}
	// The one listing of a seal: a stream in which another owner started
	// an epoch below a trim marker (checkTrimEpochs) is never sealed. A
	// check that cannot be made (a failed listing) fails the seal
	// retryably, as in StartEpoch: it never proceeds unchecked.
	ix, _, err := l.listChecked(ctx, 0, 0)
	if err != nil {
		return 0, 0, nil, err
	}
	// Nor is a stream in which an epoch newer than this Log knows started:
	// another owner runs a newer attempt (this Log's writer is a zombie,
	// its pod alive beside a coordinator that no longer owns the run).
	// Its seal would record this Log's length over the newer epoch's
	// segments: every Open of the stream would refuse it for good. The Log
	// is fenced (ErrSealRefused, an ErrFenced). The same listing, no extra
	// request. This check stays beside the successor key: it is the only
	// protection against a coordinator that writes no key.
	//
	// A newer epoch that starts between this listing and the write of
	// sealed.json no longer strands the stream: the seal claims the
	// successor key of the epoch it seals before sealed.json, and that
	// start claims the same key, so only one of them can happen (see Seal).
	l.mu.Lock()
	known := l.maxEpoch
	if ix.MaxEpoch > known {
		l.fenced = true
		l.notifyLocked()
		l.mu.Unlock()
		return 0, 0, nil, fmt.Errorf("%w: seal of epoch %d of %s/%s is refused: epoch %d started in the store (%w)",
			ErrSealRefused, known, l.key.Node, l.key.Port, ix.MaxEpoch, ErrFenced)
	}
	// Nor is a stream whose listing is not this Log's view: more of it than
	// the Log holds (another writer of the same epoch wrote on, or this Log
	// was opened before the epoch's writer flushed), or a segment of the
	// Log's view missing or cut. The seal would record a length the store
	// does not hold, so nothing is written. What follows depends on whether
	// the seal was pending:
	//   - not pending: the Log is not fenced and the failure is retryable.
	//     Nothing of the seal was tried, so the Log may be refreshed, and
	//     the caller's next HELLO refreshes it and decides again;
	//   - pending (its key write was tried and may have landed): only the
	//     seal may run, and a Log with a pending seal is never refreshed,
	//     so its view can never come to match the store and every retry
	//     would fail the same way. The Log is fenced (ErrFenced), and seal
	//     clears the pending state: another writer owns what this Log
	//     holds, and the run is loaded again from the store.
	if div := divergence(l.segs, l.durable, ix); div != l.durable || ix.End != l.durable {
		durable, pending := l.durable, l.sealPending
		if pending {
			l.fenced = true
			l.notifyLocked()
		}
		l.mu.Unlock()
		if pending {
			return 0, 0, nil, fmt.Errorf("%w: pending seal of %s/%s: the store's view of the stream differs from this Log's (store ends at %d, Log at %d)",
				ErrFenced, l.key.Node, l.key.Port, ix.End, durable)
		}
		return 0, 0, nil, fmt.Errorf("stream: seal of %s/%s: the store's view of the stream differs from this Log's (store ends at %d, Log at %d)",
			l.key.Node, l.key.Port, ix.End, durable)
	}
	segs, length, crc := slices.Clone(l.segs), l.durable, l.startCRC
	l.mu.Unlock()

	for _, s := range segs {
		c, err := l.validCRC(ctx, s)
		if err != nil {
			return 0, 0, nil, err
		}
		crc = wire.CRC32CCombine(crc, c, int64(s.ValidLen))
	}
	body, err := SealedMarker(length, crc)
	return length, crc, body, err
}

// SealPending reports whether a Seal that is no longer running wrote, or
// tried to write, its successor key or sealed.json without confirming it:
// only the seal may run until it is retried.
func (l *Log) SealPending() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sealPending && !l.sealRunning
}

// Sealed reports whether the stream is sealed and its final length.
func (l *Log) Sealed() (sealed bool, length uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sealed, l.sealLen
}

// ReleasedSegments returns refs covering exactly [TrimPoint(), Released())
// in order (none when Released is below the trim point). It fails if a
// released segment is only partially valid or only partially released. A
// replay stream, whose producer verifies against these refs from offset
// 0, is never trimmed (Trim), so for it they start at 0.
func (l *Log) ReleasedSegments(ctx context.Context) ([]wire.SegmentRef, error) {
	l.mu.Lock()
	segs, released := slices.Clone(l.segs), l.released
	l.mu.Unlock()

	var refs []wire.SegmentRef
	for _, s := range segs {
		if s.Start >= released {
			break
		}
		if s.ValidLen != s.Len {
			return nil, fmt.Errorf("stream: released segment %s is only partially valid (%d of %d bytes)", s.Key, s.ValidLen, s.Len)
		}
		if s.Start+s.Len > released {
			return nil, fmt.Errorf("stream: released offset %d falls inside segment %s [%d,%d)", released, s.Key, s.Start, s.Start+s.Len)
		}
		crc, err := l.objectCRC(ctx, s)
		if err != nil {
			return nil, err
		}
		refs = append(refs, wire.SegmentRef{Start: s.Start, Len: s.Len, CRC: crc})
	}
	return refs, nil
}

// DeadSegments lists the stream's port afresh and returns the segments that
// listing's view calls dead (BuildView): segment objects that lie wholly at
// or above the start of a newer epoch, of an epoch below the newest. It
// decides from that one listing alone, never from this Log's view, which
// may be old. It returns nil while a start of this Log is pending, or the
// Log is fenced or superseded (another writer is live: the store's owner,
// which decides the same from the same store), and nil with an error when
// the listing fails or does not build into a view.
//
// Why no live run can need a dead segment (core section 8). Let S be a
// segment of epoch e that the listing L shows wholly at or above a, the
// lowest start of the epochs above e in L (an epoch's start is its marker,
// which every epoch start writes before any segment of its own, so it is
// durable in the store).
//   - No rule serves S. Every recovery rule starts a new epoch at an offset
//     below which the older epoch's bytes stay and at or above which none
//     was released: replay at the durable end of the view it starts from;
//     checkpoint at the out of a stored checkpoint, past which the dead
//     attempt's output was never released; atomic at 0, and an atomic
//     stream releases nothing before its seal. What a reader may be served
//     is re-derived from the store's view at every open and refresh, and
//     that view cuts e at a (BuildIndex), so no rule serves bytes of e at
//     or above a again, in any process that reads the store. A process
//     whose in-memory view is behind the store may still hold S in its view
//     and even below its Released (see the last paragraph); that view
//     already contradicts the store, and a read of S once it is deleted
//     fences that process.
//   - S stays dead. Writes after L are conditional creates of markers and
//     segments, which can only lower the cut of e; deletions by this rule
//     never raise it (deleting dead segments leaves the view unchanged, see
//     BuildView). So when another coordinator starts epoch g after L (both
//     believing they own the run) and writes g's first segments, nothing of
//     g is in L, so nothing of g is in the result; and nothing g's view
//     includes is either: g's view keeps of older epochs only bytes below
//     their cuts, which g only lowers, and S was already at or above its
//     cut in L. A writer of an old epoch that is still running somewhere
//     writes segments L does not hold (not deleted), or writes S's key
//     again after its deletion, which is dead again by the same cut.
//   - The newest epoch of L is never touched: it may be the epoch a live
//     attempt is writing now, also one whose segments this process has not
//     seen.
//   - A late epoch marker (a put that timed out and landed after the store
//     moved on) only adds a cut; when it contradicts the stream, the
//     listing does not build and nothing is returned.
//   - Deleting any subset of the result leaves the view of the rest
//     unchanged (BuildView), so a deletion cut short leaves a stream that
//     opens to the same view, and the next listing returns the rest.
//
// What a process whose view is behind the store sees. No object the
// store's view needs is ever deleted; but a Log's in-memory view can be
// behind the store: another coordinator (both believing they owned the
// run) started an epoch at a since this Log last read the store, or a
// higher epoch's marker landed late. That view may hold S, and Released
// may lie above a: in replay mode Released follows Durable, so this Log
// released S's bytes from its own writes before it knew of a. Bytes already
// delivered from S cannot be called back (the store's view now differs
// from them below this Log's Released, the two-owner hazard this rule does
// not create). A reader that reads S after its deletion gets ErrNotFound
// from the store; the Log then lists the stream (missing), finds that the
// store's view no longer holds S, and fences itself, as its next Refresh
// would: its readers and its writer end as for any stale owner, and the
// run is loaded again from the store. A reader holding S from before
// keeps serving those bytes until then; the cache entry of S is forgotten
// by the deleter. When this Log's view is the store's, S is not in it: the
// truncation at a newer epoch's start dropped S and every reader's hold of
// it (forgetFromLocked).
func (l *Log) DeadSegments(ctx context.Context) ([]objstore.ObjectInfo, error) {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	l.mu.Lock()
	skip := l.startPending != nil || l.fenced || errors.Is(l.blockErr, ErrSuperseded)
	l.mu.Unlock()
	if skip {
		return nil, nil
	}
	objs, err := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if err != nil {
		return nil, fmt.Errorf("stream: dead segments: %w", err)
	}
	l.mu.Lock()
	known := l.knownStartLocked()
	l.mu.Unlock()
	_, dead, err := l.view(ctx, objs, known)
	if err != nil {
		return nil, fmt.Errorf("stream: dead segments: %w", err)
	}
	return dead, nil
}

// Subscribe returns a channel signalled when Durable, Released or Sealed
// changes. Signals coalesce while the subscriber is slow.
func (l *Log) Subscribe() (ch <-chan struct{}, cancel func()) {
	c := make(chan struct{}, 1)
	l.mu.Lock()
	id := l.nextID
	l.nextID++
	l.subs[id] = c
	l.mu.Unlock()
	return c, func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.subs, id)
	}
}

func (l *Log) notifyLocked() {
	for _, c := range l.subs {
		select {
		case c <- struct{}{}:
		default:
		}
	}
}

// writeErrLocked is the error any write gets in a terminal state.
func (l *Log) writeErrLocked() error {
	switch {
	case l.lost != nil:
		return l.lost
	case l.fenced:
		return ErrFenced
	case l.sealed, l.sealPending:
		return ErrSealed
	case l.ctx.Err() != nil:
		return errClosed
	}
	return nil
}

// truncateLocked cuts the valid view to [TrimPoint(), at); at is never
// below the trim point (see StartEpoch).
func (l *Log) truncateLocked(at uint64) {
	i := 0
	for i < len(l.segs) && l.segs[i].Start < at {
		s := &l.segs[i]
		s.ValidLen = min(s.ValidLen, at-s.Start)
		i++
	}
	l.forgetFromLocked(at)
	l.segs = l.segs[:i]
	l.durable = at
}

// withLog returns ctx that also ends when the log is closed.
func (l *Log) withLog(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (l *Log) acquire(ctx context.Context) error {
	select {
	case l.token <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *Log) releaseToken() { <-l.token }

// flusher flushes in the background when the buffer holds a full segment or
// its oldest byte reaches SegmentAge.
func (l *Log) flusher() {
	defer l.wg.Done()
	poll := min(max(l.opts.SegmentAge/10, time.Millisecond), maxPollInterval)
	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-l.kick:
		case <-tick.C:
		}
		l.maybeRefresh()
		l.mu.Lock()
		aged := len(l.buf) > 0 && l.opts.Now().Sub(l.firstAt) >= l.opts.SegmentAge
		full := len(l.buf) >= l.sizes.Segment
		idle := l.fenced || (!aged && !full)
		l.mu.Unlock()
		if idle {
			continue
		}
		if l.acquire(l.ctx) != nil {
			return
		}
		// Failures leave the bytes buffered (or the log fenced); Flush and
		// Seal report them.
		_ = l.flushHeld(l.ctx, aged)
		l.releaseToken()
	}
}

// flushHeld writes buffered bytes as segments of at most Sizes.Segment; with
// all false only whole segments are written. A piece an earlier flush failed to
// write comes first, unchanged (plannedLocked). The caller holds the token.
func (l *Log) flushHeld(ctx context.Context, all bool) error {
	l.mu.Lock()
	if l.fenced {
		err := l.fencedErrLocked()
		l.mu.Unlock()
		return err
	}
	n := len(l.buf)
	if !all {
		n -= (n - l.plannedLocked()) % l.sizes.Segment
	}
	if n == 0 {
		l.mu.Unlock()
		return nil
	}
	start, epoch := l.durable, l.epoch
	l.flushing, l.snapEnd = true, start+uint64(n)
	if n < len(l.buf) {
		// The leftover already holds bytes as old as firstAt.
		l.tailAt = l.firstAt
	}
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.writing = 0
		l.flushing, l.tailAt = false, time.Time{}
		l.mu.Unlock()
	}()

	for off := 0; off < n; {
		// A copy, which the cache and the readers then keep and nobody
		// modifies. A PUT that read the buffer itself would pin its array
		// while appends grow a second one, up to the window's size each.
		l.mu.Lock()
		if l.sizes.Buffer > 0 {
			l.newest = nil
		}
		l.writing = l.plannedLocked()
		if l.writing == 0 {
			l.writing = min(l.sizes.Segment, n-off)
			l.planned = piece{epoch, l.durable, l.writing}
		}
		data := make([]byte, l.writing)
		copy(data, l.buf)
		l.mu.Unlock()
		segStart := start + uint64(off)
		key := SegmentKey(l.prefix, l.key, epoch, segStart)
		crc := wire.CRC32C(data)
		began := time.Now()
		if err := l.putObject(ctx, key, data); err != nil {
			return err
		}
		if f := l.opts.SegmentWritten; f != nil {
			f(time.Since(began))
		}
		m := uint64(len(data))
		l.mu.Lock()
		l.segs = append(l.segs, Segment{Epoch: epoch, Start: segStart, Len: m, ValidLen: m, Key: key})
		l.newest = &heldSegment{key: key, start: segStart, data: data}
		l.cache.Add(key, data)
		l.crcs[key] = crc
		l.durable += m
		l.writing = 0
		// The rest moves to the front of the same array, for the next
		// appends to fill it again.
		l.buf = l.buf[:copy(l.buf, l.buf[m:])]
		switch {
		case len(l.buf) == 0:
			l.buf, l.firstAt = nil, time.Time{}
		case l.durable == l.snapEnd:
			l.firstAt = l.tailAt
		}
		l.fitLocked()
		if l.mode == ModeReplay {
			l.advanceReleasedLocked(l.durable)
		}
		l.notifyLocked()
		l.mu.Unlock()
		off += len(data)
	}
	return nil
}

// putObject creates key with data, retrying any error but ErrExists with
// backoff until ctx ends. ErrExists is success when the stored object has
// the same size and CRC (an earlier attempt landed); otherwise the log is
// fenced.
func (l *Log) putObject(ctx context.Context, key string, data []byte) error {
	crc := wire.CRC32C(data)
	delay := initialBackoff
	for {
		err := l.store.PutIfAbsent(ctx, key, data, crc)
		if err == nil {
			return nil
		}
		if errors.Is(err, objstore.ErrExists) {
			size, got, herr := l.store.Head(ctx, key)
			if herr == nil {
				if size == int64(len(data)) && got == crc {
					return nil
				}
				l.mu.Lock()
				l.fenced = true
				l.notifyLocked()
				l.mu.Unlock()
				return fmt.Errorf("%w: %s holds %d bytes crc %08x, want %d bytes crc %08x",
					ErrFenced, key, size, got, len(data), crc)
			}
			err = herr
		}
		if cerr := ctx.Err(); cerr != nil {
			return fmt.Errorf("stream: put %s: %w (last error: %v)", key, cerr, err)
		}
		if serr := l.opts.Sleep(ctx, delay); serr != nil {
			return fmt.Errorf("stream: put %s: %w (last error: %v)", key, serr, err)
		}
		delay = min(delay*2, maxBackoff)
	}
}

// objectCRC returns the CRC of s's whole object, from memory or Head.
func (l *Log) objectCRC(ctx context.Context, s Segment) (uint32, error) {
	l.mu.Lock()
	crc, ok := l.crcs[s.Key]
	l.mu.Unlock()
	if ok {
		return crc, nil
	}
	size, crc, err := l.store.Head(ctx, s.Key)
	if err != nil {
		return 0, fmt.Errorf("stream: segment crc: %w", err)
	}
	if size != int64(s.Len) {
		return 0, fmt.Errorf("stream: segment %s has %d bytes, index says %d", s.Key, size, s.Len)
	}
	l.mu.Lock()
	l.crcs[s.Key] = crc
	l.mu.Unlock()
	return crc, nil
}

// validCRC returns the CRC of s's valid bytes, fetching the object when only
// a prefix of it is valid.
func (l *Log) validCRC(ctx context.Context, s Segment) (uint32, error) {
	if s.ValidLen == s.Len {
		return l.objectCRC(ctx, s)
	}
	data, _, err := l.store.Get(ctx, s.Key)
	if err != nil {
		return 0, fmt.Errorf("stream: segment crc: %w", err)
	}
	if uint64(len(data)) != s.Len {
		return 0, fmt.Errorf("stream: segment %s has %d bytes, index says %d", s.Key, len(data), s.Len)
	}
	return wire.CRC32C(data[:s.ValidLen]), nil
}

// Refresh brings the view up to what is in the store, for a Log that other
// processes may have written meanwhile: another coordinator that also
// believed it owned the run. It lists the stream once, decides whether it
// is sealed as Open does (the successor key of the newest epoch when the
// listing shows it, else sealed.json when the listing shows it; see
// readSealed) and adopts the stored view.
//
// Invariant: after a Refresh that adopted, the Log equals what Open gives
// on the same store (trim point, segments, Durable, MaxEpoch, epoch
// starts, the seal),
// except that Released never moves back. Durable may shrink: in checkpoint
// and atomic mode a higher epoch legitimately cuts durable bytes that were
// never released, and no reader has seen them. A seal releases
// everything; in replay mode Released is Durable. Subscribers are woken
// when anything changed. An epoch this Log was writing that the store shows
// superseded by a higher one refuses appends from then on (ErrSuperseded).
//
// A store whose stream differs from this Log below Released fences it
// (ErrFenced), as a conflicting write does. A Log whose own writes are in
// flight here (bytes buffered or being flushed, an unconfirmed epoch start
// or seal, or a writer operation holding the write token) is left alone,
// without waiting, as is a sealed or fenced one: its writer is live in this
// process and nobody else writes the stream. Safe to call concurrently with
// readers and writers.
//
// Refreshes of one Log run one at a time: a Refresh that arrives while
// another is in flight waits for it and then lists the store itself, so
// what it returns on reflects a LIST that started after it was called. The
// whole call, waiting included, is bounded by Options.RefreshTimeout (and
// ctx): a stalled store fails it with a context error, not a hang.
//
// Lock order: refresh → token → mu. Refresh waits (bounded) only for the
// refresh lock, holding nothing; it then only tries the token, so it never
// waits while holding the refresh lock (RefreshAfterWrites does wait for the
// token there, bounded; that keeps the order). Writers (StartEpoch, ResumeEpoch,
// Flush, Seal, the flusher's flush) take token → mu and never the refresh
// lock, so no cycle exists. Since only Refresh takes the refresh lock, a
// token found busy is held by a writer operation of this Log, never by
// another Refresh: skipping then is exactly "a writer is live here". The
// flusher's refresh (Follow) holds nothing and only tries the refresh lock:
// when a refresh is in flight it skips its turn, since that refresh
// already serves its readers (see maybeRefresh). A writer that waits for
// the token behind a Refresh's LIST waits at most RefreshTimeout.
func (l *Log) Refresh(ctx context.Context) error {
	return l.refreshView(ctx, true, false)
}

// RefreshAfterWrites is Refresh, except that a write of this Log in flight
// (the write token held) is waited for instead of skipped: what it returns
// on reflects the store after that write. The wait is bounded like the
// rest of the call (Options.RefreshTimeout and ctx); on expiry it fails
// with a context error. Waiting for the token while holding the refresh
// lock keeps the lock order (refresh → token → mu). It is meant for a
// caller that knows no new write can begin (the Log's writer is closed and
// only its last flush may still be running): a stream of new writes would
// keep it waiting until it expires.
func (l *Log) RefreshAfterWrites(ctx context.Context) error {
	return l.refreshView(ctx, true, true)
}

// refreshView is Refresh; with wait false it returns nil at once when
// another refresh is in flight instead of waiting for it; with waitToken
// it waits for a write in flight instead of skipping (RefreshAfterWrites).
func (l *Log) refreshView(ctx context.Context, wait, waitToken bool) error {
	ctx, cancel := l.withLog(ctx)
	defer cancel()
	ctx, cancelT := context.WithTimeout(ctx, l.opts.RefreshTimeout)
	defer cancelT()
	select {
	case l.refresh <- struct{}{}:
	default:
		if !wait {
			return nil
		}
		if h := l.opts.RefreshWaitHook; h != nil {
			h()
		}
		select {
		case l.refresh <- struct{}{}:
		case <-ctx.Done():
			if l.ctx.Err() != nil {
				return nil // closed: nothing to refresh, as refreshableLocked says
			}
			return fmt.Errorf("stream: refresh: waiting for the refresh in flight: %w", ctx.Err())
		}
	}
	defer func() { <-l.refresh }()
	// Not waited for (unless waitToken): refreshes hold the token only
	// under the refresh lock, held here, so whoever holds it now is a
	// writer operation of this Log (a flush, an epoch start or resume, a
	// seal), live in this process.
	select {
	case l.token <- struct{}{}:
	default:
		if h := l.opts.TokenBusyHook; h != nil {
			h()
		}
		if !waitToken {
			return nil
		}
		select {
		case l.token <- struct{}{}:
		case <-ctx.Done():
			if l.ctx.Err() != nil {
				return nil // closed: nothing to refresh
			}
			return fmt.Errorf("stream: refresh: waiting for the write in flight: %w", ctx.Err())
		}
	}
	defer l.releaseToken()
	l.mu.Lock()
	idle := l.refreshableLocked()
	l.mu.Unlock()
	if !idle {
		// Also after waiting for the write in flight (waitToken): when that
		// write, an ended session's final flush, failed and left bytes
		// buffered, nothing is listed and the view stays as it was. The
		// caller cannot tell; the bytes are written by the next flush, and
		// the next refresh lists.
		return nil
	}
	objs, err := l.store.List(ctx, PortPrefix(l.prefix, l.key))
	if err != nil {
		return fmt.Errorf("stream: refresh: %w", err)
	}
	l.mu.Lock()
	known := l.knownStartLocked()
	l.mu.Unlock()
	ix, _, err := l.view(ctx, objs, known)
	if err != nil {
		return fmt.Errorf("stream: refresh: %w", err)
	}
	sealed, err := readSealed(ctx, l.store, l.prefix, l.key, objs, ix)
	if err != nil {
		return fmt.Errorf("stream: refresh: %w", err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.refreshableLocked() {
		return nil // an append arrived meanwhile
	}
	return l.adoptLocked(ix, sealed)
}

// adoptLocked makes ix, the index of a listing of the store, and sealed,
// whether that listing holds the stream's seal, the Log's view (Refresh's
// invariant), or fences the Log when the store differs from it below
// Released. The caller holds the token and l.mu, and has checked
// refreshableLocked.
func (l *Log) adoptLocked(ix Index, sealed bool) error {
	div := divergence(l.segs, l.durable, ix)
	if div < l.released {
		l.fenced = true
		l.notifyLocked()
		return fmt.Errorf("%w: the stored stream differs at %d from what was released up to %d", ErrFenced, div, l.released)
	}
	changed := div < l.durable || ix.End != l.durable || ix.MaxEpoch != l.maxEpoch || sealed || ix.Start != l.start
	if div < l.durable {
		l.forgetFromLocked(div)
	}
	if ix.Start > l.start {
		// Another owner trimmed: what this Log holds below is gone.
		l.trimViewLocked(ix.Start, ix.StartCRC, ix.StartEpoch)
	}
	l.segs, l.durable = ix.Segments, ix.End
	l.start, l.startCRC, l.startEpoch = ix.Start, ix.StartCRC, ix.StartEpoch
	l.starts = maps.Clone(ix.EpochStart)
	l.maxEpoch = max(l.maxEpoch, ix.MaxEpoch)
	if l.epoch != 0 && l.maxEpoch > l.epoch && l.blockErr == nil {
		l.blockErr = fmt.Errorf("%w: epoch %d by epoch %d in the store", ErrSuperseded, l.epoch, l.maxEpoch)
	}
	// div >= released and the stored view holds this Log's segments up to
	// div, so ix.End >= released: Released stays within Durable.
	l.released = max(l.released, RecoveredRelease(l.mode, sealed, l.durable, nil, l.key.Port))
	if sealed {
		l.sealed, l.sealLen, l.blockErr = true, ix.End, ErrSealed
	}
	if changed {
		l.notifyLocked()
	}
	return nil
}

// refreshableLocked reports whether Refresh may change the view: no write
// of this Log is in flight, and it is neither sealed nor fenced.
func (l *Log) refreshableLocked() bool {
	return len(l.buf) == 0 && !l.flushing && l.startPending == nil && !l.sealPending && !l.sealRunning &&
		!l.sealed && !l.fenced && l.ctx.Err() == nil
}

// divergence returns the first offset below durable at which the view segs
// differs from ix (a segment missing, another object, or fewer valid
// bytes), or durable when ix holds all of segs. Segments of segs that end
// at or below ix.Start are trimmed in ix, not missing: they are skipped.
func divergence(segs []Segment, durable uint64, ix Index) uint64 {
	for _, s := range segs {
		if s.Start+s.ValidLen <= ix.Start {
			continue
		}
		n, _, ok := ix.Locate(s.Start)
		switch {
		case !ok || n.Start != s.Start || n.Key != s.Key:
			return s.Start
		case n.ValidLen < s.ValidLen:
			return s.Start + n.ValidLen
		}
	}
	return durable
}

// Follow makes the Log refresh itself (Refresh) every
// Options.RefreshInterval while it has subscribers, is not sealed and live
// reports true: no writer of the stream is live in this process, so another
// process may be writing it. A reader waiting at the end of such a Log then
// sees the other writer's bytes and seal. live is called without the Log's
// lock held.
func (l *Log) Follow(live func() bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.follow = live
}

// maybeRefresh is the flusher's turn at following. The interval restarts
// whether or not live allows a refresh, so live is asked at most once per
// interval.
func (l *Log) maybeRefresh() {
	l.mu.Lock()
	f := l.follow
	due := f != nil && len(l.subs) > 0 && l.refreshableLocked() &&
		l.opts.Now().Sub(l.refreshedAt) >= l.opts.RefreshInterval
	if due {
		l.refreshedAt = l.opts.Now()
	}
	l.mu.Unlock()
	if !due || !f() {
		return
	}
	// Bounded by RefreshTimeout, so a stalled store holds neither the write
	// token nor the refresh lock for longer. Not waiting: a refresh in
	// flight (a HELLO's, a reader's) already brings the view up to date, and
	// waiting for it would only list again under the token. A failure is
	// retried at the next interval; a contradiction fences the Log, which its
	// readers report.
	_ = l.refreshView(l.ctx, false, false)
}
