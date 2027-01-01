package batch

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// released is one release record as its key shows it, with the running
// CRC-32C of its body once known.
type released struct {
	out, in uint64
	crc     uint32 // the record's streamCRC32C, when crcOK
	crcOK   bool
}

// lastRecord is the body of release record i of an Output, decoded.
type lastRecord struct {
	i   int
	rec releaseRecord
}

// Output is the released output of one port of a parallel node, read as an
// ordinary stream: an offset index built from the port's release records,
// one per released batch in input order. Record i spans
// [out(i), out(i+1)); the last one ends at End(). Once the node is trimmed
// the index begins at the trim marker (TrimPoint, the marker's out for the
// port), and a read below it is stream.ErrTrimmed. The index holds keys
// only; a record's body (its part list) is read when a read falls inside
// it, and the body last read is kept decoded. Record bodies and parts are
// read through the process's object cache (OpenOutput's cache), and the
// record bodies this Output writes enter it. It is safe for concurrent use
// by one writer (Release, Seal) and many readers. It meets stream.Source.
type Output struct {
	store objstore.Store
	k     Key
	port  string

	mu   sync.Mutex
	recs []released
	end  uint64
	crc  uint32 // CRC-32C of [0, end)
	// trimIn is the in-start of the trim marker the index begins at (0:
	// untrimmed); start is where the port's output then begins, startCRC
	// the CRC-32C of the output before it.
	trimIn uint64
	// trimBatches is the count of batches before that marker (its body's).
	trimBatches uint64
	start       uint64
	startCRC    uint32
	sealed      bool
	sealLen     uint64
	sealCRC     uint32
	broken      error // set by a release that contradicts the index
	last        *lastRecord
	objects     *segcache.Cache
	shared      *outputReader // ReadAt's
	subs        map[int]chan struct{}
	nextID      int
}

var _ stream.Source = (*Output)(nil)

// OpenOutput builds port's offset index from one LIST of the port's
// directory, one LIST of the node's trim markers and, when there is one,
// one GET of the highest (taken after the port's listing: see Load), one
// GET of the newest release record (its length and the stream's running
// checksum are in its body only) and, when the port is sealed, one GET of
// sealed.json. Its cost does not grow with the batches trimmed. A trimmed
// port's index begins at the marker: records of batches before it are
// passed over, present or not, and the first kept one must be the marker's
// own batch at the marker's out. It checks that input offsets strictly
// increase and output offsets never decrease, that the newest record is
// consistent, and that a sealed.json records the released length. Record
// bodies and parts are read through cache, nil for a cache of the
// Output's own that keeps nothing.
func OpenOutput(ctx context.Context, s objstore.Store, k Key, port string, cache *segcache.Cache) (*Output, error) {
	if err := checkPort(port); err != nil {
		return nil, err
	}
	o := newOutput(s, k, port, cache)
	hasSealed, err := o.list(ctx)
	if err != nil {
		return nil, err
	}
	sealedKey := o.sealedKey()
	trimIn, rec, trimmed, err := ReadTrim(ctx, s, k)
	if err != nil {
		return nil, err
	}
	if trimmed {
		// Records of batches before the marker are passed over, also one a
		// stale owner wrote there after the trim, at whatever offset.
		o.recs = slices.DeleteFunc(o.recs, func(r released) bool { return r.in < trimIn })
	}
	for i := 1; i < len(o.recs); i++ {
		if p, r := o.recs[i-1], o.recs[i]; r.in <= p.in || r.out < p.out {
			return nil, fmt.Errorf("batch: release record %s out of order after %s", releaseKey(k, port, r.out, r.in), releaseKey(k, port, p.out, p.in))
		}
	}
	if trimmed {
		tp, ok := rec.Ports[port]
		if !ok {
			return nil, fmt.Errorf("batch: the trim marker %s names no port %s: %w", trimKey(k, trimIn), port, ErrCorrupt)
		}
		crc, _ := tp.crc() // checked by ReadTrim
		if len(o.recs) > 0 && (o.recs[0].in != trimIn || o.recs[0].out != tp.Out) {
			r := o.recs[0]
			return nil, fmt.Errorf("batch: release record %s is the first after the trim marker %s, which places batch %d at %d: %w",
				releaseKey(k, port, r.out, r.in), trimKey(k, trimIn), trimIn, tp.Out, ErrCorrupt)
		}
		o.trimIn, o.trimBatches, o.start, o.startCRC = trimIn, rec.Batches, tp.Out, crc
		o.end, o.crc = tp.Out, crc
	}
	if n := len(o.recs); n > 0 {
		last := &o.recs[n-1]
		rec, err := o.loadRecord(ctx, *last, nil, o.prevCRCLocked(n-1))
		if err != nil {
			return nil, err
		}
		last.crc, last.crcOK = rec.StreamCRC32C, true
		o.end, o.crc = last.out+rec.Bytes, rec.StreamCRC32C
		o.last = &lastRecord{i: n - 1, rec: rec}
	}
	if hasSealed {
		data, _, err := s.Get(ctx, sealedKey)
		if err != nil {
			return nil, fmt.Errorf("batch: read %s: %w", sealedKey, err)
		}
		length, crc, err := stream.ParseSealedMarker(data)
		if err != nil {
			return nil, fmt.Errorf("batch: %s: %w", sealedKey, err)
		}
		if length != o.end {
			return nil, fmt.Errorf("batch: %s records %d bytes, release records hold %d", sealedKey, length, o.end)
		}
		o.sealed, o.sealLen, o.sealCRC = true, length, crc
	}
	return o, nil
}

func newOutput(s objstore.Store, k Key, port string, cache *segcache.Cache) *Output {
	if cache == nil {
		cache = segcache.New(0, nil)
	}
	o := &Output{store: s, k: k, port: port, objects: cache, subs: map[int]chan struct{}{}}
	o.shared = &outputReader{o: o}
	return o
}

// list fills o.recs from one LIST of the port's directory, every release
// record in key order (input order), and reports whether sealed.json is
// there.
func (o *Output) list(ctx context.Context) (hasSealed bool, err error) {
	dir := stream.PortPrefix(o.k.Prefix, o.streamKey())
	objs, err := o.store.List(ctx, dir)
	if err != nil {
		return false, fmt.Errorf("batch: list %s: %w", dir, err)
	}
	relDir, sealedKey := ReleasedPrefix(o.k, o.port), o.sealedKey()
	for _, obj := range objs {
		if obj.Key == sealedKey {
			hasSealed = true
			continue
		}
		rel, ok := strings.CutPrefix(obj.Key, relDir)
		out, in, keyOK := ParseReleaseKey(rel)
		if !ok || !keyOK || rel != offset(out)+"."+offset(in) {
			return false, fmt.Errorf("batch: unexpected object %s in a parallel node's port", obj.Key)
		}
		if n := len(o.recs); n > 0 && o.recs[n-1] == (released{out: out, in: in}) {
			continue // listed twice (a listing taken while keys change may show a key twice)
		}
		o.recs = append(o.recs, released{out: out, in: in})
	}
	return hasSealed, nil
}

// OpenHead opens the kept head of port of a trimmed node: the output
// below the trim marker that is still in the store, because a trim kept
// the release records whose output starts below keep and the parts of
// their batches (retention.recordBytes, see KeepRecorded). It is an
// Output from 0, never sealed, whose End is where the head stops: the end
// of the last such record whose records before it are all there, from
// the first batch on. Each record names the execution whose parts count,
// so another execution's parts are never read, and its parts are checked
// against it as OpenOutput's are. Records of batches at or after the
// marker, or whose output starts at or above keep, are not taken (a stale
// owner may write a record below the marker after a trim; it lies above
// what the trim kept). An untrimmed node, keep 0, or a head whose first
// record is gone has End 0. Costs: one LIST of the port, OpenOutput's
// LIST and GET of the trim marker, and one GET of the head's last record.
func OpenHead(ctx context.Context, s objstore.Store, k Key, port string, keep uint64, cache *segcache.Cache) (*Output, error) {
	if err := checkPort(port); err != nil {
		return nil, err
	}
	o := newOutput(s, k, port, cache)
	if keep == 0 {
		return o, nil
	}
	if _, err := o.list(ctx); err != nil {
		return nil, err
	}
	trimIn, rec, trimmed, err := ReadTrim(ctx, s, k)
	if err != nil {
		return nil, err
	}
	if !trimmed {
		o.recs = nil
		return o, nil
	}
	tp, ok := rec.Ports[port]
	if !ok {
		return nil, fmt.Errorf("batch: the trim marker %s names no port %s: %w", trimKey(k, trimIn), port, ErrCorrupt)
	}
	o.recs = slices.DeleteFunc(o.recs, func(r released) bool { return r.in >= trimIn || r.out >= keep })
	for i := 1; i < len(o.recs); i++ {
		if p, r := o.recs[i-1], o.recs[i]; r.in <= p.in || r.out < p.out {
			return nil, fmt.Errorf("batch: release record %s out of order after %s", releaseKey(k, port, r.out, r.in), releaseKey(k, port, p.out, p.in))
		}
	}
	if len(o.recs) == 0 || o.recs[0].out != 0 {
		o.recs = nil
		return o, nil
	}
	n := len(o.recs)
	last := &o.recs[n-1]
	lr, err := o.loadRecord(ctx, *last, nil, o.prevCRCLocked(n-1))
	if err != nil {
		return nil, err
	}
	if last.out+lr.Bytes > tp.Out {
		return nil, fmt.Errorf("batch: release record %s ends at %d, beyond %d where the trim marker %s begins the port: %w",
			releaseKey(k, port, last.out, last.in), last.out+lr.Bytes, tp.Out, trimKey(k, trimIn), ErrCorrupt)
	}
	last.crc, last.crcOK = lr.StreamCRC32C, true
	o.end, o.crc = last.out+lr.Bytes, lr.StreamCRC32C
	o.last = &lastRecord{i: n - 1, rec: lr}
	return o, nil
}

func (o *Output) streamKey() stream.Key {
	return stream.Key{Namespace: o.k.Namespace, RunUID: o.k.RunUID, Node: o.k.Node, Port: o.port}
}

// TrimPoint is where the index begins: the trim marker's out for the port,
// 0 when the node is not trimmed. Reads below it fail with
// stream.ErrTrimmed.
func (o *Output) TrimPoint() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.start
}

// TrimStart is the in-start of the trim marker the index begins at, 0 when
// untrimmed.
func (o *Output) TrimStart() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.trimIn
}

// TrimBatches is the number of batches before the trim marker the index
// begins at (TrimRecord.Batches), 0 when untrimmed.
func (o *Output) TrimBatches() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.trimBatches
}

// End is the released length.
func (o *Output) End() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.end
}

// Released is End, as stream.Source names it.
func (o *Output) Released() uint64 { return o.End() }

// Sealed reports the length and CRC-32C of sealed.json once the port is
// sealed.
func (o *Output) Sealed() (length uint64, crc32c uint32, sealed bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.sealLen, o.sealCRC, o.sealed
}

// SealedLength is Sealed as stream.Source has it.
func (o *Output) SealedLength() (length uint64, sealed bool) {
	length, _, sealed = o.Sealed()
	return length, sealed
}

// Fenced is always false: the commit marker, not a writer's epoch, decides
// what a parallel node's output is, so nothing fences its readers.
func (o *Output) Fenced() bool { return false }

// Subscribe returns a channel signalled when End or the sealed state
// changes, or the Output breaks. Signals coalesce while the subscriber is
// slow.
func (o *Output) Subscribe() (ch <-chan struct{}, cancel func()) {
	c := make(chan struct{}, 1)
	o.mu.Lock()
	id := o.nextID
	o.nextID++
	o.subs[id] = c
	o.mu.Unlock()
	return c, func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		delete(o.subs, id)
	}
}

func (o *Output) notifyLocked() {
	for _, c := range o.subs {
		select {
		case c <- struct{}{}:
		default:
		}
	}
}

// Release writes the release record of the batch at inStart, execution
// e's output p on this port, at End() with the stream's running checksum,
// and extends the index, waking readers. Calls are made by one goroutine
// at a time (the coordinator's release loop).
//
// Releasing the newest batch again writes the same record again, which is
// success; releasing an older batch again is success when its length
// agrees. A write that fails returns its error and leaves the Output as it
// was. An inconsistency (the batch is not after the newest, the port is
// sealed, a repeat of another length, or the store holds another body at
// the record's key) breaks the Output: every later read and Seal returns
// an error naming the record, rather than bytes at the wrong offsets.
func (o *Output) Release(ctx context.Context, inStart uint64, e Execution, p PortOutput) error {
	o.mu.Lock()
	if err := o.broken; err != nil {
		o.mu.Unlock()
		return err
	}
	if inStart < o.trimIn {
		// A batch before the trim marker: released by whoever wrote the
		// marker, and its records are gone. Nothing is written and o is not
		// broken; its caller's view of the node is behind the store's.
		o.mu.Unlock()
		return fmt.Errorf("batch: release of batch %d, before the trim marker at %d: %w", inStart, o.trimIn, ErrBelowTrim)
	}
	n := len(o.recs)
	end, crc := o.end, o.crc
	if j := sort.Search(n, func(j int) bool { return o.recs[j].in >= inStart }); j < n && o.recs[j].in == inStart {
		r, length := o.recs[j], o.lengthLocked(j)
		switch {
		case length != p.Bytes:
			return o.breakLocked(r.out, inStart, fmt.Errorf("released again with %d bytes, not %d", p.Bytes, length))
		case j < n-1:
			o.mu.Unlock()
			return nil
		}
		// The newest record, whose running checksum is always known (read
		// by OpenOutput or written here): the same body again.
		o.mu.Unlock()
		return o.write(ctx, r.out, inStart, r.crc, e, p)
	}
	switch {
	case o.sealed:
		return o.breakLocked(end, inStart, errors.New("the port is sealed"))
	case n > 0 && inStart <= o.recs[n-1].in:
		return o.breakLocked(end, inStart, fmt.Errorf("its batch is not after batch %d", o.recs[n-1].in))
	}
	o.mu.Unlock()
	if end+p.Bytes < end || p.Bytes > math.MaxInt64 {
		return fmt.Errorf("batch: release of batch %d: %d bytes at %d overflow the stream's length", inStart, p.Bytes, end)
	}
	streamCRC := wire.CRC32CCombine(crc, p.CRC32C, int64(p.Bytes))
	if err := o.write(ctx, end, inStart, streamCRC, e, p); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.recs = append(o.recs, released{out: end, in: inStart, crc: streamCRC, crcOK: true})
	o.end, o.crc = end+p.Bytes, streamCRC
	o.last = &lastRecord{i: n, rec: releaseRecord{Execution: e, PortOutput: p, StreamCRC32C: streamCRC}}
	o.notifyLocked()
	return nil
}

// write writes a release record, which then enters the cache; another
// body at its key breaks o.
func (o *Output) write(ctx context.Context, outStart, inStart uint64, streamCRC uint32, e Execution, p PortOutput) error {
	err := release(ctx, o.store, o.k, o.port, outStart, inStart, streamCRC, e, p)
	if err == nil {
		// The stored body is exactly this encoding: release wrote it, or
		// found it byte for byte.
		if data, err := encode(releaseRecord{Execution: e, PortOutput: p, StreamCRC32C: streamCRC}); err == nil {
			o.objects.Add(releaseKey(o.k, o.port, outStart, inStart), data)
		}
	}
	if errors.Is(err, errOtherBody) {
		o.mu.Lock()
		if o.broken == nil {
			o.broken = err
			o.notifyLocked()
		}
		o.mu.Unlock()
	}
	return err
}

// breakLocked marks o broken by the record at outStart.inStart for cause,
// wakes readers, unlocks o.mu and returns the error.
func (o *Output) breakLocked(outStart, inStart uint64, cause error) error {
	defer o.mu.Unlock()
	o.broken = fmt.Errorf("batch: release record %s: %w", releaseKey(o.k, o.port, outStart, inStart), cause)
	o.notifyLocked()
	return o.broken
}

// lengthLocked is the length of record i: up to the next record's start,
// or to End for the newest.
func (o *Output) lengthLocked(i int) uint64 {
	if i+1 < len(o.recs) {
		return o.recs[i+1].out - o.recs[i].out
	}
	return o.end - o.recs[i].out
}

// prevCRCLocked is the running checksum before record i, when known: that
// of the output before the index (0 untrimmed, else the trim marker's)
// before the first record, else the previous record's once its body was
// read or written in this Output's lifetime.
func (o *Output) prevCRCLocked(i int) *uint32 {
	if i == 0 {
		c := o.startCRC
		return &c
	}
	if p := o.recs[i-1]; p.crcOK {
		return &p.crc
	}
	return nil
}

// outputReader is a stream.Reader of an Output: it keeps the part it reads
// (the cached slice) outside the cache's budget until it moves on. Its
// fields are guarded by Output.mu.
type outputReader struct {
	o      *Output
	key    string
	data   []byte
	closed bool
}

// NewReader returns a Reader of o for one caller reading forward.
func (o *Output) NewReader() stream.Reader { return &outputReader{o: o} }

func (r *outputReader) ReadAt(ctx context.Context, off uint64, max int) ([]byte, error) {
	return r.o.read(ctx, r, off, max)
}

func (r *outputReader) Close() {
	r.o.mu.Lock()
	defer r.o.mu.Unlock()
	r.closed, r.key, r.data = true, "", nil
}

// held returns the part r holds under key.
func (r *outputReader) held(key string) ([]byte, bool) {
	r.o.mu.Lock()
	defer r.o.mu.Unlock()
	return r.data, r.key == key && r.data != nil
}

func (r *outputReader) hold(key string, data []byte) {
	r.o.mu.Lock()
	defer r.o.mu.Unlock()
	if !r.closed {
		r.key, r.data = key, data
	}
}

// ReadAt returns between 1 and max bytes at off, from one part at most, all
// below End(). It blocks until a byte at off is released; it returns
// stream.ErrEOF when off is the sealed end, an error beyond it, and
// ctx.Err() when ctx ends. A part whose length or CRC-32C differs from its
// release record, or a record whose body contradicts the index, is an
// error, never bytes. The bytes returned are those the cache holds: the
// caller must not modify them (see package segcache). ReadAt reads as one
// Reader shared by its callers; a caller reading forward takes its own
// (NewReader).
func (o *Output) ReadAt(ctx context.Context, off uint64, max int) ([]byte, error) {
	return o.read(ctx, o.shared, off, max)
}

// read is ReadAt by reader rd.
func (o *Output) read(ctx context.Context, rd *outputReader, off uint64, max int) ([]byte, error) {
	if max <= 0 {
		return nil, fmt.Errorf("batch: read at %d: max %d must be positive", off, max)
	}
	wake, unsubscribe := o.Subscribe()
	defer unsubscribe()
	for {
		o.mu.Lock()
		switch {
		case o.broken != nil:
			err := o.broken
			o.mu.Unlock()
			return nil, err
		case off < o.start:
			start := o.start
			o.mu.Unlock()
			return nil, trimmedErr(off, start)
		case o.sealed && off >= o.sealLen:
			length := o.sealLen
			o.mu.Unlock()
			if off == length {
				return nil, stream.ErrEOF
			}
			return nil, fmt.Errorf("batch: read at %d: beyond sealed end %d", off, length)
		case off < o.end:
			// The record holding off; zero-length ones start where the
			// next does and are passed over.
			i := sort.Search(len(o.recs), func(j int) bool { return o.recs[j].out > off }) - 1
			r, length, prev := o.recs[i], o.lengthLocked(i), o.prevCRCLocked(i)
			var cached *releaseRecord
			if o.last != nil && o.last.i == i {
				cached = &o.last.rec
			}
			o.mu.Unlock()
			data, err := o.readRecord(ctx, rd, i, r, length, prev, cached, off-r.out, max)
			if errors.Is(err, objstore.ErrNotFound) {
				return nil, o.missing(ctx, off, err)
			}
			return data, err
		}
		o.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// readRecord returns up to max bytes at within of record i (r, of length
// bytes, after a stream whose checksum is prev when known), from the part
// holding within. cached is the record's body when known.
func (o *Output) readRecord(ctx context.Context, rd *outputReader, i int, r released, length uint64, prev *uint32, cached *releaseRecord, within uint64, max int) ([]byte, error) {
	var rec releaseRecord
	if cached != nil {
		rec = *cached
	} else {
		var err error
		if rec, err = o.loadRecord(ctx, r, &length, prev); err != nil {
			return nil, err
		}
		o.mu.Lock()
		// The index may have moved meanwhile (a trim adopted): record i is
		// found again by its key.
		if j := o.indexLocked(r); j >= 0 {
			o.recs[j].crc, o.recs[j].crcOK = rec.StreamCRC32C, true
			o.last = &lastRecord{i: j, rec: rec}
		}
		o.mu.Unlock()
	}
	for seq, p := range rec.Parts {
		if within >= p.Len {
			within -= p.Len
			continue
		}
		key := PartKey(o.k, r.in, rec.Execution, o.port, seq)
		// Checked once, when fetched: the key names the execution, whose
		// part seq has one length and checksum in any record naming it.
		if data, ok := rd.held(key); ok {
			end := min(p.Len, within+uint64(max))
			return data[within:end:end], nil
		}
		// Let go of before the fetch, so that rd never holds two parts.
		rd.hold("", nil)
		data, err := o.objects.Get(ctx, key, func(ctx context.Context) ([]byte, error) {
			data, _, err := o.store.Get(ctx, key)
			if err != nil {
				return nil, fmt.Errorf("batch: read part %s: %w", key, err)
			}
			if uint64(len(data)) != p.Len || wire.CRC32C(data) != p.CRC32C {
				return nil, fmt.Errorf("batch: part %s: %d bytes, crc32c %08x; its release record says %d bytes, crc32c %08x",
					key, len(data), wire.CRC32C(data), p.Len, p.CRC32C)
			}
			return data, nil
		})
		if err != nil {
			return nil, err
		}
		rd.hold(key, data)
		end := min(p.Len, within+uint64(max))
		return data[within:end:end], nil
	}
	return nil, fmt.Errorf("batch: internal: offset beyond the parts of %s", releaseKey(o.k, o.port, r.out, r.in))
}

// loadRecord reads and checks the body of record r: a valid execution,
// parts that add up to its length and checksum, and, when known, the
// length the keys imply (want) and the running checksum before it (prev),
// which with the record's own checksum must give its streamCRC32C.
func (o *Output) loadRecord(ctx context.Context, r released, want *uint64, prev *uint32) (releaseRecord, error) {
	key := releaseKey(o.k, o.port, r.out, r.in)
	data, err := o.objects.Get(ctx, key, func(ctx context.Context) ([]byte, error) {
		data, _, err := o.store.Get(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("batch: read %s: %w", key, err)
		}
		return data, nil
	})
	if err != nil {
		return releaseRecord{}, err
	}
	var rec releaseRecord
	if err := decode(key, data, &rec); err != nil {
		return releaseRecord{}, err
	}
	if err := rec.Execution.check(); err != nil {
		return releaseRecord{}, fmt.Errorf("batch: %s: %w", key, err)
	}
	if err := rec.PortOutput.check(); err != nil {
		return releaseRecord{}, fmt.Errorf("batch: %s: %w", key, err)
	}
	if r.out+rec.Bytes < r.out || rec.Bytes > math.MaxInt64 {
		return releaseRecord{}, fmt.Errorf("batch: %s: %d bytes at %d overflow the stream's length", key, rec.Bytes, r.out)
	}
	if want != nil && rec.Bytes != *want {
		return releaseRecord{}, fmt.Errorf("batch: %s holds %d bytes, its place in the index %d", key, rec.Bytes, *want)
	}
	if prev != nil {
		if got := wire.CRC32CCombine(*prev, rec.CRC32C, int64(rec.Bytes)); got != rec.StreamCRC32C {
			return releaseRecord{}, fmt.Errorf("batch: %s: stream crc32c %08x, but the stream before it and its output give %08x", key, rec.StreamCRC32C, got)
		}
	}
	return rec, nil
}

// indexLocked is the index of record r in o.recs, -1 when it is not there
// (any more). The caller holds o.mu.
func (o *Output) indexLocked(r released) int {
	j := sort.Search(len(o.recs), func(j int) bool { return o.recs[j].in >= r.in })
	if j < len(o.recs) && o.recs[j].in == r.in && o.recs[j].out == r.out {
		return j
	}
	return -1
}

// ErrBelowTrim is wrapped by Release of a batch before the trim marker the
// Output's index begins at: whoever trimmed released it.
var ErrBelowTrim = errors.New("before the trim marker")

// missing is the error of a read at off whose record or part was not found
// (cause): the node's trim markers are listed, and if the highest begins
// the port's output above off the index adopts it and the read is
// stream.ErrTrimmed (a trim deleted what the read located), else cause.
func (o *Output) missing(ctx context.Context, off uint64, cause error) error {
	trimIn, rec, ok, err := ReadTrim(ctx, o.store, o.k)
	if err != nil {
		return fmt.Errorf("%w (listing the trim markers to see why: %v)", cause, err)
	}
	if !ok {
		return cause
	}
	tp, found := rec.Ports[o.port]
	if !found {
		return fmt.Errorf("%w (the trim marker %s names no port %s)", cause, trimKey(o.k, trimIn), o.port)
	}
	if err := o.Adopt(trimIn, tp, rec.Batches); err != nil {
		return err
	}
	if off < tp.Out {
		return trimmedErr(off, tp.Out)
	}
	return cause
}

// Adopt makes the index begin at the trim marker at trimIn, whose entry
// for the port is tp and whose count of batches before it is batches, unless it begins there or later already: records of
// batches before trimIn leave the index, and an index that ends before tp
// (it did not know the batches released up to the marker) ends at tp.Out
// with tp's checksum. A record kept that contradicts tp, or an end beyond
// tp.Out without a record at the marker, breaks o: the store holds output
// other than the marker says. Nothing is read from the store.
func (o *Output) Adopt(trimIn uint64, tp TrimPort, batches uint64) error {
	crc, err := tp.crc()
	if err != nil {
		return fmt.Errorf("batch: trim marker %s: port %s: %w (%w)", trimKey(o.k, trimIn), o.port, err, ErrCorrupt)
	}
	o.mu.Lock()
	if o.broken != nil {
		defer o.mu.Unlock()
		return o.broken
	}
	if trimIn <= o.trimIn {
		o.mu.Unlock()
		return nil
	}
	i := sort.Search(len(o.recs), func(j int) bool { return o.recs[j].in >= trimIn })
	switch {
	case i < len(o.recs) && (o.recs[i].in != trimIn || o.recs[i].out != tp.Out):
		r := o.recs[i]
		return o.breakLocked(r.out, r.in, fmt.Errorf("the trim marker %s places batch %d at %d", trimKey(o.k, trimIn), trimIn, tp.Out))
	case i == len(o.recs) && o.end > tp.Out:
		return o.breakLocked(o.end, trimIn, fmt.Errorf("the output reaches %d, beyond the trim marker's %d with no record of its batch", o.end, tp.Out))
	case i == len(o.recs):
		o.end, o.crc = tp.Out, crc
	}
	o.recs = slices.Clone(o.recs[i:])
	if o.last != nil {
		if o.last.i < i {
			o.last = nil
		} else {
			o.last.i -= i
		}
	}
	o.trimIn, o.trimBatches, o.start, o.startCRC = trimIn, batches, tp.Out, crc
	o.notifyLocked()
	o.mu.Unlock()
	return nil
}

// AdoptTrim reads the node's highest trim marker (one LIST, and one GET
// when there is one) and adopts it (Adopt); changed reports whether the
// index moved.
func (o *Output) AdoptTrim(ctx context.Context) (changed bool, err error) {
	trimIn, rec, ok, err := ReadTrim(ctx, o.store, o.k)
	if err != nil || !ok {
		return false, err
	}
	tp, found := rec.Ports[o.port]
	if !found {
		return false, fmt.Errorf("batch: the trim marker %s names no port %s: %w", trimKey(o.k, trimIn), o.port, ErrCorrupt)
	}
	before := o.TrimStart()
	if err := o.Adopt(trimIn, tp, rec.Batches); err != nil {
		return false, err
	}
	return o.TrimStart() != before, nil
}
