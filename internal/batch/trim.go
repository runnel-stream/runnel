package batch

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/wire"
)

// TrimPort is where a port's output begins after a trim, and the CRC-32C of
// all its output before that, as 8 hex digits: what sealed.json needs of
// the bytes that are gone.
type TrimPort struct {
	Out    uint64 `json:"out"`
	CRC32C string `json:"crc32c"`
}

// TrimRecord is the body of a trim marker (trimKey): per output port, where
// its output begins once the batches before the marker are gone, and how
// many batches lie before it.
type TrimRecord struct {
	Ports map[string]TrimPort `json:"ports"`
	// Batches is the number of batches before the marker, all released and
	// committed: the committed count a view that begins at the marker
	// starts from (it survives the trim and a reload). It is derived from
	// immutable records only (ReleaseView.Marker): the previous marker's
	// count plus the batches released between the two, so that two owners
	// trimming to the same in-start write the same body. A marker written
	// before the field existed (only a development store can hold one;
	// none was deployed) reads as 0: its view counts from the marker on.
	Batches uint64 `json:"batches"`
}

// NewTrimPort is the TrimPort of a port whose output begins at out, after
// output of CRC-32C crc.
func NewTrimPort(out uint64, crc uint32) TrimPort {
	return TrimPort{Out: out, CRC32C: fmt.Sprintf("%08x", crc)}
}

// crc decodes p's checksum.
func (p TrimPort) crc() (uint32, error) {
	c, err := strconv.ParseUint(p.CRC32C, 16, 32)
	if err != nil || len(p.CRC32C) != 8 {
		return 0, fmt.Errorf("malformed crc32c %q", p.CRC32C)
	}
	return uint32(c), nil
}

// ErrTrimNotNow is returned by Trim when its guard no longer holds
// immediately before the marker would be written: nothing was written.
var ErrTrimNotNow = errors.New("batch: trim: its guard no longer holds; nothing written")

// errStopListing ends a paged listing early; never returned.
var errStopListing = errors.New("batch: stop listing")

// marker is a trim marker as listed.
type marker struct {
	in  uint64
	obj objstore.ObjectInfo
}

// listTrims returns the node's trim markers, ascending, from one LIST of
// their directory.
func listTrims(ctx context.Context, s objstore.Store, k Key) ([]marker, error) {
	dir := batchesPrefix(k) + trimDir
	objs, err := s.List(ctx, dir)
	if err != nil {
		return nil, fmt.Errorf("batch: list %s: %w", dir, err)
	}
	var out []marker
	for _, o := range objs {
		in, ok := parseOffset(strings.TrimPrefix(o.Key, dir))
		if !ok {
			return nil, fmt.Errorf("batch: malformed key %s", o.Key)
		}
		out = append(out, marker{in, o})
	}
	return out, nil
}

// TrimStart is the in-start of the node's highest trim marker, the first
// batch any view of the node keeps; 0 when the node is not trimmed. One
// LIST. A marker below it is one a later trim has not deleted yet.
func TrimStart(ctx context.Context, s objstore.Store, k Key) (uint64, error) {
	ms, err := listTrims(ctx, s, k)
	if err != nil || len(ms) == 0 {
		return 0, err
	}
	return ms[len(ms)-1].in, nil
}

// ReadTrim returns the node's highest trim marker: its in-start and body;
// ok is false when the node is not trimmed. One LIST and one GET. A marker
// deleted between the two (a newer trim) is an error: reading again finds
// the newer one.
func ReadTrim(ctx context.Context, s objstore.Store, k Key) (inStart uint64, rec TrimRecord, ok bool, err error) {
	in, err := TrimStart(ctx, s, k)
	if err != nil || in == 0 {
		return 0, TrimRecord{}, false, err
	}
	rec, err = readTrimRecord(ctx, s, k, in)
	if err != nil {
		return 0, TrimRecord{}, false, err
	}
	return in, rec, true, nil
}

func readTrimRecord(ctx context.Context, s objstore.Store, k Key, in uint64) (TrimRecord, error) {
	key := trimKey(k, in)
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return TrimRecord{}, fmt.Errorf("batch: read %s: %w", key, err)
	}
	var rec TrimRecord
	if err := decode(key, data, &rec); err != nil {
		return TrimRecord{}, err
	}
	for port, p := range rec.Ports {
		if err := checkPort(port); err != nil {
			return TrimRecord{}, fmt.Errorf("batch: %s: %w (%w)", key, err, ErrCorrupt)
		}
		if _, err := p.crc(); err != nil {
			return TrimRecord{}, fmt.Errorf("batch: %s: port %s: %w (%w)", key, port, err, ErrCorrupt)
		}
	}
	return rec, nil
}

// Trim drops the batches before inStart: it writes the marker, then
// returns the objects to delete (cut, commit, release, part and failure
// objects of those batches, older markers). rec is the marker's body: for
// every output port of the node, where its output begins at inStart and the
// checksum of all output before, and the number of batches before inStart;
// the caller derives it from the store's release records and the previous
// marker (ReleaseView.Marker).
//
// guard (nil: none) is evaluated immediately before the marker is written,
// after Trim's own listing of the markers: when it is false, Trim writes
// nothing and returns ErrTrimNotNow. The marker write is the irreversible
// step of a trim.
//
// The marker is created by conditional create. An existing marker with the
// same body is success (an earlier attempt landed, or another owner decided
// the same trim from the same records, which are immutable); another body,
// in a port's entry or in the count, is a contradiction, ErrConflict: this
// trim writes nothing and adopts nothing, and whoever holds the node adopts
// the stored marker, with its count, at its next read of the store. When the store already holds a marker at or
// above inStart, Trim writes nothing and returns what lies below the
// highest one: a view begins there.
//
// Only once the marker is durable does it list what to delete, from offset
// 0 of every kind of record up to the highest marker, never from memory: so
// it also returns what a deletion cut short left below an older marker and
// what a stale owner wrote there after it (a view ignores both), and every
// call finishes what the last one left. Whoever deletes the garbage may do
// so in any order and stop anywhere: every view built from the store begins
// at the highest marker and ignores what lies below, present or not. Trim
// deletes nothing.
//
// Whether the batches before inStart may go at all is the caller's to
// decide (coord's janitor, whose comment gives the argument).
func Trim(ctx context.Context, s objstore.Store, k Key, inStart uint64, rec TrimRecord, guard func() bool) (garbage []objstore.ObjectInfo, err error) {
	ports := rec.Ports
	if inStart == 0 {
		return nil, errors.New("batch: trim to 0")
	}
	if len(ports) == 0 {
		return nil, errors.New("batch: trim of a node without output ports")
	}
	for port, p := range ports {
		if err := checkPort(port); err != nil {
			return nil, err
		}
		if _, err := p.crc(); err != nil {
			return nil, fmt.Errorf("batch: trim: port %s: %w", port, err)
		}
	}
	ms, err := listTrims(ctx, s, k)
	if err != nil {
		return nil, err
	}
	if n := len(ms); n > 0 && ms[n-1].in >= inStart {
		inStart = ms[n-1].in
	} else {
		if guard != nil && !guard() {
			return nil, ErrTrimNotNow
		}
		if err := putTrim(ctx, s, k, inStart, rec); err != nil {
			return nil, err
		}
	}
	return trimGarbage(ctx, s, k, inStart, slices.Sorted(maps.Keys(ports)), ms)
}

// putTrim creates the marker of a trim to inStart with body rec; the same
// body there already is success.
func putTrim(ctx context.Context, s objstore.Store, k Key, inStart uint64, rec TrimRecord) error {
	key := trimKey(k, inStart)
	data, err := encode(rec)
	if err != nil {
		return err
	}
	switch err := s.PutIfAbsent(ctx, key, data, wire.CRC32C(data)); {
	case err == nil:
		return nil
	case !errors.Is(err, objstore.ErrExists):
		return fmt.Errorf("batch: write %s: %w", key, err)
	}
	have, err := readTrimRecord(ctx, s, k, inStart)
	if err != nil {
		return err
	}
	if !maps.Equal(have.Ports, rec.Ports) || have.Batches != rec.Batches {
		return fmt.Errorf("batch: %s holds %+v with %d batches before it, the release records give %+v with %d: %w",
			key, have.Ports, have.Batches, rec.Ports, rec.Batches, ErrConflict)
	}
	return nil
}

// trimGarbage lists what a trim to inStart leaves to delete: every cut,
// commit, failure and part object of a batch before inStart, every release
// record of ports of such a batch, then the markers ms below inStart.
func trimGarbage(ctx context.Context, s objstore.Store, k Key, inStart uint64, ports []string, ms []marker) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	dir := batchesPrefix(k)
	for _, kind := range []string{cutDir, commitDir, failDir, outDir} {
		err := s.ListPages(ctx, dir+kind, "", func(page []objstore.ObjectInfo) error {
			for _, o := range page {
				start, ok := parseOffset(strings.SplitN(strings.TrimPrefix(o.Key, dir+kind), "/", 2)[0])
				if !ok {
					return fmt.Errorf("batch: malformed key %s", o.Key)
				}
				if start >= inStart {
					return errStopListing
				}
				out = append(out, o)
			}
			return nil
		})
		if err != nil && !errors.Is(err, errStopListing) {
			return nil, fmt.Errorf("batch: list %s: %w", dir+kind, err)
		}
	}
	for _, port := range ports {
		prefix := ReleasedPrefix(k, port)
		objs, err := s.List(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("batch: list %s: %w", prefix, err)
		}
		for _, o := range objs {
			if _, in, ok := ParseReleaseKey(o.Key); ok && in < inStart {
				out = append(out, o)
			}
		}
	}
	for _, m := range ms {
		if m.in < inStart {
			out = append(out, m.obj)
		}
	}
	return out, nil
}

// trimmedErr is stream.ErrTrimmed for a read at off of a port whose output
// now begins at start.
func trimmedErr(off, start uint64) error {
	return fmt.Errorf("%w: offset %d is below %d, where the output now begins", stream.ErrTrimmed, off, start)
}

// ReleaseView is a node's released batches as the store lists them, from
// its highest trim marker on: what a decision to trim the node, or its
// input, rests on.
type ReleaseView struct {
	// TrimStart is the in-start of the highest trim marker, 0 untrimmed.
	TrimStart uint64
	// Batches are the batches released on every port, in input order,
	// from TrimStart on.
	Batches []ReleasedBatch
	ports   []string
	recs    map[string][]released // per port, every record listed from TrimStart on
}

// ReleasedBatch is one batch released on every port: its input start and,
// per port, where its output begins and ends. End is 0 for a port where it
// is the newest record listed (its length is in its body only).
type ReleasedBatch struct {
	In       uint64
	Out, End map[string]uint64
}

// ListReleased lists the release records of the node's ports, one LIST per
// port, then its trim markers, one LIST (after the records, as Load does:
// a record of a batch at or above the highest marker listed that existed
// when the records were listed was never deleted, so it is in the earlier
// listing; one written after it is not, and fewer batches count as
// released, which only lowers what a decision allows). Records of batches
// before the marker are passed
// over. A batch counts as released once every port has its record: the
// coordinator releases batches in input order, every port of one before
// the next, so the released batches are a prefix of every port's records.
func ListReleased(ctx context.Context, s objstore.Store, k Key, ports []string) (*ReleaseView, error) {
	v := &ReleaseView{ports: slices.Clone(ports), recs: map[string][]released{}}
	for _, port := range ports {
		if err := checkPort(port); err != nil {
			return nil, err
		}
		prefix := ReleasedPrefix(k, port)
		objs, err := s.List(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("batch: list %s: %w", prefix, err)
		}
		for _, o := range objs {
			out, in, ok := ParseReleaseKey(o.Key)
			if !ok || strings.TrimPrefix(o.Key, prefix) != offset(out)+"."+offset(in) {
				return nil, fmt.Errorf("batch: unexpected object %s in a parallel node's port", o.Key)
			}
			r := released{out: out, in: in}
			if rs := v.recs[port]; len(rs) > 0 && rs[len(rs)-1] == r {
				continue // listed twice (a listing taken while keys change may show a key twice)
			}
			v.recs[port] = append(v.recs[port], r)
		}
	}
	trimStart, err := TrimStart(ctx, s, k)
	if err != nil {
		return nil, err
	}
	v.TrimStart = trimStart
	for _, port := range ports {
		rs := slices.DeleteFunc(v.recs[port], func(r released) bool { return r.in < trimStart })
		for i := 1; i < len(rs); i++ {
			if rs[i].in <= rs[i-1].in || rs[i].out < rs[i-1].out {
				return nil, fmt.Errorf("batch: release record %s out of order after %s: %w",
					releaseKey(k, port, rs[i].out, rs[i].in), releaseKey(k, port, rs[i-1].out, rs[i-1].in), ErrCorrupt)
			}
		}
		v.recs[port] = rs
	}
	if len(ports) == 0 {
		return v, nil
	}
	for i, r := range v.recs[ports[0]] {
		b := ReleasedBatch{In: r.in, Out: map[string]uint64{}, End: map[string]uint64{}}
		for _, port := range ports {
			rs := v.recs[port]
			if i >= len(rs) || rs[i].in != r.in {
				return v, nil
			}
			b.Out[port] = rs[i].out
			if i+1 < len(rs) {
				b.End[port] = rs[i+1].out
			}
		}
		v.Batches = append(v.Batches, b)
	}
	return v, nil
}

// TrimPorts is the body of a trim marker naming Batches[i] as the first
// batch kept: per port, where that batch's output begins, and the stream
// checksum of the record before it, read from the store (one GET per
// port). i must be above 0: the batch before it is released and listed.
//
// It lists nothing after its reads; Trim, its only use, does: Trim lists the
// markers before it writes, and writes nothing when one lies at or above
// Batches[i]. A record read here that is not the store's original (deleted
// by another owner's trim and written again by a stale owner) needs a
// marker above Batches[i-1], so at or above Batches[i] (markers lie at batch
// starts), durable before the read: Trim's listing shows it, and the body
// computed from that record is never written. (A record written again
// carries the same body anyway: a stale owner never releases with a commit
// below a marker; and its length is checked against the listing here.)
func (v *ReleaseView) TrimPorts(ctx context.Context, s objstore.Store, k Key, i int) (map[string]TrimPort, error) {
	if i <= 0 || i >= len(v.Batches) {
		return nil, fmt.Errorf("batch: trim ports of batch %d of %d released", i, len(v.Batches))
	}
	prev, b := v.Batches[i-1], v.Batches[i]
	out := map[string]TrimPort{}
	for _, port := range v.ports {
		key := releaseKey(k, port, prev.Out[port], prev.In)
		data, _, err := s.Get(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("batch: read %s: %w", key, err)
		}
		var rec releaseRecord
		if err := decode(key, data, &rec); err != nil {
			return nil, err
		}
		if prev.Out[port]+rec.Bytes != b.Out[port] {
			return nil, fmt.Errorf("batch: %s holds %d bytes, its place in the index %d: %w", key, rec.Bytes, b.Out[port]-prev.Out[port], ErrCorrupt)
		}
		out[port] = NewTrimPort(b.Out[port], rec.StreamCRC32C)
	}
	return out, nil
}

// Marker is the body of a trim marker naming Batches[i] as the first batch
// kept: its ports (TrimPorts) and the number of batches before it, which is
// the count of the marker at TrimStart (one GET of that marker; 0 when the
// node is not trimmed) plus i, the batches released from TrimStart up to
// Batches[i]. Both terms come from immutable records only: batch starts
// (release record keys) and the body of an earlier marker, itself computed
// so. Two owners trimming to the same in-start therefore compute the same
// count, whichever marker each one's view began at: a view that began at a
// lower marker m counts the batches from m, and m's count is the batches
// before m. The view must begin at its marker (Batches[0] is the batch at
// TrimStart; the records are listed before the markers, and the records of
// the batch at the highest marker are never deleted, so a listing that
// shows any batch at or above it shows that one); otherwise it is an error.
// A marker at TrimStart that is gone when it is read (a newer trim deleted
// it) is ErrTrimmedMeanwhile: deciding again finds the newer view.
//
// Like TrimPorts it lists nothing after its reads; Trim does. A marker
// body read here is the store's: a marker is never written again with
// another body (its create fails while it exists, and a create after its
// deletion computes the same body by the argument above).
func (v *ReleaseView) Marker(ctx context.Context, s objstore.Store, k Key, i int) (TrimRecord, error) {
	ports, err := v.TrimPorts(ctx, s, k, i)
	if err != nil {
		return TrimRecord{}, err
	}
	if v.Batches[0].In != v.TrimStart {
		return TrimRecord{}, fmt.Errorf("batch: the first released batch listed starts at %d, not at the trim marker's %d: %w",
			v.Batches[0].In, v.TrimStart, ErrTrimmedMeanwhile)
	}
	var below uint64
	if v.TrimStart > 0 {
		prev, err := readTrimRecord(ctx, s, k, v.TrimStart)
		if errors.Is(err, objstore.ErrNotFound) {
			return TrimRecord{}, fmt.Errorf("%w: %w", err, ErrTrimmedMeanwhile)
		}
		if err != nil {
			return TrimRecord{}, err
		}
		below = prev.Batches
	}
	return TrimRecord{Ports: ports, Batches: below + uint64(i)}, nil
}

// FirstUnreleased is the input offset of the node's first batch that is not
// released: the end of the newest batch released on every port (from its
// cut, one GET, then one LIST of the trim markers), or TrimStart when none
// is listed. A cut that a newer trim deleted meanwhile is an error, and so
// is one read while a marker lies above its batch: deciding again finds the
// newer view.
//
// Why the marker listing after the GET. The cut read may not be the true
// one: between the view's listings and the GET another owner can trim past
// that batch (deleting its cut), and a stale owner can cut it again, with
// another end, its conditional create winning because the true cut is gone.
// A trim deletes a cut only after its marker, above the cut's batch, is
// durable, and the highest marker is never deleted (a lower one only once
// a higher one exists). So when the listing taken after the GET shows no
// marker above the batch's start, no such marker existed when the cut was
// read, the true cut had not been deleted, and a create could not have
// replaced it: the cut read is the true one.
func (v *ReleaseView) FirstUnreleased(ctx context.Context, s objstore.Store, k Key) (uint64, error) {
	n := len(v.Batches)
	if n == 0 {
		return v.TrimStart, nil
	}
	start := v.Batches[n-1].In
	key := cutKey(k, start)
	data, _, err := s.Get(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("batch: read %s: %w", key, err)
	}
	end, err := decodeCut(key, start, data)
	if err != nil {
		return 0, err
	}
	trimStart, err := TrimStart(ctx, s, k)
	if err != nil {
		return 0, err
	}
	if trimStart > start {
		return 0, fmt.Errorf("batch: %s: the node was trimmed to %d after its release records were listed: %w", key, trimStart, ErrTrimmedMeanwhile)
	}
	return end, nil
}

// ErrTrimmedMeanwhile is wrapped by a reader of a node's records that finds
// the node trimmed past what it read since it listed them: what it read may
// not be the store's, and it decides nothing; reading again finds the newer
// view.
var ErrTrimmedMeanwhile = errors.New("trimmed meanwhile")

// Leftovers returns what lies below the node's highest trim marker that a
// trim's deletion has not reached, or that a stale owner wrote there after
// it: the garbage of a trim to that marker (see Trim), found by listing,
// never from memory. Nothing when the node is not trimmed. Nothing is
// written.
func Leftovers(ctx context.Context, s objstore.Store, k Key, ports []string) ([]objstore.ObjectInfo, error) {
	for _, port := range ports {
		if err := checkPort(port); err != nil {
			return nil, err
		}
	}
	ms, err := listTrims(ctx, s, k)
	if err != nil || len(ms) == 0 {
		return nil, err
	}
	return trimGarbage(ctx, s, k, ms[len(ms)-1].in, slices.Sorted(slices.Values(ports)), ms)
}

// KeepRecorded is garbage, the garbage of a trim of the node (Trim,
// Leftovers), without what holds the first keep bytes of each of ports
// (retention.recordBytes): the release records whose output starts below
// keep on their port, and every part of that port of those batches (the
// record names the execution whose parts count; the parts of other
// executions of such a batch stay too, a cost bounded by the head). The
// cuts, commits and failure records of those batches go as before. Every
// view passes over the objects of batches before the trim marker, present
// or not (Load, Refresh, OpenOutput, ListReleased), so keeping them changes
// no view; a later Leftovers returns them again, to be dropped again here.
// keep 0 keeps nothing.
func KeepRecorded(k Key, ports []string, garbage []objstore.ObjectInfo, keep uint64) []objstore.ObjectInfo {
	if keep == 0 {
		return garbage
	}
	type head struct {
		port string
		in   uint64
	}
	heads := map[head]bool{}
	released := map[string]bool{}
	for _, port := range ports {
		prefix := ReleasedPrefix(k, port)
		for _, o := range garbage {
			if !strings.HasPrefix(o.Key, prefix) {
				continue
			}
			if out, in, ok := ParseReleaseKey(o.Key); ok && out < keep {
				heads[head{port, in}] = true
				released[o.Key] = true
			}
		}
	}
	parts := batchesPrefix(k) + outDir
	out := make([]objstore.ObjectInfo, 0, len(garbage))
	for _, o := range garbage {
		if released[o.Key] {
			continue
		}
		if rest, ok := strings.CutPrefix(o.Key, parts); ok {
			// <in>/<execution>/<port>/<seq>.part
			if f := strings.Split(rest, "/"); len(f) == 4 {
				if in, ok := parseOffset(f[0]); ok && heads[head{f[2], in}] {
					continue
				}
			}
		}
		out = append(out, o)
	}
	return out
}
