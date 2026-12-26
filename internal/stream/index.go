package stream

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"runnel.stream/runnel/internal/objstore"
)

// Segment is one segment object placed in the stream. Bytes [Start,
// Start+ValidLen) of the stream are read from the first ValidLen bytes of the
// object; ValidLen < Len when a higher epoch truncated it.
type Segment struct {
	Epoch    int
	Start    uint64
	Len      uint64
	ValidLen uint64
	Key      string
}

// Index is the valid view of a stream: Segments ordered by Start and
// contiguous by ValidLen from Start up to End.
type Index struct {
	Segments []Segment
	End      uint64
	// Start is where the view begins: the offset of the stream's highest
	// trim marker (TrimKey), 0 without one. Bytes below it are trimmed:
	// segments and markers below it are ignored, present or not.
	Start uint64
	// StartCRC is the CRC-32C of the stream's bytes [0, Start), from the
	// trim marker at Start (0 when Start is 0). BuildView sees only a
	// listing and leaves it 0; readView reads it from the marker.
	StartCRC uint32
	// StartEpoch is the highest epoch of the stream when the trim to Start
	// was decided, from the same marker (0 when Start is 0); an epoch
	// above it may not start below Start (checkTrimEpochs).
	StartEpoch int
	// EpochStart maps each epoch that has an epoch-start marker to the
	// marker's start offset.
	EpochStart map[int]uint64
	// MaxEpoch is the highest epoch seen in markers or segments, 0 if none.
	MaxEpoch int
}

// BuildIndex turns the listing of one port prefix into the stream's valid
// view. Objects that are neither segments, epoch-start markers nor trim
// markers are ignored; a .seg or .epoch key that does not parse is an
// error.
//
// The view begins at the highest trim marker (Index.Start), and segments
// that start below it are ignored, present or not, as are the lower trim
// markers: Log.Trim writes the marker before anything below it is
// deleted, so a deletion cut short at any point leaves a listing that
// builds into the same view (the crash rule of a trim). Epoch-start
// markers are kept below it too (no trim deletes them): they still cut
// lower epochs above it. The first segment the view keeps must start at
// Start, or the view is empty and ends there (an epoch started exactly at
// the trim point and has written nothing yet); a marker inside a valid
// segment is an error. Without a trim marker the view begins at 0 and a
// missing first segment is an error, as it always was.
//
// An epoch starts at the lowest of its marker start and its segment starts.
// An epoch's bytes are valid only below the lowest start of any higher epoch,
// applied transitively, so a marker alone truncates lower epochs. Zero-length
// segments are ignored (they do not truncate), and segments truncated to
// nothing are dropped. Conflicting markers within an epoch, a segment below
// its epoch's marker, overlapping segments within an epoch, or a gap in the
// valid ranges are errors.
func BuildIndex(objs []objstore.ObjectInfo) (Index, error) {
	ix, _, err := BuildView(objs)
	return ix, err
}

// BuildView is BuildIndex that also returns the stream's dead segments: the
// segment objects of the listing that the valid view excludes entirely
// (each lies at or above the start of a higher epoch, so nothing of it is
// valid) and that belong to an epoch below ix.MaxEpoch. A segment that is
// partly valid is not dead, nor is any segment of the highest epoch, nor a
// zero-length segment (it holds nothing and is ignored by the view), nor a
// segment that starts below ix.Start: that one is trimmed, and the trim
// that made it so returns it (Log.Trim), so the two lists never share an
// object. When the listing does not build into a view, nothing is
// reported dead.
//
// Deleting any of the dead segments leaves the view built from the rest of
// the listing unchanged: a dead segment of epoch e lies at or above the
// lowest start of the epochs above e, so it lowers no cutoff applied to the
// epochs below e (they are cut at that start or lower already), it adds no
// valid byte, and removing it can create none of the errors above (all of
// them are about objects present). See Log.DeadSegments for why no reader
// can need one.
func BuildView(objs []objstore.ObjectInfo) (ix Index, dead []objstore.ObjectInfo, err error) {
	var start uint64
	for _, o := range objs {
		if off, ok := ParseTrimKey(o.Key); ok {
			start = max(start, off)
		}
	}
	ix, valid, dead, err := epochView(objs, start)
	if err != nil {
		return Index{}, nil, err
	}
	ix.End = ix.Start
	for _, s := range valid {
		if s.Start != ix.End {
			if ix.End == ix.Start && ix.Start > 0 {
				return Index{}, nil, fmt.Errorf("stream: segment %q starts at %d, expected %d: the trim marker at %d is not at a segment start",
					s.Key, s.Start, ix.End, ix.Start)
			}
			return Index{}, nil, fmt.Errorf("stream: segment %q starts at %d, expected %d", s.Key, s.Start, ix.End)
		}
		ix.End += s.ValidLen
	}
	if ix.End == ix.Start && ix.Start > 0 && !slices.Contains(slices.Collect(maps.Values(ix.EpochStart)), ix.Start) {
		// An empty view at a trim point is legitimate only when an epoch
		// started exactly there (epoch markers are never deleted, so this
		// survives every deletion); otherwise the marker lies inside the
		// stream's last segment or beyond its end.
		return Index{}, nil, fmt.Errorf("stream: the trim marker at %d is not at a segment start: nothing of the stream begins there", ix.Start)
	}
	ix.Segments = valid
	return ix, dead, nil
}

// HeadView is the kept head of a trimmed stream: the bytes below its trim
// marker that are still in the store (retention.recordBytes keeps the
// segments that start below keep, see KeepRecorded), as an Index from 0
// whose End is where the head stops: at the first byte no present
// segment holds, and never past the trim point. Epochs are resolved as
// BuildView resolves them, over every segment of the listing, below the
// marker and above it, with the epoch-start markers, which no trim
// deletes: so a byte of an epoch that a higher epoch cut is never in the
// head, whether the higher epoch's segments are still present or not (a
// missing one leaves a gap, where the head ends). Only segments that
// start below keep are taken (others below the marker are a deletion's
// leftovers), so keep 0, or a stream without a trim marker, has an empty
// head. The index's Start is 0 and its trim fields are unset.
func HeadView(objs []objstore.ObjectInfo, keep uint64) (Index, error) {
	var trim uint64
	for _, o := range objs {
		if off, ok := ParseTrimKey(o.Key); ok {
			trim = max(trim, off)
		}
	}
	if trim == 0 || keep == 0 {
		return Index{EpochStart: map[int]uint64{}}, nil
	}
	ix, valid, _, err := epochView(objs, 0)
	if err != nil {
		return Index{}, err
	}
	ix.Start, ix.End = 0, 0
	for _, s := range valid {
		if s.Start != ix.End || s.Start >= trim || s.Start >= keep {
			break
		}
		s.ValidLen = min(s.ValidLen, trim-s.Start)
		ix.Segments = append(ix.Segments, s)
		ix.End += s.ValidLen
	}
	return ix, nil
}

// epochView resolves the epochs of the segments of objs that start at or
// above start (BuildView's rules): it returns the index's epoch fields
// (Start set to start), the valid segments, ordered by Start and each cut
// to its ValidLen, not checked for gaps, and the dead segments.
func epochView(objs []objstore.ObjectInfo, start uint64) (ix Index, valid []Segment, dead []objstore.ObjectInfo, err error) {
	ix = Index{EpochStart: map[int]uint64{}, Start: start}
	byEpoch := map[int][]Segment{}
	for _, o := range objs {
		switch {
		case strings.HasSuffix(o.Key, epochExt):
			epoch, start, ok := ParseEpochKey(o.Key)
			if !ok {
				return Index{}, nil, nil, fmt.Errorf("stream: malformed epoch marker key %q", o.Key)
			}
			if prev, dup := ix.EpochStart[epoch]; dup && prev != start {
				return Index{}, nil, nil, fmt.Errorf("stream: epoch %d has conflicting start markers %d and %d", epoch, prev, start)
			}
			ix.EpochStart[epoch] = start
			ix.MaxEpoch = max(ix.MaxEpoch, epoch)
		case strings.HasSuffix(o.Key, segmentExt):
			epoch, start, ok := ParseSegmentKey(o.Key)
			if !ok {
				return Index{}, nil, nil, fmt.Errorf("stream: malformed segment key %q", o.Key)
			}
			if start < ix.Start {
				continue // trimmed: ignored, as if absent
			}
			if o.Size < 0 {
				return Index{}, nil, nil, fmt.Errorf("stream: segment %q has negative size %d", o.Key, o.Size)
			}
			ix.MaxEpoch = max(ix.MaxEpoch, epoch)
			if o.Size == 0 {
				continue
			}
			n := uint64(o.Size)
			byEpoch[epoch] = append(byEpoch[epoch], Segment{Epoch: epoch, Start: start, Len: n, ValidLen: n, Key: o.Key})
		}
	}

	// lowest start of each epoch, from markers and non-empty segments
	epochStart := map[int]uint64{}
	for e, start := range ix.EpochStart {
		epochStart[e] = start
	}
	for e, segs := range byEpoch {
		slices.SortFunc(segs, func(a, b Segment) int { return cmp.Compare(a.Start, b.Start) })
		if m, ok := ix.EpochStart[e]; ok && segs[0].Start < m {
			return Index{}, nil, nil, fmt.Errorf("stream: segment %q starts below epoch %d marker start %d", segs[0].Key, e, m)
		}
		for i := 1; i < len(segs); i++ {
			if prev := segs[i-1]; segs[i].Start < prev.Start+prev.Len {
				return Index{}, nil, nil, fmt.Errorf("stream: epoch %d: segment at %d overlaps segment [%d,%d)",
					e, segs[i].Start, prev.Start, prev.Start+prev.Len)
			}
		}
		if cur, ok := epochStart[e]; !ok || segs[0].Start < cur {
			epochStart[e] = segs[0].Start
		}
	}

	epochs := make([]int, 0, len(epochStart))
	for e := range epochStart {
		epochs = append(epochs, e)
	}
	slices.Sort(epochs)
	slices.Reverse(epochs)

	cutoff, haveCutoff := uint64(0), false // lowest start of any higher epoch
	for _, e := range epochs {
		for _, s := range byEpoch[e] {
			if haveCutoff {
				if s.Start >= cutoff {
					if e < ix.MaxEpoch {
						dead = append(dead, objstore.ObjectInfo{Key: s.Key, Size: int64(s.Len)})
					}
					continue
				}
				s.ValidLen = min(s.Len, cutoff-s.Start)
			}
			valid = append(valid, s)
		}
		if start := epochStart[e]; !haveCutoff || start < cutoff {
			cutoff, haveCutoff = start, true
		}
	}

	slices.SortFunc(valid, func(a, b Segment) int { return cmp.Compare(a.Start, b.Start) })
	slices.SortFunc(dead, func(a, b objstore.ObjectInfo) int { return cmp.Compare(a.Key, b.Key) })
	return ix, valid, dead, nil
}

// Locate returns the segment holding stream offset off and the offset within
// that segment. ok is false when off >= End or off < Start (trimmed).
func (ix Index) Locate(off uint64) (seg Segment, within uint64, ok bool) {
	if off >= ix.End || off < ix.Start {
		return Segment{}, 0, false
	}
	// First segment whose end is beyond off.
	i := sort.Search(len(ix.Segments), func(i int) bool {
		s := ix.Segments[i]
		return s.Start+s.ValidLen > off
	})
	if i == len(ix.Segments) || ix.Segments[i].Start > off {
		return Segment{}, 0, false // not a view BuildView makes: a gap
	}
	s := ix.Segments[i]
	return s, off - s.Start, true
}
