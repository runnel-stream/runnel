package stream

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// trimMarker builds an ObjectInfo for a trim marker at offset.
func trimMarker(offset uint64) objstore.ObjectInfo {
	return objstore.ObjectInfo{Key: TrimKey(testPrefix, testKey, offset), Size: 20}
}

func TestTrimKeyLayout(t *testing.T) {
	require.Equal(t, "root/ns/runs/run1/nodes/n1/ports/out/trim/00000000000000000700", TrimKey(testPrefix, testKey, 700))
	off, ok := ParseTrimKey(TrimKey(testPrefix, testKey, 700))
	require.True(t, ok)
	require.Equal(t, uint64(700), off)
	for _, bad := range []string{
		SegmentKey(testPrefix, testKey, 1, 700),
		EpochKey(testPrefix, testKey, 1, 700),
		SealedKey(testPrefix, testKey),
		"x/trim/700",
		"x/trims/00000000000000000700",
		"00000000000000000700",
	} {
		_, ok := ParseTrimKey(bad)
		require.False(t, ok, bad)
	}
	// Neither a segment nor an epoch marker to an older reader, and the
	// directory has no object of its own name beside it.
	_, _, ok = ParseSegmentKey(TrimKey(testPrefix, testKey, 700))
	require.False(t, ok)
	_, _, ok = ParseEpochKey(TrimKey(testPrefix, testKey, 700))
	require.False(t, ok)
	require.False(t, strings.HasSuffix(TrimKey(testPrefix, testKey, 700), segmentExt))
}

// The crash rule of a trim: the view begins at the highest marker, and
// what lies below it is ignored, present or not. Every combination of the
// three segments below 700 and the older marker at 300 being present or
// already deleted gives the same view.
func TestBuildViewBeginsAtTheHighestMarker(t *testing.T) {
	below := []objstore.ObjectInfo{seg(1, 0, 300), seg(1, 300, 500), seg(1, 500, 700), trimMarker(300)}
	above := []objstore.ObjectInfo{marker(1, 0), seg(1, 700, 1000), seg(1, 1000, 1200), trimMarker(700)}
	for mask := range 1 << len(below) {
		objs := slices.Clone(above)
		for i, o := range below {
			if mask&(1<<i) != 0 {
				objs = append(objs, o)
			}
		}
		ix, dead, err := BuildView(objs)
		require.NoError(t, err, "mask %04b", mask)
		require.Empty(t, dead, "mask %04b", mask)
		require.Equal(t, uint64(700), ix.Start, "mask %04b", mask)
		require.Equal(t, uint64(1200), ix.End, "mask %04b", mask)
		require.Len(t, ix.Segments, 2, "mask %04b", mask)
		requireSegment(t, ix.Segments[0], 1, 700, 300, 300)
		requireSegment(t, ix.Segments[1], 1, 1000, 200, 200)
		require.Equal(t, map[int]uint64{1: 0}, ix.EpochStart)
		require.Equal(t, 1, ix.MaxEpoch)
	}
}

func TestBuildViewWithALowerMarkerOnly(t *testing.T) {
	// The trim to 300 finished; the one to 700 never wrote its marker.
	ix, err := BuildIndex([]objstore.ObjectInfo{trimMarker(300), seg(1, 300, 500), seg(1, 500, 700), seg(1, 700, 1000)})
	require.NoError(t, err)
	require.Equal(t, uint64(300), ix.Start)
	require.Equal(t, uint64(1000), ix.End)
	require.Len(t, ix.Segments, 3)
}

func TestBuildViewWithoutMarkerNeedsTheFirstSegment(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 300, 500), seg(1, 500, 700)})
	require.ErrorContains(t, err, "starts at 300, expected 0")
}

func TestBuildViewRefusesAMarkerInsideASegment(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{trimMarker(350), seg(1, 300, 500), seg(1, 500, 700)})
	require.ErrorContains(t, err, "not at a segment start")
	// ... also when the segment it falls inside has been deleted.
	_, err = BuildIndex([]objstore.ObjectInfo{trimMarker(350), seg(1, 500, 700)})
	require.ErrorContains(t, err, "not at a segment start")
	// ... and when no later segment exists: inside the last segment, or
	// beyond the end of the stream.
	_, err = BuildIndex([]objstore.ObjectInfo{marker(1, 0), seg(1, 0, 300), seg(1, 300, 500), trimMarker(350)})
	require.ErrorContains(t, err, "not at a segment start")
	_, err = BuildIndex([]objstore.ObjectInfo{marker(1, 0), seg(1, 0, 300), seg(1, 300, 500), trimMarker(9000)})
	require.ErrorContains(t, err, "not at a segment start")
	// An epoch marker elsewhere does not make it legitimate; one exactly at
	// the marker does (TestBuildViewEmptyAtTheTrimPoint).
	_, err = BuildIndex([]objstore.ObjectInfo{marker(1, 0), seg(1, 0, 300), seg(1, 300, 500), trimMarker(9000), marker(2, 400)})
	require.ErrorContains(t, err, "not at a segment start")
}

// An epoch that started exactly at the trim point and has written nothing
// yet: the view is empty and ends at the trim point; what the epoch cut off
// above it is dead, what lies below is trimmed and not reported dead.
func TestBuildViewEmptyAtTheTrimPoint(t *testing.T) {
	ix, dead, err := BuildView([]objstore.ObjectInfo{
		marker(1, 0), seg(1, 0, 300), seg(1, 300, 700), seg(1, 700, 1000), trimMarker(700), marker(2, 700),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(700), ix.Start)
	require.Equal(t, uint64(700), ix.End)
	require.Empty(t, ix.Segments)
	require.Equal(t, []objstore.ObjectInfo{seg(1, 700, 1000)}, dead)
	require.Equal(t, 2, ix.MaxEpoch)
}

// Dead segments below the trim point are the trim's, not the dead-epoch
// pass's: the two lists never share an object.
func TestBuildViewDeadAndTrimmedAreApart(t *testing.T) {
	ix, dead, err := BuildView([]objstore.ObjectInfo{
		marker(1, 0), seg(1, 0, 400), seg(1, 400, 800), seg(1, 800, 900),
		marker(2, 500), seg(2, 500, 700), seg(2, 700, 1000),
		trimMarker(700),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(700), ix.Start)
	require.Equal(t, uint64(1000), ix.End)
	require.Len(t, ix.Segments, 1)
	requireSegment(t, ix.Segments[0], 2, 700, 300, 300)
	// [400,800) of epoch 1 starts below 700: trimmed, not dead.
	require.Equal(t, []objstore.ObjectInfo{seg(1, 800, 900)}, dead)
	require.Equal(t, []objstore.ObjectInfo{seg(1, 0, 400), seg(1, 400, 800), seg(2, 500, 700)},
		trimGarbage([]objstore.ObjectInfo{marker(1, 0), seg(1, 0, 400), seg(1, 400, 800), seg(1, 800, 900),
			marker(2, 500), seg(2, 500, 700), seg(2, 700, 1000), trimMarker(700)}, 700))
}

func TestLocateBelowStart(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{trimMarker(700), seg(1, 700, 1000)})
	require.NoError(t, err)
	for _, off := range []uint64{0, 1, 699} {
		_, _, ok := ix.Locate(off)
		require.False(t, ok, off)
	}
	s, within, ok := ix.Locate(700)
	require.True(t, ok)
	require.Equal(t, uint64(700), s.Start)
	require.Zero(t, within)
	_, _, ok = ix.Locate(1000)
	require.False(t, ok)
}

// FuzzLocateAroundStart: views built from a trim marker anywhere (at a
// segment start, inside a segment, in a gap, beyond the end), segments with
// or without a gap between them and an epoch marker or not: a listing
// either does not build or builds a view contiguous from Start, and Locate
// on it never underflows nor panics and finds exactly the view's offsets.
func FuzzLocateAroundStart(f *testing.F) {
	f.Add(uint64(700), uint64(700), uint64(300), uint64(200), uint64(0), uint64(699), false)
	f.Add(uint64(700), uint64(700), uint64(300), uint64(200), uint64(0), uint64(700), false)
	f.Add(uint64(750), uint64(700), uint64(300), uint64(200), uint64(0), uint64(800), false)   // inside a segment
	f.Add(uint64(1000), uint64(700), uint64(300), uint64(200), uint64(50), uint64(1000), true) // at a segment after a gap
	f.Add(uint64(9000), uint64(700), uint64(300), uint64(0), uint64(0), uint64(8999), false)   // beyond the end
	f.Add(uint64(9000), uint64(700), uint64(300), uint64(0), uint64(0), uint64(9000), true)    // an epoch at the marker
	f.Fuzz(func(t *testing.T, marker, base, a, b, gap, off uint64, epochAtMarker bool) {
		marker, base, a, b, gap = marker%(1<<40), base%(1<<40), a%(1<<20), b%(1<<20), gap%(1<<10)
		objs := []objstore.ObjectInfo{trimMarker(marker)}
		if a > 0 {
			objs = append(objs, seg(1, base, base+a))
		}
		if b > 0 {
			objs = append(objs, seg(1, base+a+gap, base+a+gap+b))
		}
		if epochAtMarker {
			objs = append(objs, marker2(marker))
		}
		ix, err := BuildIndex(objs)
		if err != nil {
			return
		}
		at := ix.Start
		for _, s := range ix.Segments {
			require.Equal(t, at, s.Start, "contiguous from Start")
			at += s.ValidLen
		}
		require.Equal(t, at, ix.End)
		s, within, ok := ix.Locate(off)
		require.Equal(t, off >= ix.Start && off < ix.End, ok)
		if ok {
			require.LessOrEqual(t, s.Start, off)
			require.Less(t, within, s.ValidLen)
			require.Equal(t, off, s.Start+within)
		}
	})
}

// marker2 is an epoch-start marker of epoch 2 at start.
func marker2(start uint64) objstore.ObjectInfo { return marker(2, start) }

// trimEnv is a log of five segments of 100 bytes in checkpoint mode,
// released to rel.
func trimEnv(t *testing.T, rel uint64) (*logEnv, *Log, []byte) {
	t.Helper()
	e := newEnv(100)
	l := e.started(t, ModeCheckpoint)
	data := pattern(500)
	require.NoError(t, l.Append(0, data))
	require.NoError(t, l.Flush(context.Background()))
	l.Release(rel)
	return e, l, data
}

func (e *logEnv) deleteAll(t *testing.T, objs []objstore.ObjectInfo) {
	t.Helper()
	for _, o := range objs {
		require.NoError(t, e.mem.Delete(context.Background(), o.Key))
	}
}

func (e *logEnv) trimMarkerCRC(t *testing.T, offset uint64) uint32 {
	t.Helper()
	data, _, err := e.mem.Get(context.Background(), TrimKey(testPrefix, testKey, offset))
	require.NoError(t, err)
	m, err := parseTrimMarker(data)
	require.NoError(t, err)
	return m.crc
}

func TestTrimWritesTheMarkerAndDeletesNothing(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 500)
	start, garbage, err := l.Trim(ctx, 250, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(200), start, "rounded down to a segment start")
	require.Equal(t, uint64(200), l.TrimPoint())
	require.Equal(t, wire.CRC32C(data[:200]), e.trimMarkerCRC(t, 200))
	require.Zero(t, e.mem.Calls(objstore.OpDelete), "Trim deletes nothing")
	require.Equal(t, []string{SegmentKey(testPrefix, testKey, 1, 0), SegmentKey(testPrefix, testKey, 1, 100)}, keysOf(garbage))
	require.Len(t, e.objects(t, segmentExt), 5, "the garbage is the caller's to delete")
}

// TestTrimChecksItsGuard: Trim evaluates its guard immediately before the
// marker is written, after its listing: a false guard writes nothing and
// says so (ErrTrimNotNow); a true one trims.
func TestTrimChecksItsGuard(t *testing.T) {
	ctx := context.Background()
	e, l, _ := trimEnv(t, 500)
	lists := e.mem.Calls(objstore.OpList)
	var asked int
	_, garbage, err := l.Trim(ctx, 300, func() bool {
		asked++
		require.Greater(t, e.mem.Calls(objstore.OpList), lists, "asked after Trim's listing")
		return false
	})
	require.ErrorIs(t, err, ErrTrimNotNow)
	require.Equal(t, 1, asked)
	require.Empty(t, garbage)
	require.Empty(t, e.mem.Keys(PortPrefix(testPrefix, testKey)+trimDir), "no marker")
	require.Zero(t, l.TrimPoint())
	start, _, err := l.Trim(ctx, 300, func() bool { return true })
	require.NoError(t, err)
	require.Equal(t, uint64(300), start)
}

func TestTrimNeverPassesReleased(t *testing.T) {
	ctx := context.Background()
	_, l, _ := trimEnv(t, 250)
	start, _, err := l.Trim(ctx, 1000, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(200), start)

	// Nothing released: nothing moves.
	_, l0, _ := trimEnv(t, 0)
	start, garbage, err := l0.Trim(ctx, 1000, nil)
	require.NoError(t, err)
	require.Zero(t, start)
	require.Empty(t, garbage)
}

func TestTrimRefusesAReplayStream(t *testing.T) {
	e := newEnv(100)
	l := e.started(t, ModeReplay)
	require.NoError(t, l.Append(0, pattern(300)))
	require.NoError(t, l.Flush(context.Background()))
	_, _, err := l.Trim(context.Background(), 200, nil)
	require.ErrorContains(t, err, "replay stream is never trimmed")
	require.Empty(t, e.mem.Keys(PortPrefix(testPrefix, testKey)+trimDir))
	require.Zero(t, l.TrimPoint())
}

func TestTrimIsIdempotentAndFinishesTheJob(t *testing.T) {
	ctx := context.Background()
	e, l, _ := trimEnv(t, 500)
	start, garbage, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(300), start)
	require.Len(t, garbage, 3)
	// A crash after deleting the first of them: the next pass returns the rest.
	e.deleteAll(t, garbage[:1])
	again, rest, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	require.Equal(t, start, again)
	require.Equal(t, garbage[1:], rest)
	e.deleteAll(t, rest)
	again, rest, err = l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	require.Equal(t, start, again)
	require.Empty(t, rest)

	// A higher trim returns the older marker too, after the segments.
	start, garbage, err = l.Trim(ctx, 400, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(400), start)
	require.Equal(t, []string{SegmentKey(testPrefix, testKey, 1, 300), TrimKey(testPrefix, testKey, 300)}, keysOf(garbage))
	// The new marker summarises the old one and the segment it replaces.
	data := pattern(500)
	require.Equal(t, wire.CRC32C(data[:400]), e.trimMarkerCRC(t, 400))
}

// staleTrims lists as the store was before any trim marker landed.
type staleTrims struct{ objstore.Store }

func (s staleTrims) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	objs, err := s.Store.List(ctx, prefix)
	return slices.DeleteFunc(objs, func(o objstore.ObjectInfo) bool {
		_, ok := ParseTrimKey(o.Key)
		return ok
	}), err
}

// Two owners that compute the same trim from the same segments write equal
// markers: the second one's conditional create finds the first's and
// succeeds. A marker with another body is corruption.
func TestTrimMarkerConflicts(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 500)
	other := e.openOn(t, staleTrims{e.mem}, ModeCheckpoint)
	other.Release(500)
	_, _, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	start, garbage, err := other.Trim(ctx, 300, nil) // decided before it saw l's marker
	require.NoError(t, err)
	require.Equal(t, uint64(300), start)
	require.Len(t, garbage, 3)
	require.Equal(t, wire.CRC32C(data[:300]), e.trimMarkerCRC(t, 300))

	_, err = l.putTrimMarker(ctx, 300, trimInfo{crc: 0xdeadbeef, epoch: 1})
	require.ErrorContains(t, err, "corrupt")
	// The same checksum from a listing with a newer epoch: success, and the
	// stored marker's epoch is the one that counts.
	epoch, err := l.putTrimMarker(ctx, 300, trimInfo{crc: wire.CRC32C(data[:300]), epoch: 7})
	require.NoError(t, err)
	require.Equal(t, 1, epoch)
}

func TestOpenOfATrimmedStream(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 500)
	_, garbage, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	e.deleteAll(t, garbage)

	o := e.open(t, ModeCheckpoint)
	require.Equal(t, uint64(300), o.TrimPoint())
	require.Equal(t, uint64(500), o.Durable())
	o.Release(500)
	refs, err := o.ReleasedSegments(ctx)
	require.NoError(t, err)
	require.Len(t, refs, 2)
	require.Equal(t, uint64(300), refs[0].Start)
	require.Equal(t, wire.CRC32C(data[300:400]), refs[0].CRC)
	got := readRange(t, o, 300, 500, 64)
	require.Equal(t, data[300:], got)

	for _, off := range []uint64{0, 299} {
		_, err := o.ReadAt(ctx, off, 10)
		require.ErrorIs(t, err, ErrTrimmed)
		require.ErrorContains(t, err, fmt.Sprintf("offset %d is below 300", off))
	}
	// Before Release raises Released, a read below the trim point does not
	// wait: it is trimmed.
	o2 := e.open(t, ModeCheckpoint)
	_, err = o2.ReadAt(ctx, 100, 10)
	require.ErrorIs(t, err, ErrTrimmed)
}

func TestRefreshLearnsAnotherOwnersTrim(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 500)
	follower := e.open(t, ModeCheckpoint)
	follower.Release(500)
	require.Equal(t, data[:200], readRange(t, follower, 0, 200, 100))

	_, garbage, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	e.deleteAll(t, garbage)
	require.NoError(t, follower.Refresh(ctx))
	require.Equal(t, uint64(300), follower.TrimPoint())
	require.False(t, follower.Fenced(), "a trim is not a divergence")
	_, err = follower.ReadAt(ctx, 100, 10)
	require.ErrorIs(t, err, ErrTrimmed)
	require.Equal(t, data[300:], readRange(t, follower, 300, 500, 100))
}

// hookStore runs hook once, before the first Get of key.
type hookStore struct {
	objstore.Store
	key  string
	once atomic.Bool
	hook func()
}

func (s *hookStore) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if key == s.key && s.once.CompareAndSwap(false, true) {
		s.hook()
	}
	return s.Store.Get(ctx, key)
}

// A reader delivering from a segment while it is trimmed and deleted gets
// the bytes it already located or ErrTrimmed, never other bytes.
func TestReaderMeetsATrim(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	data := e.writeSegments(t, 5)
	trimmer := e.open(t, ModeCheckpoint)
	trimmer.Release(500)

	// A reader that holds segment 1 from before the trim.
	hs := &hookStore{Store: e.mem, key: SegmentKey(testPrefix, testKey, 1, 200)}
	r := e.openOn(t, hs, ModeCheckpoint)
	r.Release(500)
	rd := r.NewReader()
	defer rd.Close()
	p, err := rd.ReadAt(ctx, 100, 50)
	require.NoError(t, err)
	require.Equal(t, data[100:150], p)

	// Its read of segment 2 located it, and the trim deletes it before the
	// fetch: ErrTrimmed, not lost and not fenced.
	hs.hook = func() {
		_, garbage, err := trimmer.Trim(ctx, 300, nil)
		require.NoError(t, err)
		e.deleteAll(t, garbage)
	}
	_, err = rd.ReadAt(ctx, 200, 50)
	require.ErrorIs(t, err, ErrTrimmed)
	require.ErrorContains(t, err, "offset 200 is below 300")
	require.NotErrorIs(t, err, ErrSegmentLost)
	require.False(t, r.Fenced())

	// The bytes of segment 1 it held were correct bytes of the stream; its
	// next read of them re-locates through the view, which the refresh
	// brought to the trim point.
	require.NoError(t, r.Refresh(ctx))
	_, err = rd.ReadAt(ctx, 150, 50)
	require.ErrorIs(t, err, ErrTrimmed)
	p, err = rd.ReadAt(ctx, 300, 100)
	require.NoError(t, err)
	require.Equal(t, data[300:400], p)
}

// A Log's own trim cuts its view: what its readers held below is dropped,
// and their next read below is ErrTrimmed.
func TestOwnTrimCutsTheView(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 500)
	rd := l.NewReader()
	defer rd.Close()
	p, err := rd.ReadAt(ctx, 0, 50)
	require.NoError(t, err)
	require.Equal(t, data[:50], p)
	_, garbage, err := l.Trim(ctx, 200, nil)
	require.NoError(t, err)
	e.deleteAll(t, garbage)
	_, err = rd.ReadAt(ctx, 50, 50)
	require.ErrorIs(t, err, ErrTrimmed)
	p, err = rd.ReadAt(ctx, 200, 100)
	require.NoError(t, err)
	require.Equal(t, data[200:300], p)
}

// The edge of the invariant that no epoch starts below the trim point:
// trim point == Released == the next epoch's start.
func TestEpochStartsAtTheTrimPoint(t *testing.T) {
	ctx := context.Background()
	e, l, data := trimEnv(t, 300)
	start, garbage, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(300), start)
	e.deleteAll(t, garbage)

	// A new attempt opens the trimmed stream: Released is 0 until its
	// checkpoint is applied, and no epoch may start below the trim point.
	n := e.open(t, ModeCheckpoint)
	err = n.StartEpoch(ctx, 2, 200)
	require.ErrorIs(t, err, ErrTrimmed)
	n.Release(300)
	require.NoError(t, n.StartEpoch(ctx, 2, 300))
	require.Equal(t, uint64(300), n.Durable())
	require.Equal(t, uint64(300), n.TrimPoint())

	// The view is empty at the trim point; it opens so, and a third
	// attempt can start there too.
	o := e.open(t, ModeCheckpoint)
	require.Equal(t, uint64(300), o.TrimPoint())
	require.Equal(t, uint64(300), o.Durable())

	tail := []byte("written by epoch 2")
	require.NoError(t, n.Append(300, tail))
	require.NoError(t, n.Seal(ctx))
	length, crc := sealedOf(t, e)
	require.Equal(t, uint64(300+len(tail)), length)
	require.Equal(t, wire.CRC32C(append(slices.Clone(data[:300]), tail...)), crc)
}

func sealedOf(t *testing.T, e *logEnv) (uint64, uint32) {
	t.Helper()
	body, _, err := e.mem.Get(context.Background(), SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	length, crc, err := ParseSealedMarker(body)
	require.NoError(t, err)
	return length, crc
}

// twin runs the same writes on two stores; trims (and deletes the garbage
// of) only the second.
type twin struct {
	t        *testing.T
	envs     [2]*logEnv
	logs     [2]*Log
	data     []byte
	epoch    int
	released uint64
}

func newTwin(t *testing.T) *twin {
	tw := &twin{t: t}
	for i := range tw.envs {
		tw.envs[i] = newEnv(1 << 20)
	}
	tw.reopen(0)
	return tw
}

// reopen opens both logs afresh (a new attempt) and starts the next epoch
// at at, as a checkpoint-mode recovery does.
func (tw *twin) reopen(at uint64) {
	tw.t.Helper()
	tw.epoch++
	for i, e := range tw.envs {
		if tw.logs[i] != nil {
			require.NoError(tw.t, tw.logs[i].Close())
		}
		l, err := Open(context.Background(), e.mem, testPrefix, testKey, ModeCheckpoint, e.opts)
		require.NoError(tw.t, err)
		tw.t.Cleanup(func() { _ = l.Close() })
		l.Release(at)
		require.NoError(tw.t, l.StartEpoch(context.Background(), tw.epoch, at))
		tw.logs[i] = l
	}
	tw.data = tw.data[:at]
	tw.released = max(tw.released, at)
}

// segment appends p to both and flushes it as one segment.
func (tw *twin) segment(p []byte) {
	tw.t.Helper()
	at := uint64(len(tw.data))
	for _, l := range tw.logs {
		require.NoError(tw.t, l.Append(at, p))
		require.NoError(tw.t, l.Flush(context.Background()))
	}
	tw.data = append(tw.data, p...)
}

func (tw *twin) release(v uint64) {
	for _, l := range tw.logs {
		l.Release(v)
	}
	tw.released = max(tw.released, min(v, uint64(len(tw.data))))
}

// The marker's checksum keeps sealed.json's meaning: a stream trimmed any
// number of times, at random points, over segments of random sizes and
// epoch boundaries that leave partly valid segments below the trim point,
// seals to the length and checksum of the whole stream, as its untrimmed
// twin does; and both reopen to the same bytes from the trim point.
func TestSealOfATrimmedStreamIsTheUntrimmedTwins(t *testing.T) {
	trims, partly, exact := 0, 0, 0 // trims that moved; of them, over a partly valid segment; to exactly Released
	defer func() {
		require.Greater(t, trims, 20)
		require.Greater(t, partly, 3)
		require.Greater(t, exact, 5)
	}()
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 7))
			tw := newTwin(t)
			ctx := context.Background()
			for round := range 4 + rng.IntN(4) {
				for range 1 + rng.IntN(5) {
					p := make([]byte, 1+rng.IntN(300))
					for i := range p {
						p[i] = byte(rng.Uint32())
					}
					tw.segment(p)
				}
				tw.release(tw.released + uint64(rng.IntN(len(tw.data)-int(tw.released)+1)))
				if seed%3 == 0 {
					// Released exactly at a segment start, and a trim to it.
					tw.release(uint64(len(tw.data)))
					tw.segment([]byte("one more segment"))
					prev := tw.logs[1].TrimPoint()
					start, garbage, err := tw.logs[1].Trim(ctx, tw.released, nil)
					require.NoError(t, err)
					require.Equal(t, tw.released, start)
					if start > prev {
						exact++
					}
					tw.envs[1].deleteAll(t, garbage)
				}
				if round%2 == 1 && uint64(len(tw.data)) > tw.released {
					// A new attempt from a checkpoint: an epoch boundary,
					// most likely inside a segment, which stays partly valid.
					tw.reopen(tw.released + uint64(rng.IntN(int(uint64(len(tw.data))-tw.released))))
				}
				for range rng.IntN(3) {
					upTo := uint64(rng.IntN(len(tw.data) + 1))
					prev := tw.logs[1].TrimPoint()
					tw.logs[1].mu.Lock()
					segs := slices.Clone(tw.logs[1].segs)
					tw.logs[1].mu.Unlock()
					start, garbage, err := tw.logs[1].Trim(ctx, upTo, nil)
					require.NoError(t, err)
					if start > prev {
						trims++
						if slices.ContainsFunc(segs, func(s Segment) bool { return s.Start < start && s.ValidLen < s.Len }) {
							partly++
						}
					}
					require.LessOrEqual(t, start, max(prev, min(upTo, tw.released)), "start %d upTo %d released %d", start, upTo, tw.released)
					require.GreaterOrEqual(t, start, prev)
					// A crash may cut the deletion short anywhere.
					tw.envs[1].deleteAll(t, garbage[:rng.IntN(len(garbage)+1)])
				}
			}
			tw.segment([]byte("the end"))
			for _, l := range tw.logs {
				require.NoError(t, l.Seal(ctx))
			}
			want, _, err := tw.envs[0].mem.Get(ctx, SealedKey(testPrefix, testKey))
			require.NoError(t, err)
			got, _, err := tw.envs[1].mem.Get(ctx, SealedKey(testPrefix, testKey))
			require.NoError(t, err)
			require.Equal(t, string(want), string(got))
			length, crc := sealedOf(t, tw.envs[0])
			require.Equal(t, uint64(len(tw.data)), length)
			require.Equal(t, wire.CRC32C(tw.data), crc)

			o := tw.envs[1].open(t, ModeCheckpoint)
			start := o.TrimPoint()
			require.Equal(t, tw.data[start:], readRange(t, o, start, uint64(len(tw.data)), 1000))
			require.Equal(t, tw.data[start:], tw.envs[1].content(t))
		})
	}
}

// Trim of a fenced Log is an error, and nothing is written.
func TestTrimOfAFencedLog(t *testing.T) {
	e, l, _ := trimEnv(t, 500)
	l.mu.Lock()
	l.fenced = true
	l.mu.Unlock()
	_, _, err := l.Trim(context.Background(), 300, nil)
	require.True(t, errors.Is(err, ErrFenced))
	require.Empty(t, e.mem.Keys(PortPrefix(testPrefix, testKey)+trimDir))
}

// FuzzReadAtAroundStart: ReadAt on a trimmed, sealed stream returns
// ErrTrimmed below the trim point, the stream's own bytes from it to the
// end, ErrEOF at the end and an error beyond; never a panic or other bytes.
func FuzzReadAtAroundStart(f *testing.F) {
	for _, off := range []uint64{0, 1, 199, 200, 201, 299, 300, 499, 500, 501, 1 << 63} {
		f.Add(off, uint16(10))
	}
	e := newEnv(100)
	data := pattern(500)
	l, err := Open(context.Background(), e.mem, testPrefix, testKey, ModeCheckpoint, e.opts)
	require.NoError(f, err)
	f.Cleanup(func() { _ = l.Close() })
	require.NoError(f, l.StartEpoch(context.Background(), 1, 0))
	require.NoError(f, l.Append(0, data))
	require.NoError(f, l.Seal(context.Background()))
	_, garbage, err := l.Trim(context.Background(), 200, nil)
	require.NoError(f, err)
	for _, o := range garbage {
		require.NoError(f, e.mem.Delete(context.Background(), o.Key))
	}
	f.Fuzz(func(t *testing.T, off uint64, max uint16) {
		p, err := l.ReadAt(context.Background(), off, int(max)+1)
		switch {
		case off < 200:
			require.ErrorIs(t, err, ErrTrimmed)
		case off < 500:
			require.NoError(t, err)
			require.NotEmpty(t, p)
			require.Equal(t, data[off:off+uint64(len(p))], p)
		case off == 500:
			require.ErrorIs(t, err, ErrEOF)
		default:
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrTrimmed)
		}
	})
}

// The reviewer's scenario (fix round 1, I1): owner A trims at 300 with
// Released 500; owner B, which has not seen A's marker and resumes from an
// older checkpoint (Released 200), starts epoch 2 at 200. This version
// never seals that stream to a checksum that is not its own: B's start is
// refused once its marker is durable (B is fenced), A cannot seal over it,
// and every view built from the store refuses the stream, naming the
// marker and the epoch start. An epoch start exactly at the trim point
// still builds (TestEpochStartsAtTheTrimPoint).
func TestEpochBelowAnotherOwnersTrimDoesNotBuild(t *testing.T) {
	ctx := context.Background()
	e, a, _ := trimEnv(t, 500)
	b := e.open(t, ModeCheckpoint) // B's view: before A's trim
	b.Release(200)
	_, garbage, err := a.Trim(ctx, 300, nil)
	require.NoError(t, err)
	e.deleteAll(t, garbage)

	err = b.StartEpoch(ctx, 2, 200)
	require.ErrorIs(t, err, ErrContradicted)
	require.ErrorContains(t, err, "epoch 2 starts at 200, below the trim marker at 300")
	require.True(t, b.Fenced())
	require.ErrorIs(t, b.Lost(), ErrContradicted)
	require.ErrorIs(t, b.Append(200, []byte("x")), ErrContradicted)

	// Fix round 2 (the re-review's 1.5): every view built from the store
	// answers the typed, final error, and the other owner's Log is lost
	// (fenced) by the Refresh that meets it.
	_, err = Open(ctx, e.mem, testPrefix, testKey, ModeCheckpoint, e.opts)
	require.ErrorIs(t, err, ErrContradicted)
	require.ErrorContains(t, err, "below the trim marker at 300")
	require.ErrorIs(t, a.Refresh(ctx), ErrContradicted)
	require.True(t, a.Fenced())
	require.ErrorIs(t, a.Lost(), ErrContradicted)
	require.ErrorIs(t, a.Seal(ctx), ErrContradicted)
	_, err = a.ReadAt(ctx, 400, 10)
	require.ErrorIs(t, err, ErrContradicted, "a reader waiting or reading meets it too")
	_, _, err = e.mem.Get(ctx, SealedKey(testPrefix, testKey))
	require.ErrorIs(t, err, objstore.ErrNotFound, "never sealed")
	_, _, err = a.Trim(ctx, 400, nil)
	require.Error(t, err, "nothing is trimmed further")
	dead, _ := a.DeadSegments(ctx)
	require.Empty(t, dead, "nothing is deleted as dead")
	other := &Log{store: e.mem, prefix: testPrefix, key: testKey, ctx: context.Background()} // a dead-segment pass of a third process
	_, err = other.DeadSegments(ctx)
	require.ErrorContains(t, err, "below the trim marker")
	_, err = StoredNode(ctx, e.mem, testPrefix, testKey.Namespace, testKey.RunUID, testKey.Node, []string{testKey.Port}, ModeCheckpoint)
	require.ErrorContains(t, err, "below the trim marker")
}

// The other order: B's epoch start lands before A's trim is decided. A's
// listing then shows epoch 2 at 200, its view no longer holds the segment
// at 300 as its own, and it does not trim.
func TestTrimAfterAnotherOwnersEpochStart(t *testing.T) {
	ctx := context.Background()
	e, a, _ := trimEnv(t, 500)
	b := e.open(t, ModeCheckpoint)
	b.Release(200)
	require.NoError(t, b.StartEpoch(ctx, 2, 200))
	start, garbage, err := a.Trim(ctx, 300, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(100), start, "only below B's start: the segment at 300 is dead in the listing")
	e.deleteAll(t, garbage)
	require.NoError(t, b.Refresh(ctx)) // B, idle, learns A's trim
	require.Equal(t, uint64(100), b.TrimPoint())
	require.NoError(t, b.Append(200, []byte("written by epoch 2")))
	require.NoError(t, b.Seal(ctx))
	o := e.open(t, ModeCheckpoint)
	require.Equal(t, uint64(100), o.TrimPoint())
}

// A marker written by a trim decided before another owner's epoch, whose
// marker lands after that owner's check: the next view built from the
// store refuses the stream (here, the check is passed by B because A's
// marker is not yet in the store when B lists).
func TestLateTrimMarkerBelowAnEpochIsRefused(t *testing.T) {
	ctx := context.Background()
	e, a, data := trimEnv(t, 500)
	b := e.open(t, ModeCheckpoint)
	b.Release(200)
	require.NoError(t, b.StartEpoch(ctx, 2, 200))
	// A's marker, as decided from its listing before B's start.
	_, err := a.putTrimMarker(ctx, 300, trimInfo{crc: wire.CRC32C(data[:300]), epoch: 1})
	require.NoError(t, err)
	require.NoError(t, b.Append(200, []byte("written by epoch 2")))
	require.ErrorIs(t, b.Seal(ctx), ErrContradicted)
	require.ErrorIs(t, b.Lost(), ErrContradicted)
	_, err = Open(ctx, e.mem, testPrefix, testKey, ModeCheckpoint, e.opts)
	require.ErrorContains(t, err, "epoch 2 starts at 200, below the trim marker at 300")
}

// M2: a segment gone under a read at or above the store's trim point is not
// "trimmed": the views differ there, and the dead/lost rule decides.
func TestMissingAboveTheTrimPointIsNotTrimmed(t *testing.T) {
	ctx := context.Background()
	e, l, _ := trimEnv(t, 500)
	r := e.open(t, ModeCheckpoint)
	r.Release(500)
	_, garbage, err := l.Trim(ctx, 300, nil)
	require.NoError(t, err)
	e.deleteAll(t, garbage)
	err = r.missing(ctx, Segment{Epoch: 1, Start: 200, Len: 100, ValidLen: 100, Key: SegmentKey(testPrefix, testKey, 1, 200)}, 250, objstore.ErrNotFound)
	require.ErrorIs(t, err, ErrTrimmed)
	// r's view holds a segment [250, 350) the store does not (the views
	// differ): its read at 320, at or above the store's trim point, is not
	// "trimmed", though the segment starts below it.
	err = r.missing(ctx, Segment{Epoch: 1, Start: 250, Len: 100, ValidLen: 100, Key: SegmentKey(testPrefix, testKey, 1, 250)}, 320, objstore.ErrNotFound)
	require.NotErrorIs(t, err, ErrTrimmed)
	require.ErrorIs(t, err, ErrSegmentLost)
}

// Only a contradicted marker is final: a stream that does not build for
// another reason (here, a gap: a segment missing in the middle) is not
// lost, and a refresh that meets it fails retryably.
func TestAGapIsNotAContradiction(t *testing.T) {
	ctx := context.Background()
	e, a, _ := trimEnv(t, 500)
	follower := e.open(t, ModeCheckpoint)
	require.NoError(t, e.mem.Delete(ctx, SegmentKey(testPrefix, testKey, 1, 200)))
	err := follower.Refresh(ctx)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrContradicted)
	require.NoError(t, follower.Lost())
	require.False(t, follower.Fenced())
	_, err = Open(ctx, e.mem, testPrefix, testKey, ModeCheckpoint, e.opts)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrContradicted)
	_ = a
}

// Fix round 2, minor 3: a seal or an epoch start whose check against trim
// markers cannot be made (the listing fails, or the read of the marker
// does) fails retryably and never proceeds unchecked; the retry succeeds.
func TestChecksThatCannotBeMadeAreRetryable(t *testing.T) {
	ctx := context.Background()
	for _, op := range []string{objstore.OpList, objstore.OpGet} {
		t.Run(op, func(t *testing.T) {
			e, l, _ := trimEnv(t, 500)
			_, garbage, err := l.Trim(ctx, 300, nil)
			require.NoError(t, err)
			e.deleteAll(t, garbage)

			// An epoch start: its marker lands, the check fails, the start
			// stays pending; the retry with the same arguments succeeds.
			n := e.open(t, ModeCheckpoint)
			n.Release(400)
			e.mem.FailNext(op, 1, errors.New("store hiccup"))
			err = n.StartEpoch(ctx, 2, 400)
			require.ErrorContains(t, err, "checking against trim markers")
			require.True(t, n.StartPending())
			require.False(t, n.Fenced())
			require.NoError(t, n.StartEpoch(ctx, 2, 400))

			// A seal: nothing is written until the check is made.
			require.NoError(t, n.Append(400, []byte("tail")))
			require.NoError(t, n.Flush(ctx))
			e.mem.FailNext(op, 1, errors.New("store hiccup"))
			err = n.Seal(ctx)
			require.ErrorContains(t, err, "checking against trim markers")
			_, _, gerr := e.mem.Get(ctx, SealedKey(testPrefix, testKey))
			require.ErrorIs(t, gerr, objstore.ErrNotFound, "not sealed unchecked")
			require.NoError(t, n.Seal(ctx))
		})
	}
}

// Fix round 2, item 2 (from the re-review's scenario): the checkpoint duty
// decides from the same checked view as Open. On a stream every Open
// refuses (epoch 2 below the trim marker), CheckpointsToDelete returns
// nothing and an error; so does the dead-segment duty. A port whose
// marker cannot be read decides nothing either.
func TestCheckpointDutyOnARefusedStream(t *testing.T) {
	ctx := context.Background()
	f := newChoiceFixture(t)
	k := Key{cpNS, cpRun, cpNode, "out"}
	putRaw(t, f.s, EpochKey(cpPrefix, k, 1, 0), nil)
	for at := uint64(0); at < 500; at += 100 {
		putRaw(t, f.s, SegmentKey(cpPrefix, k, 1, at), make([]byte, 100))
	}
	body, err := encodeTrimMarker(trimInfo{crc: wire.CRC32C(make([]byte, 300)), epoch: 1})
	require.NoError(t, err)
	putRaw(t, f.s, TrimKey(cpPrefix, k, 300), body)
	putRaw(t, f.s, EpochKey(cpPrefix, k, 2, 200), nil)
	putRaw(t, f.s, SegmentKey(cpPrefix, k, 2, 200), make([]byte, 100))
	putRaw(t, f.s, SegmentKey(cpPrefix, k, 2, 300), make([]byte, 150))
	f.record(1, 2)
	for seq := uint64(1); seq <= 30; seq++ {
		f.save(seq, 1, seq, int64(min(seq*10, 200)))
	}
	f.save(31, 2, 31, 450)

	objs, _ := f.s.List(ctx, PortPrefix(cpPrefix, k))
	_, _, berr := BuildView(objs)
	require.NoError(t, berr, "BuildView alone builds it")
	_, oerr := Open(ctx, f.s, cpPrefix, k, ModeCheckpoint, Options{SegmentBytes: 100})
	require.ErrorIs(t, oerr, ErrContradicted)
	got, err := CheckpointsToDelete(ctx, f.s, cpPrefix, cpNS, cpRun, cpNode, []string{"out"}, CheckpointsKept, nil)
	require.ErrorIs(t, err, ErrContradicted)
	require.Empty(t, got, "nothing is deleted on a refused stream")
	dl := &Log{store: f.s, prefix: cpPrefix, key: k, ctx: context.Background()}
	dead, err := dl.DeadSegments(ctx)
	require.ErrorIs(t, err, ErrContradicted)
	require.Empty(t, dead)

	// A marker that cannot be read: nothing decided either.
	g := newChoiceFixture(t)
	putRaw(t, g.s, EpochKey(cpPrefix, k, 1, 0), nil)
	for at := uint64(0); at < 500; at += 100 {
		putRaw(t, g.s, SegmentKey(cpPrefix, k, 1, at), make([]byte, 100))
	}
	putRaw(t, g.s, TrimKey(cpPrefix, k, 300), body)
	g.record(1)
	for seq := uint64(1); seq <= 30; seq++ {
		g.save(seq, 1, seq, int64(min(seq*10, 300)))
	}
	require.NotEmpty(t, g.toDelete(nil), "it builds: cleanup decides")
	g.s.FailNext(objstore.OpGet, 1, errors.New("store hiccup"))
	got, err = CheckpointsToDelete(ctx, g.s, cpPrefix, cpNS, cpRun, cpNode, []string{"out"}, CheckpointsKept, nil)
	require.Error(t, err)
	require.Empty(t, got)
}

// The re-review's 1.2, kept: two owners trim to the same offset with
// different views of the highest epoch, in both orders; both succeed and
// the stream seals to the checksum of the whole stream.
func TestTwoOwnersTrimToOneOffsetWithDifferentEpochs(t *testing.T) {
	for _, staleFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(staleFirst), func(t *testing.T) {
			ctx := context.Background()
			e, a, data := trimEnv(t, 500)
			b := e.openOn(t, hideEpoch{e.mem, 2}, ModeCheckpoint) // never lists epoch 2's marker
			b.Release(500)
			require.NoError(t, a.StartEpoch(ctx, 2, 500))
			more := []byte("epoch two writes this")
			first, second := a, b
			if staleFirst {
				first, second = b, a
			}
			s1, _, err := first.Trim(ctx, 300, nil)
			require.NoError(t, err)
			s2, _, err := second.Trim(ctx, 300, nil)
			require.NoError(t, err, "same offset, same checksum, other epoch: not corruption")
			require.Equal(t, uint64(300), s1)
			require.Equal(t, uint64(300), s2)
			require.NoError(t, a.Append(500, more))
			require.NoError(t, a.Flush(ctx))
			a.Release(500 + uint64(len(more)))
			o := e.open(t, ModeCheckpoint)
			require.Equal(t, uint64(300), o.TrimPoint())
			require.NoError(t, a.Refresh(ctx))
			require.NoError(t, a.Seal(ctx))
			n, crc := sealedOf(t, e)
			whole := append(slices.Clone(data), more...)
			require.Equal(t, uint64(len(whole)), n)
			require.Equal(t, wire.CRC32C(whole), crc)
		})
	}
}

// hideEpoch lists as the store was before epoch e's marker landed.
type hideEpoch struct {
	objstore.Store
	e int
}

func (s hideEpoch) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	objs, err := s.Store.List(ctx, prefix)
	return slices.DeleteFunc(objs, func(o objstore.ObjectInfo) bool {
		e, _, ok := ParseEpochKey(o.Key)
		return ok && e == s.e
	}), err
}

// Fix round 2, minor 5: a marker without the epoch field reads as epoch 0.
func TestTrimMarkerWithoutEpoch(t *testing.T) {
	m, err := parseTrimMarker([]byte(`{"crc32c":"0000002a"}`))
	require.NoError(t, err)
	require.Equal(t, trimInfo{crc: 42, epoch: 0}, m)
	_, err = parseTrimMarker([]byte(`{"crc32c":"0000002a","epoch":-1}`))
	require.Error(t, err)
}

// Final review A, Q1: a stale reader below another owner's trim, whose
// segment a newer epoch it never saw cuts off, is fenced, not answered a
// loss. Owner C starts epoch 2 at 200, writes on, trims to 400 and deletes
// what that leaves (the trimmed segments, and epoch 1's dead ones); B, a
// Log of epoch 1's view, reads at 250.
func TestStaleReaderBelowAnotherOwnersTrimIsFenced(t *testing.T) {
	ctx := context.Background()
	e, _, data := trimEnv(t, 500)
	b := e.open(t, ModeCheckpoint)
	b.Release(500)

	c := e.open(t, ModeCheckpoint)
	c.Release(200)
	require.NoError(t, c.StartEpoch(ctx, 2, 200))
	require.NoError(t, c.Append(200, data[200:]))
	require.NoError(t, c.Flush(ctx))
	c.Release(500)
	start, garbage, err := c.Trim(ctx, 400, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(400), start)
	e.deleteAll(t, garbage)
	dead, err := c.DeadSegments(ctx)
	require.NoError(t, err)
	e.deleteAll(t, dead)
	require.Empty(t, e.mem.Keys(SegmentKey(testPrefix, testKey, 1, 200)), "epoch 1's segment at 200 is gone")

	_, err = b.ReadAt(ctx, 250, 10)
	require.ErrorIs(t, err, ErrFenced, "a stale owner: fenced, not trimmed")
	require.NotErrorIs(t, err, ErrTrimmed)
	require.True(t, b.Fenced())

	// The current owner's own read below its trim point stays trimmed.
	_, err = c.ReadAt(ctx, 250, 10)
	require.ErrorIs(t, err, ErrTrimmed)
}

// KeepRecorded drops from a trim's garbage the segments that start below
// keep (retention.recordBytes): with a port of 300 MiB in 32 MiB segments
// trimmed to its end, the eight segments that start below 256 MiB stay,
// the ninth (at 256 MiB) and the trim markers below the start go. keep 0
// drops nothing.
func TestKeepRecordedSegments(t *testing.T) {
	const mib = 1 << 20
	k := Key{Namespace: "ns", RunUID: "r", Node: "src", Port: "output"}
	var objs []objstore.ObjectInfo
	for at := uint64(0); at < 300*mib; at += 32 * mib {
		objs = append(objs, objstore.ObjectInfo{Key: SegmentKey("p", k, 1, at), Size: 32 * mib})
	}
	objs = append(objs, objstore.ObjectInfo{Key: TrimKey("p", k, 64*mib)}, objstore.ObjectInfo{Key: TrimKey("p", k, 288*mib)})
	garbage := trimGarbage(objs, 300*mib)
	kept := KeepRecorded(garbage, 256*mib)
	var segs, markers int
	for _, o := range kept {
		if _, at, ok := ParseSegmentKey(o.Key); ok {
			require.GreaterOrEqual(t, at, uint64(256*mib), o.Key)
			segs++
		} else if _, ok := ParseTrimKey(o.Key); ok {
			markers++
		}
	}
	require.Equal(t, 2, segs, "the segments at 256 and 288 MiB")
	require.Equal(t, 2, markers)
	require.Equal(t, garbage, KeepRecorded(garbage, 0))
	require.Empty(t, KeepRecorded(trimGarbage(objs[:8], 300*mib), 256*mib), "every segment starts below 256 MiB")
}
