package stream

import (
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
)

var testKey = Key{Namespace: "ns", RunUID: "run1", Node: "n1", Port: "out"}

const testPrefix = "root"

// seg builds an ObjectInfo for a segment [start, end) in epoch.
func seg(epoch int, start, end uint64) objstore.ObjectInfo {
	return objstore.ObjectInfo{Key: SegmentKey(testPrefix, testKey, epoch, start), Size: int64(end - start)}
}

// marker builds an ObjectInfo for an epoch-start marker of epoch at start.
func marker(epoch int, start uint64) objstore.ObjectInfo {
	return objstore.ObjectInfo{Key: EpochKey(testPrefix, testKey, epoch, start), Size: 0}
}

func requireSegment(t *testing.T, s Segment, epoch int, start, length, validLen uint64) {
	t.Helper()
	require.Equal(t, epoch, s.Epoch)
	require.Equal(t, start, s.Start)
	require.Equal(t, length, s.Len)
	require.Equal(t, validLen, s.ValidLen)
	require.Equal(t, SegmentKey(testPrefix, testKey, epoch, start), s.Key)
}

func TestLayoutKeys(t *testing.T) {
	require.Equal(t, "root/ns/runs/run1/nodes/n1/ports/out/", PortPrefix(testPrefix, testKey))
	require.Equal(t, "root/ns/runs/run1/nodes/n1/ports/out/0000000003/00000000000000000042.seg",
		SegmentKey(testPrefix, testKey, 3, 42))
	require.Equal(t, "root/ns/runs/run1/nodes/n1/ports/out/sealed.json", SealedKey(testPrefix, testKey))
	require.Equal(t, "root/ns/runs/run1/nodes/n1/checkpoints/00000000000000000007.json",
		CheckpointKey(testPrefix, "ns", "run1", "n1", 7))
	require.Equal(t, "root/ns/runs/run1/nodes/n1/ports/out/0000000003/00000000000000000042.epoch",
		EpochKey(testPrefix, testKey, 3, 42))
}

func TestParseEpochKey(t *testing.T) {
	epoch, start, ok := ParseEpochKey(EpochKey(testPrefix, testKey, 12, 3456))
	require.True(t, ok)
	require.Equal(t, 12, epoch)
	require.Equal(t, uint64(3456), start)

	for _, bad := range []string{
		SegmentKey(testPrefix, testKey, 1, 0),
		SealedKey(testPrefix, testKey),
		"x/0000000001/abc.epoch",
		"x/epoch/00000000000000000000.epoch",
		"00000000000000000000.epoch",
	} {
		_, _, ok := ParseEpochKey(bad)
		require.False(t, ok, bad)
	}
	_, _, ok = ParseSegmentKey(EpochKey(testPrefix, testKey, 1, 0))
	require.False(t, ok)
}

func TestParseSegmentKey(t *testing.T) {
	epoch, start, ok := ParseSegmentKey(SegmentKey(testPrefix, testKey, 12, 3456))
	require.True(t, ok)
	require.Equal(t, 12, epoch)
	require.Equal(t, uint64(3456), start)

	for _, bad := range []string{
		SealedKey(testPrefix, testKey),
		"x/0000000001/abc.seg",
		"x/epoch/00000000000000000000.seg",
		"00000000000000000000.seg",
		"x/0000000001/00000000000000000000.json",
		"x/-000000001/00000000000000000000.seg",
	} {
		_, _, ok := ParseSegmentKey(bad)
		require.False(t, ok, bad)
	}
}

func TestKeysSortNumerically(t *testing.T) {
	require.Less(t, SegmentKey(testPrefix, testKey, 1, 9), SegmentKey(testPrefix, testKey, 1, 10))
	require.Less(t, SegmentKey(testPrefix, testKey, 1, 1_000_000), SegmentKey(testPrefix, testKey, 2, 0))
	require.Less(t, SegmentKey(testPrefix, testKey, 9, 0), SegmentKey(testPrefix, testKey, 10, 0))
}

func TestIndexSingleEpoch(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 100, 250), seg(1, 0, 100)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 2)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
	requireSegment(t, ix.Segments[1], 1, 100, 150, 150)
	require.Equal(t, uint64(250), ix.End)
}

func TestIndexLaterEpochTruncatesEarlier(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100), seg(1, 100, 200), seg(1, 200, 300),
		seg(2, 150, 400),
	})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 3)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
	requireSegment(t, ix.Segments[1], 1, 100, 100, 50)
	requireSegment(t, ix.Segments[2], 2, 150, 250, 250)
	require.Equal(t, uint64(400), ix.End)
}

func TestIndexThreeEpochsTruncateTransitively(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100), seg(1, 100, 200),
		seg(2, 150, 260),
		seg(3, 120, 300),
	})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 3)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
	requireSegment(t, ix.Segments[1], 1, 100, 100, 20)
	requireSegment(t, ix.Segments[2], 3, 120, 180, 180)
	require.Equal(t, uint64(300), ix.End)
}

func TestIndexAtomicRestartFromZero(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 500), seg(2, 0, 80)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 1)
	requireSegment(t, ix.Segments[0], 2, 0, 80, 80)
	require.Equal(t, uint64(80), ix.End)
}

func TestIndexNoLaterEpochObjectsLeavesEarlierValid(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 100, 200)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 2)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
	requireSegment(t, ix.Segments[1], 1, 100, 100, 100)
	require.Equal(t, uint64(200), ix.End)
}

func TestIndexZeroLengthSegmentInLaterEpochIsIgnored(t *testing.T) {
	// Epoch 2 has only a zero-length segment object: it holds no data and truncates nothing.
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 100, 200), seg(2, 50, 50)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 2)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
	requireSegment(t, ix.Segments[1], 1, 100, 100, 100)
	require.Equal(t, uint64(200), ix.End)
}

func TestIndexGapIsError(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 150, 200)})
	require.Error(t, err)
}

func TestIndexNotStartingAtZeroIsError(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 10, 100)})
	require.Error(t, err)
}

func TestIndexGapAcrossEpochsIsError(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 100), seg(2, 150, 200)})
	require.Error(t, err)
}

func TestIndexOverlapWithinEpochIsError(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 50, 200)})
	require.Error(t, err)
}

func TestIndexEmptyListing(t *testing.T) {
	ix, err := BuildIndex(nil)
	require.NoError(t, err)
	require.Empty(t, ix.Segments)
	require.Equal(t, uint64(0), ix.End)
	_, _, ok := ix.Locate(0)
	require.False(t, ok)
}

func TestIndexIgnoresNonSegmentsAndRejectsBadSegmentKeys(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100),
		{Key: SealedKey(testPrefix, testKey), Size: 17},
	})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 1)
	require.Equal(t, uint64(100), ix.End)

	_, err = BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100),
		{Key: PortPrefix(testPrefix, testKey) + "0000000001/garbage.seg", Size: 5},
	})
	require.Error(t, err)
}

func TestIndexDropsZeroLengthSegments(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 0), seg(1, 0, 100), seg(1, 100, 100)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 1)
	requireSegment(t, ix.Segments[0], 1, 0, 100, 100)
}

func TestLocate(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100), seg(1, 100, 200), seg(1, 200, 300),
		seg(2, 150, 400),
	})
	require.NoError(t, err)

	s, within, ok := ix.Locate(120)
	require.True(t, ok)
	requireSegment(t, s, 1, 100, 100, 50)
	require.Equal(t, uint64(20), within)

	s, within, ok = ix.Locate(0)
	require.True(t, ok)
	require.Equal(t, uint64(0), s.Start)
	require.Equal(t, uint64(0), within)

	s, within, ok = ix.Locate(150)
	require.True(t, ok)
	require.Equal(t, 2, s.Epoch)
	require.Equal(t, uint64(0), within)

	s, within, ok = ix.Locate(399)
	require.True(t, ok)
	require.Equal(t, 2, s.Epoch)
	require.Equal(t, uint64(249), within)

	_, _, ok = ix.Locate(400)
	require.False(t, ok)
}

func TestIndexMarkerOnlyEpochTruncates(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 500), marker(2, 0)})
	require.NoError(t, err)
	require.Empty(t, ix.Segments)
	require.Equal(t, uint64(0), ix.End)
}

func midStreamListing() []objstore.ObjectInfo {
	return []objstore.ObjectInfo{seg(1, 0, 400), seg(1, 400, 1000), marker(2, 600)}
}

func TestIndexMarkerTruncatesMidStream(t *testing.T) {
	ix, err := BuildIndex(midStreamListing())
	require.NoError(t, err)
	require.Len(t, ix.Segments, 2)
	requireSegment(t, ix.Segments[0], 1, 0, 400, 400)
	requireSegment(t, ix.Segments[1], 1, 400, 600, 200)
	require.Equal(t, uint64(600), ix.End)
}

func TestIndexMarkerAtEndTruncatesNothing(t *testing.T) {
	ix, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 300), marker(2, 300), seg(2, 300, 350)})
	require.NoError(t, err)
	require.Len(t, ix.Segments, 2)
	requireSegment(t, ix.Segments[0], 1, 0, 300, 300)
	requireSegment(t, ix.Segments[1], 2, 300, 50, 50)
	require.Equal(t, uint64(350), ix.End)
}

func TestIndexConflictingMarkers(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 300), marker(2, 100), marker(2, 200)})
	require.Error(t, err)
}

func TestIndexSegmentBelowMarker(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{seg(1, 0, 300), marker(2, 100), seg(2, 50, 150)})
	require.Error(t, err)
}

func TestIndexBadEpochKey(t *testing.T) {
	_, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 100),
		{Key: PortPrefix(testPrefix, testKey) + "0000000002/garbage.epoch", Size: 0},
	})
	require.Error(t, err)
}

func TestIndexEpochMeta(t *testing.T) {
	ix, err := BuildIndex(midStreamListing())
	require.NoError(t, err)
	require.Equal(t, map[int]uint64{2: 600}, ix.EpochStart)
	require.Equal(t, 2, ix.MaxEpoch)

	ix, err = BuildIndex([]objstore.ObjectInfo{seg(3, 0, 10)})
	require.NoError(t, err)
	require.Empty(t, ix.EpochStart)
	require.Equal(t, 3, ix.MaxEpoch)

	ix, err = BuildIndex(nil)
	require.NoError(t, err)
	require.Equal(t, 0, ix.MaxEpoch)
}

// keysOf returns the keys of objs.
func keysOf(objs []objstore.ObjectInfo) []string {
	out := make([]string, 0, len(objs))
	for _, o := range objs {
		out = append(out, o.Key)
	}
	return out
}

// TestBuildViewReportsDead: epoch 1 wrote 0–300, epoch 2 started at 200 and
// wrote 200–500, epoch 3 started at 400. Dead are epoch 1's segment wholly
// at or above 200 and epoch 2's wholly at or above 400; the segments that
// straddle a newer start stay (partly valid); nothing of epoch 3, the
// newest, is dead whatever its markers say; a listing that does not build
// reports nothing dead.
func TestBuildViewReportsDead(t *testing.T) {
	ix, dead, err := BuildView([]objstore.ObjectInfo{
		seg(1, 0, 150), seg(1, 150, 250), seg(1, 250, 300),
		marker(2, 200), seg(2, 200, 350), seg(2, 350, 450), seg(2, 450, 500),
		marker(3, 400), seg(3, 400, 480), seg(3, 480, 600),
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{SegmentKey(testPrefix, testKey, 1, 250), SegmentKey(testPrefix, testKey, 2, 450)}, keysOf(dead))
	require.Equal(t, []objstore.ObjectInfo{seg(1, 250, 300), seg(2, 450, 500)}, dead, "with their sizes, in key order")
	require.Len(t, ix.Segments, 6)
	requireSegment(t, ix.Segments[1], 1, 150, 100, 50) // partly valid: kept
	requireSegment(t, ix.Segments[3], 2, 350, 100, 50) // partly valid: kept
	require.Equal(t, uint64(600), ix.End)
	same, err := BuildIndex([]objstore.ObjectInfo{
		seg(1, 0, 150), seg(1, 150, 250), seg(1, 250, 300),
		marker(2, 200), seg(2, 200, 350), seg(2, 350, 450), seg(2, 450, 500),
		marker(3, 400), seg(3, 400, 480), seg(3, 480, 600),
	})
	require.NoError(t, err)
	require.Equal(t, ix, same, "BuildIndex is BuildView's view")

	// Without the dead segments the view is the same.
	rest, dead2, err := BuildView([]objstore.ObjectInfo{
		seg(1, 0, 150), seg(1, 150, 250),
		marker(2, 200), seg(2, 200, 350), seg(2, 350, 450),
		marker(3, 400), seg(3, 400, 480), seg(3, 480, 600),
	})
	require.NoError(t, err)
	require.Empty(t, dead2)
	require.Equal(t, ix, rest)

	t.Run("the newest epoch is never dead", func(t *testing.T) {
		// Epoch 3 has only its marker: it cuts epoch 2, and nothing of its
		// own exists to be dead.
		_, dead, err := BuildView([]objstore.ObjectInfo{
			seg(1, 0, 300), marker(2, 200), seg(2, 200, 400), seg(2, 400, 500), marker(3, 400),
		})
		require.NoError(t, err)
		require.Equal(t, []objstore.ObjectInfo{seg(2, 400, 500)}, dead)

		// Epoch 3 (atomic: from 0) writes segments of its own beyond its
		// marker; all of them are valid, none dead, and everything of the
		// epochs below at or above 0 is.
		_, dead, err = BuildView([]objstore.ObjectInfo{
			seg(1, 0, 300), marker(2, 0), seg(2, 0, 100), marker(3, 0), seg(3, 0, 50), seg(3, 50, 90),
		})
		require.NoError(t, err)
		require.Equal(t, []objstore.ObjectInfo{seg(1, 0, 300), seg(2, 0, 100)}, dead)

		// The newest epoch seen only by a zero-length segment: segments of
		// the epochs below it are still judged by the starts present.
		_, dead, err = BuildView([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 100, 200), marker(2, 100), seg(3, 300, 300)})
		require.NoError(t, err)
		require.Equal(t, []objstore.ObjectInfo{seg(1, 100, 200)}, dead)
	})

	t.Run("a listing that does not build reports nothing", func(t *testing.T) {
		// A gap in epoch 1, below epoch 2's start: epoch 1's segment at
		// 300 would be dead in a view, but there is none.
		_, dead, err := BuildView([]objstore.ObjectInfo{seg(1, 0, 100), seg(1, 150, 250), seg(1, 300, 400), marker(2, 250)})
		require.Error(t, err)
		require.Nil(t, dead)
	})

	// A late epoch marker (plan 5's known hazard): epoch 2's marker put at
	// 700 timed out; epoch 3 started at 900 without seeing it; then the
	// marker landed. Epoch 1's segment at 800 is partly valid in the view
	// that epoch 3 was started from; the contradicted marker would make it
	// look dead. The listing does not build, so nothing is reported.
	t.Run("a contradicted marker", func(t *testing.T) {
		before := []objstore.ObjectInfo{seg(1, 0, 800), seg(1, 800, 1000), marker(3, 900), seg(3, 900, 1500)}
		_, dead, err := BuildView(before)
		require.NoError(t, err)
		require.Empty(t, dead, "epoch 1's segment at 800 is partly valid")

		_, dead, err = BuildView(append(before, marker(2, 700)))
		require.ErrorContains(t, err, "starts at 900, expected 700")
		require.Nil(t, dead)
	})
}
