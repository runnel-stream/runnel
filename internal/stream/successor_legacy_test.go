package stream

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// legacyStream writes by hand what the version before successor keys left
// of a stream: epoch 1's marker at 0 and the first n bytes of pattern as
// segments of epoch 1 of at most 250 bytes each, and no successor key.
func legacyStream(t *testing.T, e *logEnv, n int) []byte {
	t.Helper()
	data := pattern(n)
	putRaw(t, e.mem, EpochKey(testPrefix, testKey, 1, 0), nil)
	for off := 0; off < n; off += 250 {
		putRaw(t, e.mem, SegmentKey(testPrefix, testKey, 1, uint64(off)), data[off:min(off+250, n)])
	}
	return data
}

// successorKeys returns the successor keys in the store's listing of the
// test port.
func (e *logEnv) successorKeys(t *testing.T) []string {
	t.Helper()
	objs, err := e.mem.List(context.Background(), PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	var out []string
	for _, o := range objs {
		if _, ok := ParseSuccessorKey(o.Key); ok {
			out = append(out, o.Key)
		}
	}
	return out
}

// TestStreamWithoutKeys: a stream from before successor keys opens to the
// same view, its next start creates the key of its newest epoch and is
// protected from there on, and its seal creates the key of the epoch it
// seals.
func TestStreamWithoutKeys(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	data := legacyStream(t, e, 1000)
	objs, err := e.mem.List(bg, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	want, err := BuildIndex(objs)
	require.NoError(t, err)

	a := e.open(t, ModeCheckpoint)
	require.EqualValues(t, want.End, a.Durable())
	require.EqualValues(t, 1000, a.Durable())
	require.Equal(t, want.MaxEpoch, a.MaxEpoch())
	at, ok := a.EpochStart(1)
	require.True(t, ok)
	require.EqualValues(t, 0, at)
	sealed, _ := a.Sealed()
	require.False(t, sealed)
	require.Equal(t, data, e.content(t))
	b := e.open(t, ModeCheckpoint) // opened before a's start

	require.NoError(t, a.StartEpoch(bg, 2, 1000))
	require.Equal(t, "start 2 1000\n", e.successorBody(t, 1))
	require.Equal(t, []string{SuccessorKey(testPrefix, testKey, 1)}, e.successorKeys(t), "no key of epoch 0: the stream had started")

	err = b.StartEpoch(bg, 3, 500)
	require.ErrorIs(t, err, ErrStartLost)
	require.Empty(t, e.markersOf(t, 3))
	require.Equal(t, 2, b.MaxEpoch())
	require.EqualValues(t, 1000, b.Durable())

	require.NoError(t, a.Seal(bg))
	crc := wire.CRC32C(data)
	require.Equal(t, string(SealSuccessor(1000, crc).Encode()), e.successorBody(t, 2))
	got, _, err := e.mem.Get(bg, SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	require.Equal(t, sealedBodyOf(t, 1000, crc), got)
}

// TestLegacySealedStream: a stream sealed before successor keys (sealed.json
// and no key) reads as sealed, and a seal of it writes nothing.
func TestLegacySealedStream(t *testing.T) {
	bg := context.Background()
	e := newEnv(0)
	data := legacyStream(t, e, 1000)
	putRaw(t, e.mem, SealedKey(testPrefix, testKey), sealedBodyOf(t, 1000, wire.CRC32C(data)))
	for _, mode := range []Mode{ModeReplay, ModeCheckpoint, ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			l := e.open(t, mode)
			sealed, length := l.Sealed()
			require.True(t, sealed)
			require.EqualValues(t, 1000, length)
			require.EqualValues(t, 1000, l.Released())

			got, err := storedNode(e, mode)
			require.NoError(t, err)
			require.True(t, got[testKey.Port].Sealed)
			require.EqualValues(t, 1000, got[testKey.Port].Released)

			puts := e.mem.Calls("put")
			require.NoError(t, l.Seal(bg))
			require.Equal(t, puts, e.mem.Calls("put"), "nothing written")
			require.Empty(t, e.successorKeys(t))
		})
	}
}

// validBytes reads the valid bytes of ix from the store.
func validBytes(t *testing.T, s objstore.Store, ix Index) []byte {
	t.Helper()
	var out []byte
	for _, seg := range ix.Segments {
		data, _, err := s.Get(context.Background(), seg.Key)
		require.NoError(t, err)
		out = append(out, data[:seg.ValidLen]...)
	}
	return out
}

// withoutSuccessorKeys returns objs without the successor keys.
func withoutSuccessorKeys(objs []objstore.ObjectInfo) []objstore.ObjectInfo {
	var out []objstore.ObjectInfo
	for _, o := range objs {
		if _, ok := ParseSuccessorKey(o.Key); !ok {
			out = append(out, o)
		}
	}
	return out
}

// TestSameViewAndSealAsBefore: a listing with successor keys builds the
// same view as without them, and the seal records what the previous
// version's computation gives, from the valid view's bytes.
func TestSameViewAndSealAsBefore(t *testing.T) {
	bg := context.Background()
	e := newEnv(100)
	l := e.open(t, ModeCheckpoint)
	require.NoError(t, l.StartEpoch(bg, 1, 0))
	require.NoError(t, l.Append(0, pattern(300)))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.StartEpoch(bg, 2, 200)) // cuts epoch 1 at 200
	require.NoError(t, l.Append(200, []byte(strings.Repeat("b", 250))))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.StartEpoch(bg, 3, 350)) // cuts epoch 2's segment at 300 to 50 bytes
	require.NoError(t, l.Append(350, []byte(strings.Repeat("c", 120))))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.Seal(bg))

	objs, err := e.mem.List(bg, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	rest := withoutSuccessorKeys(objs)
	require.Len(t, objs, len(rest)+4, "the keys of epochs 0 to 3")
	whole, wholeDead, err := BuildView(objs)
	require.NoError(t, err)
	old, oldDead, err := BuildView(rest)
	require.NoError(t, err)
	require.Equal(t, old, whole)
	require.Equal(t, oldDead, wholeDead)

	valid := validBytes(t, e.mem, old)
	want := append(append(append([]byte(nil), pattern(300)[:200]...), strings.Repeat("b", 150)...), strings.Repeat("c", 120)...)
	require.Equal(t, want, valid)
	got, _, err := e.mem.Get(bg, SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	require.Equal(t, sealedBodyOf(t, uint64(len(valid)), wire.CRC32C(valid)), got)
}

// TestKeysSurviveCleanup: neither a trim nor the cleanup of dead segments
// returns a successor key for deletion, and the stream opens to the same
// view after their deletions.
func TestKeysSurviveCleanup(t *testing.T) {
	bg := context.Background()
	e := newEnv(100)
	l := e.open(t, ModeCheckpoint)
	require.NoError(t, l.StartEpoch(bg, 1, 0))
	require.NoError(t, l.Append(0, pattern(300)))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.StartEpoch(bg, 2, 100)) // epoch 1's segments at 100 and 200 are dead
	require.NoError(t, l.Append(100, []byte(strings.Repeat("b", 300))))
	require.NoError(t, l.Flush(bg))
	require.NoError(t, l.StartEpoch(bg, 3, 200)) // epoch 2's segments at 200 and 300 are dead
	require.NoError(t, l.Append(200, []byte(strings.Repeat("c", 200))))
	require.NoError(t, l.Flush(bg))
	l.Release(300)
	keys := e.successorKeys(t)
	require.Equal(t, []string{
		SuccessorKey(testPrefix, testKey, 0), SuccessorKey(testPrefix, testKey, 1), SuccessorKey(testPrefix, testKey, 2),
	}, keys)

	start, garbage, err := l.Trim(bg, 300, nil)
	require.NoError(t, err)
	require.EqualValues(t, 300, start, "a segment start")
	dead, err := l.DeadSegments(bg)
	require.NoError(t, err)
	require.NotEmpty(t, garbage)
	require.NotEmpty(t, dead)
	objs, err := e.mem.List(bg, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	before, _, err := readView(bg, e.mem, testPrefix, testKey, objs, nil)
	require.NoError(t, err)
	require.EqualValues(t, 300, before.Start)

	for _, o := range append(garbage, dead...) {
		_, isKey := ParseSuccessorKey(o.Key)
		require.False(t, isKey, o.Key)
		require.NoError(t, e.mem.Delete(bg, o.Key))
	}
	require.Equal(t, keys, e.successorKeys(t), "every key is still there")

	objs, err = e.mem.List(bg, PortPrefix(testPrefix, testKey))
	require.NoError(t, err)
	after, _, err := readView(bg, e.mem, testPrefix, testKey, objs, nil)
	require.NoError(t, err)
	require.Equal(t, before, after)
	r := e.open(t, ModeCheckpoint)
	require.Equal(t, before.Start, r.TrimPoint())
	require.Equal(t, before.End, r.Durable())
	require.Equal(t, before.MaxEpoch, r.MaxEpoch())
	r.Release(400)
	require.Equal(t, []byte(strings.Repeat("c", 100)), readRange(t, r, 300, 400, 4096))
}
