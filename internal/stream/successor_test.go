package stream

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

func TestSuccessorKeyName(t *testing.T) {
	key := SuccessorKey(testPrefix, testKey, 3)
	require.Equal(t, PortPrefix(testPrefix, testKey)+"next/0000000003", key)
	pred, ok := ParseSuccessorKey(key)
	require.True(t, ok)
	require.Equal(t, 3, pred)
	// Not mistaken for anything a view reads, by this version or an older one.
	_, _, isSeg := ParseSegmentKey(key)
	_, _, isMarker := ParseEpochKey(key)
	_, isTrim := ParseTrimKey(key)
	require.False(t, isSeg || isMarker || isTrim)
	for _, other := range []string{SegmentKey(testPrefix, testKey, 3, 0), EpochKey(testPrefix, testKey, 3, 0),
		TrimKey(testPrefix, testKey, 3), SealedKey(testPrefix, testKey)} {
		_, ok := ParseSuccessorKey(other)
		require.False(t, ok, other)
	}
}

func TestSuccessorEncoding(t *testing.T) {
	require.Equal(t, "start 2 700\n", string(StartSuccessor(2, 700).Encode()))
	require.Equal(t, "sealed 1000 0a1b2c3d\n", string(SealSuccessor(1000, 0x0a1b2c3d).Encode()))
	for _, s := range []Successor{StartSuccessor(1, 0), StartSuccessor(2147483647, math.MaxUint64), SealSuccessor(0, 0), SealSuccessor(math.MaxUint64, 0xffffffff)} {
		got, err := ParseSuccessor(s.Encode())
		require.NoError(t, err)
		require.Equal(t, s, got)
	}
	for _, bad := range []string{"", "start 2 700", "start 02 700\n", "start 2  700\n", "start 0 0\n", "start -1 0\n",
		"sealed 10 A1B2C3D4\n", "sealed 10 a1b2c3\n", "sealed 10\n", "seal 10 00000000\n", "start 2 700\nx"} {
		_, err := ParseSuccessor([]byte(bad))
		require.Error(t, err, "%q", bad)
	}
}

// writeClosed writes the first n bytes of pattern as epoch 1 of the test
// stream, flushes them and closes the Log, leaving the stream unsealed.
func writeClosed(t *testing.T, e *logEnv, n int) []byte {
	t.Helper()
	ctx := context.Background()
	l, err := Open(ctx, e.mem, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	data := pattern(n)
	require.NoError(t, l.Append(0, data))
	require.NoError(t, l.Flush(ctx))
	require.NoError(t, l.Close())
	return data
}

func storedNode(e *logEnv, mode Mode) (map[string]StoredPort, error) {
	return StoredNode(context.Background(), e.mem, testPrefix, testKey.Namespace, testKey.RunUID, testKey.Node,
		[]string{testKey.Port}, mode)
}

// TestViewIgnoresSuccessorKeys: successor keys in a listing change neither
// the view nor the dead segments.
func TestViewIgnoresSuccessorKeys(t *testing.T) {
	without := []objstore.ObjectInfo{
		{Key: SegmentKey(testPrefix, testKey, 1, 0), Size: 100},
		{Key: SegmentKey(testPrefix, testKey, 1, 100), Size: 100},
		{Key: SegmentKey(testPrefix, testKey, 1, 200), Size: 100},
		{Key: EpochKey(testPrefix, testKey, 1, 0)},
		{Key: EpochKey(testPrefix, testKey, 2, 150)},
		{Key: SegmentKey(testPrefix, testKey, 2, 150), Size: 50},
	}
	with := append([]objstore.ObjectInfo{
		{Key: SuccessorKey(testPrefix, testKey, 0), Size: 12},
		{Key: SuccessorKey(testPrefix, testKey, 1), Size: 14},
	}, without...)
	want, wantDead, err := BuildView(without)
	require.NoError(t, err)
	require.NotEmpty(t, wantDead)
	got, gotDead, err := BuildView(with)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, wantDead, gotDead)
}

// TestSealedByKey: the successor key of the newest epoch saying "sealed"
// seals the stream, without sealed.json.
func TestSealedByKey(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	data := writeClosed(t, e, 1000)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), SealSuccessor(1000, wire.CRC32C(data)).Encode())
	for _, mode := range []Mode{ModeReplay, ModeCheckpoint, ModeAtomic} {
		t.Run(string(mode), func(t *testing.T) {
			l := e.open(t, mode)
			sealed, length := l.Sealed()
			require.True(t, sealed)
			require.EqualValues(t, 1000, length)
			require.EqualValues(t, 1000, l.Released())
			_, err := l.ReadAt(ctx, 1000, 10)
			require.ErrorIs(t, err, ErrEOF)

			got, err := storedNode(e, mode)
			require.NoError(t, err)
			require.True(t, got[testKey.Port].Sealed)
			require.EqualValues(t, 1000, got[testKey.Port].Released)
		})
	}
}

// TestSealedByKeyWrongLength: a key that seals at a length other than the
// view's end makes the stream fail to build.
func TestSealedByKeyWrongLength(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	data := writeClosed(t, e, 1000)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), SealSuccessor(900, wire.CRC32C(data)).Encode())
	_, err := Open(ctx, e.mem, testPrefix, testKey, ModeReplay, e.opts)
	require.ErrorContains(t, err, "records 900 bytes, segments hold 1000")
	_, err = storedNode(e, ModeReplay)
	require.ErrorContains(t, err, "records 900 bytes, segments hold 1000")
}

// TestKeyOfANewestEpochSayingStart: a key announcing a start whose marker
// is not listed changes nothing; sealed.json still decides.
func TestKeyOfANewestEpochSayingStart(t *testing.T) {
	e := newEnv(100)
	data := writeClosed(t, e, 1000)
	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), StartSuccessor(2, 0).Encode())
	l := e.open(t, ModeReplay)
	require.Equal(t, 1, l.MaxEpoch())
	require.EqualValues(t, 1000, l.Durable())
	sealed, _ := l.Sealed()
	require.False(t, sealed)

	body, err := SealedMarker(1000, wire.CRC32C(data))
	require.NoError(t, err)
	putRaw(t, e.mem, SealedKey(testPrefix, testKey), body)
	l = e.open(t, ModeReplay)
	sealed, length := l.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 1000, length)
}

// TestKeyOfAnOlderEpochIsNotRead: only the newest epoch's key is fetched.
func TestKeyOfAnOlderEpochIsNotRead(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	l, err := Open(ctx, e.mem, testPrefix, testKey, ModeReplay, e.opts)
	require.NoError(t, err)
	require.NoError(t, l.StartEpoch(ctx, 1, 0))
	require.NoError(t, l.Append(0, pattern(500)))
	require.NoError(t, l.Flush(ctx))
	require.NoError(t, l.StartEpoch(ctx, 2, 500))
	require.NoError(t, l.Close())
	require.Equal(t, "start 2 500\n", e.successorBody(t, 1), "written by the start of epoch 2")

	before := e.mem.Calls("get")
	r := e.open(t, ModeReplay)
	require.Equal(t, before, e.mem.Calls("get"))
	require.Equal(t, 2, r.MaxEpoch())
	sealed, _ := r.Sealed()
	require.False(t, sealed)
}

// TestUnreadableKeyFailsTheOpen: a listed key of the newest epoch that
// cannot be read or parsed fails every reader; it is never taken for
// "not sealed".
func TestUnreadableKeyFailsTheOpen(t *testing.T) {
	ctx := context.Background()
	key := SuccessorKey(testPrefix, testKey, 1)
	check := func(t *testing.T, e *logEnv, reader *Log, arm func()) {
		t.Helper()
		arm()
		_, err := Open(ctx, e.mem, testPrefix, testKey, ModeReplay, e.opts)
		require.ErrorContains(t, err, key)
		arm()
		_, err = storedNode(e, ModeReplay)
		require.ErrorContains(t, err, key)
		arm()
		require.ErrorContains(t, reader.Refresh(ctx), key)
		sealed, _ := reader.Sealed()
		require.False(t, sealed)
	}

	t.Run("garbage", func(t *testing.T) {
		e := newEnv(100)
		writeClosed(t, e, 1000)
		reader := e.open(t, ModeReplay)
		putRaw(t, e.mem, key, []byte("garbage"))
		check(t, e, reader, func() {})
	})
	t.Run("failed get", func(t *testing.T) {
		e := newEnv(100)
		data := writeClosed(t, e, 1000)
		reader := e.open(t, ModeReplay)
		putRaw(t, e.mem, key, SealSuccessor(1000, wire.CRC32C(data)).Encode())
		check(t, e, reader, func() { e.mem.FailNext("get", 1, errors.New("boom")) })
	})
}

// TestRefreshSeesASealByKey: an idle Log adopts a seal made by key alone
// and wakes its subscribers.
func TestRefreshSeesASealByKey(t *testing.T) {
	ctx := context.Background()
	e := newEnv(100)
	writer := e.started(t, ModeReplay)
	data := pattern(1000)
	require.NoError(t, writer.Append(0, data))
	require.NoError(t, writer.Flush(ctx))
	reader := e.open(t, ModeAtomic)
	require.EqualValues(t, 0, reader.Released())

	putRaw(t, e.mem, SuccessorKey(testPrefix, testKey, 1), SealSuccessor(1000, wire.CRC32C(data)).Encode())
	sub, cancel := reader.Subscribe()
	defer cancel()
	require.NoError(t, reader.Refresh(ctx))
	require.True(t, notified(sub), "subscribers were not woken")
	sealed, length := reader.Sealed()
	require.True(t, sealed)
	require.EqualValues(t, 1000, length)
	require.EqualValues(t, 1000, reader.Released())
}
