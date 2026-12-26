package stream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/wire"
)

// storedScript drives real Logs of one node and checks, at every step, that
// StoredNode sees from the store alone what the Logs report.
type storedScript struct {
	t     *testing.T
	e     *logEnv
	mode  Mode
	ports []string
	logs  map[string]*Log
}

func newStoredScript(t *testing.T, mode Mode, ports ...string) *storedScript {
	return &storedScript{t: t, e: newEnv(4), mode: mode, ports: ports, logs: map[string]*Log{}}
}

func (s *storedScript) key(port string) Key {
	return Key{Namespace: testKey.Namespace, RunUID: testKey.RunUID, Node: testKey.Node, Port: port}
}

// reopen closes the node's logs, as a coordinator restart does, and opens
// them again.
func (s *storedScript) reopen() {
	s.t.Helper()
	for _, p := range s.ports {
		if l := s.logs[p]; l != nil {
			require.NoError(s.t, l.Close())
		}
		l, err := Open(context.Background(), s.e.mem, testPrefix, s.key(p), s.mode, s.e.opts)
		require.NoError(s.t, err)
		s.logs[p] = l
	}
}

func (s *storedScript) close() {
	for _, l := range s.logs {
		_ = l.Close()
	}
}

func (s *storedScript) start(epoch int, at uint64) {
	s.t.Helper()
	for _, p := range s.ports {
		require.NoError(s.t, s.logs[p].StartEpoch(context.Background(), epoch, at))
	}
}

func (s *storedScript) write(port string, n int) {
	s.t.Helper()
	l := s.logs[port]
	require.NoError(s.t, l.Append(l.Next(), pattern(n)))
	require.NoError(s.t, l.Flush(context.Background()))
}

// checkpoint stores a checkpoint and releases each port to it, as the
// coordinator does when it commits one.
func (s *storedScript) checkpoint(seq uint64, epoch int, out map[string]uint64) {
	s.t.Helper()
	require.NoError(s.t, SaveCheckpoint(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, Checkpoint{Seq: seq, Epoch: epoch, Out: out}))
	for p, at := range out {
		s.logs[p].Release(at)
	}
}

func (s *storedScript) seal() {
	s.t.Helper()
	for _, p := range s.ports {
		require.NoError(s.t, s.logs[p].Seal(context.Background()))
	}
}

// check compares StoredNode with the Logs.
func (s *storedScript) check(step string) {
	s.t.Helper()
	got, err := StoredNode(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, s.ports, s.mode)
	require.NoError(s.t, err, step)
	require.Len(s.t, got, len(s.ports), step)
	for _, p := range s.ports {
		l := s.logs[p]
		sealed, _ := l.Sealed()
		require.Equal(s.t, l.Released(), got[p].Released, "%s: %s released", step, p)
		require.Equal(s.t, sealed, got[p].Sealed, "%s: %s sealed", step, p)
		require.Equal(s.t, l.Durable(), got[p].Index.End, "%s: %s end", step, p)
	}
}

func TestStoredReplay(t *testing.T) {
	s := newStoredScript(t, ModeReplay, "out", "err")
	defer s.close()
	s.reopen()
	s.check("empty")
	s.start(1, 0)
	s.write("out", 10)
	s.write("err", 3)
	s.check("written")
	// A new attempt starts where the stream ends (replay never truncates).
	s.reopen()
	s.check("reopened")
	for _, p := range s.ports {
		l := s.logs[p]
		require.NoError(t, l.StartEpoch(context.Background(), 2, l.Durable()))
	}
	s.write("out", 5)
	s.check("new epoch")
	s.seal()
	s.check("sealed")
}

func TestStoredCheckpoint(t *testing.T) {
	s := newStoredScript(t, ModeCheckpoint, "out", "err")
	defer s.close()
	s.reopen()
	s.start(1, 0)
	s.write("out", 10)
	s.write("err", 6)
	s.check("no checkpoint")
	s.checkpoint(1, 1, map[string]uint64{"out": 4, "err": 2})
	s.check("first checkpoint")
	s.write("out", 4)
	s.checkpoint(2, 1, map[string]uint64{"out": 8, "err": 6})
	s.check("second checkpoint")

	// A new attempt starts at the checkpoint and truncates what follows.
	s.reopen()
	ck := &Checkpoint{Out: map[string]uint64{"out": 8, "err": 6}}
	for _, p := range s.ports {
		s.logs[p].Release(CheckpointRelease(ck, p))
		require.NoError(t, s.logs[p].StartEpoch(context.Background(), 2, CheckpointRelease(ck, p)))
	}
	s.check("new epoch")

	// A checkpoint of the dead attempt lands late, above the new epoch's
	// start: it is not valid and releases nothing.
	require.NoError(t, SaveCheckpoint(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node,
		Checkpoint{Seq: 3, Epoch: 1, Out: map[string]uint64{"out": 12, "err": 6}}))
	s.check("stale checkpoint")

	s.write("out", 5)
	s.write("err", 1)
	s.check("written after truncation")
	s.checkpoint(4, 2, map[string]uint64{"out": 11, "err": 7})
	s.check("checkpoint of the new epoch")
	s.seal()
	s.check("sealed")
}

func TestStoredAtomic(t *testing.T) {
	s := newStoredScript(t, ModeAtomic, "out")
	defer s.close()
	s.reopen()
	s.start(1, 0)
	s.write("out", 9)
	s.check("written")
	// A new attempt starts again at 0.
	s.reopen()
	s.start(2, 0)
	s.check("new epoch")
	s.write("out", 6)
	s.check("rewritten")
	s.seal()
	s.check("sealed")
}

func TestStoredCheckpointWithoutValidCheckpointIsZero(t *testing.T) {
	s := newStoredScript(t, ModeCheckpoint, "out")
	defer s.close()
	s.reopen()
	s.start(1, 0)
	s.write("out", 10)
	s.check("no checkpoint at all")

	// The next attempt starts at 0, then the first attempt's checkpoint
	// lands: its Out lies above the new epoch's start, so it is not valid.
	s.reopen()
	s.start(2, 0)
	require.NoError(t, SaveCheckpoint(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node,
		Checkpoint{Seq: 1, Epoch: 1, Out: map[string]uint64{"out": 6}}))
	s.write("out", 8)
	got, err := StoredNode(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, []string{"out"}, ModeCheckpoint)
	require.NoError(t, err)
	require.Equal(t, uint64(8), got["out"].Index.End)
	require.Zero(t, got["out"].Released)
	require.False(t, got["out"].Sealed)
	s.check("only an invalid checkpoint")
}

func TestStoredAtomicUnsealedIsZero(t *testing.T) {
	s := newStoredScript(t, ModeAtomic, "out")
	defer s.close()
	s.reopen()
	s.start(1, 0)
	s.write("out", 12)
	got, err := StoredNode(context.Background(), s.e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, []string{"out"}, ModeAtomic)
	require.NoError(t, err)
	require.Equal(t, uint64(12), got["out"].Index.End)
	require.Zero(t, got["out"].Released)
	require.False(t, got["out"].Sealed)
}

func TestStoredSealedMarkerMustMatch(t *testing.T) {
	e := newEnv(4)
	l := e.started(t, ModeAtomic)
	require.NoError(t, l.Append(0, pattern(5)))
	require.NoError(t, l.Seal(context.Background()))
	// A segment that appears after the seal contradicts sealed.json.
	extra := pattern(3)
	require.NoError(t, e.mem.PutIfAbsent(context.Background(), SegmentKey(testPrefix, testKey, 1, 5), extra, wire.CRC32C(extra)))
	_, err := StoredNode(context.Background(), e.mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, []string{testKey.Port}, ModeAtomic)
	require.Error(t, err)
}

func TestStoredUnknownMode(t *testing.T) {
	_, err := StoredNode(context.Background(), newEnv(4).mem, testPrefix,
		testKey.Namespace, testKey.RunUID, testKey.Node, []string{"out"}, Mode("other"))
	require.Error(t, err)
}

// TestSealedMarkerShared: SealedMarker writes what a Log's Seal writes,
// and ParseSealedMarker reads back its length and checksum, so another
// writer of a stream (a parallel node's output) seals in the same format.
func TestSealedMarkerShared(t *testing.T) {
	ctx := context.Background()
	e := newEnv(4)
	l := e.started(t, ModeReplay)
	defer l.Close()
	data := pattern(11)
	require.NoError(t, l.Append(0, data))
	require.NoError(t, l.Seal(ctx))
	stored, _, err := e.mem.Get(ctx, SealedKey(testPrefix, testKey))
	require.NoError(t, err)
	body, err := SealedMarker(11, wire.CRC32C(data))
	require.NoError(t, err)
	require.Equal(t, string(body), string(stored))
	length, crc, err := ParseSealedMarker(stored)
	require.NoError(t, err)
	require.Equal(t, uint64(11), length)
	require.Equal(t, wire.CRC32C(data), crc)

	for _, bad := range []string{`{"bytes":1,"crc32c":"xyz"}`, `{"bytes":1}`, `not json`, `{"bytes":1,"crc32c":"1234567890"}`} {
		_, _, err := ParseSealedMarker([]byte(bad))
		require.Error(t, err, bad)
	}
}

// TestLogIsASource: a Log meets Source, SealedLength agreeing with Sealed.
func TestLogIsASource(t *testing.T) {
	ctx := context.Background()
	e := newEnv(4)
	l := e.started(t, ModeReplay)
	defer l.Close()
	var src Source = l
	length, sealed := src.SealedLength()
	require.Equal(t, [2]any{uint64(0), false}, [2]any{length, sealed})
	require.NoError(t, l.Append(0, []byte("abc")))
	require.NoError(t, l.Seal(ctx))
	length, sealed = src.SealedLength()
	require.Equal(t, [2]any{uint64(3), true}, [2]any{length, sealed})
	_, err := src.ReadAt(ctx, 3, 1)
	require.ErrorIs(t, err, ErrEOF)
}
