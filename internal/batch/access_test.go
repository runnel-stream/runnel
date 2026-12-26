package batch

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

// TestOutputNewestAndErr: Newest follows the release records, also across
// a reopen and for an empty output; Err reports what broke the Output.
func TestOutputNewestAndErr(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	o := mustOpen(t, s)
	_, ok := o.Newest()
	require.False(t, ok)
	releaseBatch(t, s, o, 0, Execution{}, "abc")
	require.NoError(t, o.Release(ctx, 10, Execution{}, PortOutput{}))
	in, ok := o.Newest()
	require.True(t, ok)
	require.Equal(t, uint64(10), in)
	in, ok = mustOpen(t, s).Newest()
	require.True(t, ok)
	require.Equal(t, uint64(10), in)

	require.NoError(t, o.Err())
	require.Error(t, o.Release(ctx, 5, Execution{}, PortOutput{}))
	require.ErrorContains(t, o.Err(), "not after batch 10")
}

// TestListParts: the parts of an execution's port in order, with their
// lengths and checksums; a gap ends the run; other ports and executions are
// not mixed in.
func TestListParts(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		e := Execution{Slot: 1, Attempt: 2, Seq: 3}
		parts, err := ListParts(ctx, s, fixture, 100, e, "out")
		require.NoError(t, err)
		require.Empty(t, parts)

		want := putParts(t, s, "out", 100, e, "abc", "de")
		putParts(t, s, "err", 100, e, "zzzz")
		putParts(t, s, "out", 100, Execution{Slot: 1, Attempt: 2, Seq: 4}, "q")
		require.NoError(t, PutPart(ctx, s, fixture, 100, e, "out", 3, []byte("after a gap")))
		parts, err = ListParts(ctx, s, fixture, 100, e, "out")
		require.NoError(t, err)
		require.Equal(t, want.Parts, parts)

		_, err = ListParts(ctx, s, fixture, 100, e, "a/b")
		require.Error(t, err)
	})
}

// TestSentinels: writes that cannot succeed wrap ErrConflict; objects that
// do not decode wrap ErrCorrupt; transport errors wrap neither.
func TestSentinels(t *testing.T) {
	s := objstore.NewMem()
	ctx := context.Background()
	e := Execution{Slot: 0, Attempt: 1, Seq: 1}
	require.NoError(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("abc")))
	require.ErrorIs(t, PutPart(ctx, s, fixture, 0, e, "out", 0, []byte("xyz")), ErrConflict)

	_, _, err := CommitBatch(ctx, s, fixture, 0, Commit{Execution: e})
	require.NoError(t, err)
	_, _, err = CommitBatch(ctx, s, fixture, 0, Commit{Execution: e, Ports: map[string]PortOutput{"out": output("abc")}})
	require.ErrorIs(t, err, ErrConflict)

	key := commitKey(fixture, 100)
	require.NoError(t, s.PutIfAbsent(ctx, key, []byte("{"), wire.CRC32C([]byte("{"))))
	_, _, err = CommitBatch(ctx, s, fixture, 100, Commit{Execution: e})
	require.ErrorIs(t, err, ErrCorrupt)

	o := mustOpen(t, s)
	putRecord(t, s, 0, 0, map[string]bool{"other": true})
	require.ErrorIs(t, o.Release(ctx, 0, e, PortOutput{}), ErrConflict)

	boom := errors.New("down")
	s.FailNext("put", 1, boom)
	err = PutPart(ctx, s, fixture, 0, e, "out", 1, []byte("d"))
	require.ErrorIs(t, err, boom)
	require.NotErrorIs(t, err, ErrConflict)
	require.NotErrorIs(t, err, ErrCorrupt)
}
