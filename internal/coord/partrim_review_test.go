package coord

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/objstore"
)

// getHook runs before, once, ahead of the first Get of a key ending in suffix.
type getHook struct {
	objstore.Store
	suffix string
	before func()
	done   bool
}

func (h *getHook) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if strings.HasSuffix(key, h.suffix) && !h.done {
		h.done = true
		h.before()
	}
	return h.Store.Get(ctx, key)
}

// TestParallelSafeOffsetUnderATrimMeanwhile (review of Task 10, fix round
// 1): a decision lists par's release records (newest released on every
// port: the age cut [100, 110)); before it reads that cut, owner A releases
// [110, 120) and [120, 130) and trims par to its batch at 120 (deleting the
// cut at 100), and stale owner B cuts [100, 1124) (its create wins). The
// safe offset must not come from B's cut (1123, while the batch at 130 is
// not released and its delivery begins at 129): the decision gets no safe
// offset this time.
func TestParallelSafeOffsetUnderATrimMeanwhile(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	par := kindNode("par", "parallel", &EdgeRef{Node: "src", Port: "output"}, "output")
	topo := RunTopology{Namespace: testNS, RunUID: testRun, Nodes: []NodeSpec{kindNode("src", "checkpoint", nil, "output"), par}}
	pk := batch.Key{Prefix: "p", Namespace: testNS, RunUID: testRun, Node: "par"}
	o, err := batch.OpenOutput(ctx, m, pk, "output", nil)
	require.NoError(t, err)
	cuts := []batch.Range{{Start: 0, End: 100}, {Start: 100, End: 110}, {Start: 110, End: 120}, {Start: 120, End: 130}, {Start: 130, End: 140}}
	for _, r := range cuts {
		_, err := batch.Cut(ctx, m, pk, r)
		require.NoError(t, err)
		_, _, err = batch.CommitBatch(ctx, m, pk, r.Start, batch.Commit{Execution: batch.Execution{Seq: r.Start}})
		require.NoError(t, err)
	}
	rel := func(r batch.Range) {
		require.NoError(t, o.Release(ctx, r.Start, batch.Execution{Seq: r.Start}, batch.PortOutput{}))
	}
	rel(cuts[0])
	rel(cuts[1])
	h := &getHook{Store: m, suffix: "batches/cut/00000000000000000100", before: func() {
		rel(cuts[2])
		rel(cuts[3])
		v, err := batch.ListReleased(ctx, m, pk, []string{"output"})
		require.NoError(t, err)
		rec, err := v.Marker(ctx, m, pk, 3)
		require.NoError(t, err)
		garbage, err := batch.Trim(ctx, m, pk, 120, rec, nil)
		require.NoError(t, err)
		for _, g := range garbage {
			require.NoError(t, m.Delete(ctx, g.Key))
		}
		got, err := batch.Cut(ctx, m, pk, batch.Range{Start: 100, End: 1124})
		require.NoError(t, err)
		require.Equal(t, uint64(1124), got.End, "B's create won")
	}}
	off, ok, err := safeOffset(ctx, h, "p", topo, par)
	require.ErrorIs(t, err, batch.ErrTrimmedMeanwhile, "safe offset %d (ok %v); the batch at 130 is not released", off, ok)
	require.False(t, ok)

	// The next decision, from a fresh listing, holds.
	off, ok, err = safeOffset(ctx, m, "p", topo, par)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, inputFrom(130), off)
}
