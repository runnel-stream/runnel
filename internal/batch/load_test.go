package batch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/wire"
)

func TestLoad(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		for _, r := range []Range{{0, 100}, {100, 250}, {250, 400}} {
			_, err := Cut(ctx, s, fixture, r)
			require.NoError(t, err)
		}
		// Batch 0: committed by w, with parts of loser l left over.
		w, l := Execution{Slot: 0, Attempt: 1, Seq: 0}, Execution{Slot: 1, Attempt: 1, Seq: 0}
		require.NoError(t, PutPart(ctx, s, fixture, 0, w, "out", 0, []byte("abc")))
		require.NoError(t, PutPart(ctx, s, fixture, 0, l, "out", 0, []byte("xy")))
		require.NoError(t, PutPart(ctx, s, fixture, 0, l, "out", 1, []byte("z")))
		_, won, err := CommitBatch(ctx, s, fixture, 0, Commit{Execution: w, Ports: map[string]PortOutput{"out": output("abc")}})
		require.NoError(t, err)
		require.True(t, won)
		// Batch 1: uncommitted, parts of two executions (one on two ports),
		// one failure.
		a, b := Execution{Slot: 2, Attempt: 1, Seq: 3}, Execution{Slot: 0, Attempt: 4, Seq: 1}
		require.NoError(t, PutPart(ctx, s, fixture, 100, a, "out", 0, []byte("p")))
		require.NoError(t, PutPart(ctx, s, fixture, 100, a, "err", 0, []byte("q")))
		require.NoError(t, PutPart(ctx, s, fixture, 100, b, "out", 0, []byte("r")))
		require.NoError(t, RecordFailure(ctx, s, fixture, 100, Failure{Execution: Execution{Slot: 1, Attempt: 1, Seq: 2}, ExitCode: 1}))
		// Batch 2: untouched.

		st, err := Load(ctx, s, fixture)
		require.NoError(t, err)
		require.Equal(t, &State{
			Cuts:        []Range{{0, 100}, {100, 250}, {250, 400}},
			Committed:   map[uint64]bool{0: true},
			Failures:    map[uint64][]Execution{100: {{Slot: 1, Attempt: 1, Seq: 2}}},
			Started:     map[uint64][]Execution{100: {b, a}},
			Losers:      map[uint64][]Execution{0: {l}},
			FailedExecs: map[Execution]uint64{{Slot: 1, Attempt: 1, Seq: 2}: 100},
		}, st)
	})
}

func TestLoadEmpty(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		st, err := Load(context.Background(), s, fixture)
		require.NoError(t, err)
		require.Equal(t, &State{
			Committed: map[uint64]bool{},
			Failures:  map[uint64][]Execution{},
			Started:   map[uint64][]Execution{},
			Losers:    map[uint64][]Execution{},
		}, st)
	})
}

func TestLoadRejectsGap(t *testing.T) {
	ctx := context.Background()
	raw := func(t *testing.T, s objstore.Store, key, body string) {
		t.Helper()
		require.NoError(t, s.PutIfAbsent(ctx, key, []byte(body), wire.CRC32C([]byte(body))))
	}
	e := Execution{Slot: 0, Attempt: 1}
	for name, setup := range map[string]func(t *testing.T, s objstore.Store){
		"chain does not start at 0": func(t *testing.T, s objstore.Store) {
			_, err := Cut(ctx, s, fixture, Range{Start: 100, End: 200})
			require.NoError(t, err)
		},
		"parts of a batch that is not cut": func(t *testing.T, s objstore.Store) {
			_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
			require.NoError(t, err)
			require.NoError(t, PutPart(ctx, s, fixture, 50, e, "out", 0, []byte("x")))
		},
		"commit beyond the chain": func(t *testing.T, s objstore.Store) {
			_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
			require.NoError(t, err)
			_, _, err = CommitBatch(ctx, s, fixture, 300, Commit{Execution: e})
			require.NoError(t, err)
		},
		"last cut ends before it starts": func(t *testing.T, s objstore.Store) {
			_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
			require.NoError(t, err)
			raw(t, s, cutKey(fixture, 100), `{"end":50}`)
		},
		"last cut is not JSON": func(t *testing.T, s objstore.Store) {
			_, err := Cut(ctx, s, fixture, Range{Start: 0, End: 100})
			require.NoError(t, err)
			raw(t, s, cutKey(fixture, 100), `{"end":`)
		},
		"malformed key": func(t *testing.T, s objstore.Store) {
			raw(t, s, "runnel/ns1/runs/uid-1/nodes/embed/batches/cut/42", `{"end":50}`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, s objstore.Store) {
				setup(t, s)
				_, err := Load(ctx, s, fixture)
				require.Error(t, err)
			})
		})
	}
}

func TestLoadCountsRequests(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		const n, size = 1000, 10
		for i := uint64(0); i < n; i++ {
			start := i * size
			_, err := Cut(ctx, s, fixture, Range{Start: start, End: start + size})
			require.NoError(t, err)
			e := Execution{Slot: int(i % 4), Attempt: 1, Seq: i}
			require.NoError(t, PutPart(ctx, s, fixture, start, e, "out", 0, []byte("part")))
			_, won, err := CommitBatch(ctx, s, fixture, start, Commit{Execution: e, Ports: map[string]PortOutput{"out": output("part")}})
			require.NoError(t, err)
			require.True(t, won)
		}

		c := &counting{Store: s}
		st, err := Load(ctx, c, fixture)
		require.NoError(t, err)
		require.Len(t, st.Cuts, n)
		require.Equal(t, Range{Start: (n - 1) * size, End: n * size}, st.Cuts[n-1])
		require.Len(t, st.Committed, n)
		require.Empty(t, st.Started)
		require.Empty(t, st.Losers)
		require.Equal(t, int64(3), c.lists.Load(), "the node, its trim markers, and the markers again after the last cut is read")
		require.Equal(t, int64(1), c.gets.Load())
		require.Zero(t, c.heads.Load()+c.puts.Load()+c.deletes.Load())
	})
}

// TestLoadCapsLoserLookups: after a crash that stopped cleanup, Load reads at
// most maxLoserLookups commit markers, for the lowest batches.
func TestLoadCapsLoserLookups(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	const n, size = 100, 10
	w, l := Execution{Slot: 0, Attempt: 1}, Execution{Slot: 1, Attempt: 1}
	for i := uint64(0); i < n; i++ {
		start := i * size
		_, err := Cut(ctx, m, fixture, Range{Start: start, End: start + size})
		require.NoError(t, err)
		require.NoError(t, PutPart(ctx, m, fixture, start, w, "out", 0, []byte("w")))
		require.NoError(t, PutPart(ctx, m, fixture, start, l, "out", 0, []byte("l")))
		_, won, err := CommitBatch(ctx, m, fixture, start, Commit{Execution: w, Ports: map[string]PortOutput{"out": output("w")}})
		require.NoError(t, err)
		require.True(t, won)
	}

	c := &counting{Store: m}
	st, err := Load(ctx, c, fixture)
	require.NoError(t, err)
	require.Equal(t, int64(3), c.lists.Load(), "the node, its trim markers, and the markers again after the last cut is read")
	require.Equal(t, int64(1+maxLoserLookups), c.gets.Load(), "the last cut, then one marker per loser lookup")
	require.Len(t, st.Losers, maxLoserLookups)
	for i := uint64(0); i < maxLoserLookups; i++ {
		require.Equal(t, []Execution{l}, st.Losers[i*size])
	}
}
