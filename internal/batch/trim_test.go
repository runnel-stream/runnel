package batch

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/stream"
)

// trimTo trims the node of fixture with ports to the released batch at
// inStart, deciding the marker's body from the store's release records,
// and returns the garbage (nothing deleted).
func trimTo(t *testing.T, s objstore.Store, k Key, inStart uint64, ports ...string) []objstore.ObjectInfo {
	t.Helper()
	ctx := context.Background()
	v, err := ListReleased(ctx, s, k, ports)
	require.NoError(t, err)
	i := slices.IndexFunc(v.Batches, func(b ReleasedBatch) bool { return b.In == inStart })
	require.Positive(t, i, "batch %d released after the first kept", inStart)
	rec, err := v.Marker(ctx, s, k, i)
	require.NoError(t, err)
	garbage, err := Trim(ctx, s, k, inStart, rec, nil)
	require.NoError(t, err)
	return garbage
}

func deleteAll(t *testing.T, s objstore.Store, objs []objstore.ObjectInfo) {
	t.Helper()
	for _, o := range objs {
		require.NoError(t, s.Delete(context.Background(), o.Key))
	}
}

// copyStore returns a Mem holding every object of s.
func copyStore(t *testing.T, s objstore.Store) *objstore.Mem {
	t.Helper()
	ctx := context.Background()
	objs, err := s.List(ctx, "")
	require.NoError(t, err)
	m := objstore.NewMem()
	for _, o := range objs {
		data, crc, err := s.Get(ctx, o.Key)
		require.NoError(t, err)
		require.NoError(t, m.PutIfAbsent(ctx, o.Key, data, crc))
	}
	return m
}

// readAll reads o from its trim point to its end.
func readAll(t *testing.T, o *Output) []byte {
	t.Helper()
	var out []byte
	for off := o.TrimPoint(); off < o.End(); {
		b, err := o.ReadAt(context.Background(), off, 1<<20)
		require.NoError(t, err)
		out = append(out, b...)
		off += uint64(len(b))
	}
	return out
}

// TestLoadBeginsAtTheTrimMarker (Review Focus 1): a trimmed node loads from
// its marker; every state of the deletion of the garbage (each prefix of
// it, in its order and backwards, and random subsets) loads to the same
// State, and so does the store before any deletion.
func TestLoadBeginsAtTheTrimMarker(t *testing.T) {
	ctx := context.Background()
	ports := []string{"out", "err"}
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 12, 10, 8, ports...)
	require.NoError(t, RecordFailure(ctx, m, fixture, 2*batchLen, Failure{Execution: Execution{Slot: 4, Attempt: 1}, Pod: true}))
	garbage := trimTo(t, m, fixture, 6*batchLen, ports...)
	require.NotEmpty(t, garbage)
	for _, o := range garbage {
		in := garbageBatch(t, o.Key)
		require.Less(t, in, uint64(6*batchLen), o.Key)
	}

	want, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, uint64(6*batchLen), want.TrimStart)
	require.Equal(t, Range{Start: 6 * batchLen, End: 7 * batchLen}, want.Cuts[0])
	require.Len(t, want.Cuts, 6)
	require.Empty(t, want.FailedExecs, "a failure of a trimmed batch counts for nothing")

	states := [][]objstore.ObjectInfo{}
	for i := range garbage {
		states = append(states, garbage[:i+1])
		rev := slices.Clone(garbage)
		slices.Reverse(rev)
		states = append(states, rev[:i+1])
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	for range 20 {
		var sub []objstore.ObjectInfo
		for _, o := range garbage {
			if rnd.IntN(2) == 0 {
				sub = append(sub, o)
			}
		}
		states = append(states, sub)
	}
	for _, del := range states {
		c := copyStore(t, m)
		deleteAll(t, c, del)
		got, err := Load(ctx, c, fixture)
		require.NoError(t, err)
		require.Equal(t, want, got)
		for _, port := range ports {
			o, err := OpenOutput(ctx, c, fixture, port, nil)
			require.NoError(t, err)
			ref, err := OpenOutput(ctx, m, fixture, port, nil)
			require.NoError(t, err)
			require.Equal(t, ref.TrimPoint(), o.TrimPoint())
			require.Equal(t, ref.End(), o.End())
			require.Equal(t, readAll(t, ref), readAll(t, o))
		}
	}
}

// garbageBatch is the input start of the batch a garbage key belongs to.
func garbageBatch(t *testing.T, key string) uint64 {
	t.Helper()
	if _, in, ok := ParseReleaseKey(key); ok && strings.Contains(key, "/"+releasedDir) {
		return in
	}
	rel := strings.TrimPrefix(key, batchesPrefix(fixture))
	_, start, _, ok := parseBatchKey(rel)
	require.True(t, ok, key)
	return start
}

// TestLoadRejectsAChainNotAtTheMarker: a trimmed node whose chain does not
// begin at the marker's batch is an error, as is an untrimmed one whose
// chain does not begin at 0.
func TestLoadRejectsAChainNotAtTheMarker(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 6, 6, 6, "out")
	deleteAll(t, m, trimTo(t, m, fixture, 3*batchLen, "out"))
	_, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.NoError(t, m.Delete(ctx, cutKey(fixture, 3*batchLen)))
	_, err = Load(ctx, m, fixture)
	require.ErrorContains(t, err, "the chain of cuts starts at 40, not 30")

	u := objstore.NewMem()
	_, err = Cut(ctx, u, fixture, Range{Start: 10, End: 20})
	require.NoError(t, err)
	_, err = Load(ctx, u, fixture)
	require.ErrorContains(t, err, "the chain of cuts starts at 10, not 0")
}

// TestStaleWritesBelowTheMarker (carry-in 3): a stale owner writes a cut,
// parts, a commit, a failure and release records (one of them at another
// output offset) of a batch the trim deleted. Load, Refresh and OpenOutput
// see none of it, the output seals to the true checksum, and the next Trim
// returns all of it as garbage.
func TestStaleWritesBelowTheMarker(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 8, 8, 8, "out")
	twin := copyStore(t, m)
	deleteAll(t, m, trimTo(t, m, fixture, 5*batchLen, "out"))
	want, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	wantOut, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)

	b := Execution{Slot: 7, Attempt: 9, Seq: 1}
	stale := uint64(2 * batchLen)
	got, err := Cut(ctx, m, fixture, Range{Start: stale, End: stale + 25}) // another end than the true cut's
	require.NoError(t, err)
	require.Equal(t, stale+25, got.End, "the stale owner wins: the true cut is gone")
	require.NoError(t, PutPart(ctx, m, fixture, stale, b, "out", 0, []byte("stale!")))
	_, won, err := CommitBatch(ctx, m, fixture, stale, Commit{Execution: b, Ports: map[string]PortOutput{"out": output("stale!")}})
	require.NoError(t, err)
	require.True(t, won, "the stale owner wins: the true commit is gone")
	require.NoError(t, RecordFailure(ctx, m, fixture, stale, Failure{Execution: b, Pod: true}))
	require.NoError(t, release(ctx, m, fixture, "out", 2*3, stale, 1234, b, output("stale!")))
	require.NoError(t, release(ctx, m, fixture, "out", 999, stale, 1234, b, output("stale!")))

	again, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, want, again)
	st := *want
	changed, err := Refresh(ctx, m, fixture, &st)
	require.NoError(t, err)
	require.False(t, changed)
	o, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	require.Equal(t, wantOut.End(), o.End())
	require.Equal(t, readAll(t, wantOut), readAll(t, o))
	require.NoError(t, Seal(ctx, m, fixture, "out", o))
	ref, err := OpenOutput(ctx, twin, fixture, "out", nil)
	require.NoError(t, err)
	require.NoError(t, Seal(ctx, twin, fixture, "out", ref))
	require.Equal(t, sealedBody(t, twin), sealedBody(t, m), "sealed as the untrimmed twin")

	garbage, err := Trim(ctx, m, fixture, 5*batchLen, TrimRecord{Ports: map[string]TrimPort{"out": NewTrimPort(0, 0)}}, nil)
	require.NoError(t, err, "the marker is there: nothing is written, its body not compared")
	var keys []string
	for _, g := range garbage {
		keys = append(keys, g.Key)
	}
	require.ElementsMatch(t, []string{
		cutKey(fixture, stale), commitKey(fixture, stale), failureKey(fixture, stale, b),
		PartKey(fixture, stale, b, "out", 0),
		releaseKey(fixture, "out", 6, stale), releaseKey(fixture, "out", 999, stale),
	}, keys)
	deleteAll(t, m, garbage)
	final, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, want, final)
}

func sealedBody(t *testing.T, s objstore.Store) string {
	t.Helper()
	data, _, err := s.Get(context.Background(), stream.SealedKey(fixture.Prefix,
		stream.Key{Namespace: fixture.Namespace, RunUID: fixture.RunUID, Node: fixture.Node, Port: "out"}))
	require.NoError(t, err)
	return string(data)
}

// TestRefreshAdoptsAnotherOwnersTrim: a state loaded before another owner
// trimmed (and deleted) refreshes to the marker: its chain begins there and
// what it knew of the batches before is dropped, never taken for
// corruption; also one that knew none of the batches up to the marker.
func TestRefreshAdoptsAnotherOwnersTrim(t *testing.T) {
	ctx := context.Background()
	for name, known := range map[string]int{"knows batches beyond the marker": 9, "knows none up to it": 3} {
		t.Run(name, func(t *testing.T) {
			m := objstore.NewMem()
			fill(t, m, fixture, 0, known, known, known-1, "out")
			stale, err := Load(ctx, m, fixture)
			require.NoError(t, err)
			fill(t, m, fixture, known, 12, 11, 10, "out")
			deleteAll(t, m, trimTo(t, m, fixture, 6*batchLen, "out"))

			changed, err := Refresh(ctx, m, fixture, stale)
			require.NoError(t, err)
			require.True(t, changed)
			fresh, err := Load(ctx, m, fixture)
			require.NoError(t, err)
			require.Equal(t, uint64(6*batchLen), stale.TrimStart)
			require.Equal(t, fresh.Cuts, stale.Cuts)
			require.Equal(t, fresh.Committed, stale.Committed)
			require.Equal(t, fresh.Started, stale.Started)
			require.Empty(t, stale.Failures)
		})
	}
}

// TestRefreshOfARetainedStateAfterTrim: a state its holder retained from
// its newest released batch on (beyond the marker) refreshes over a trim to
// below that batch, and one retained with no cut (from where the next cut
// starts) over a trim to exactly there.
func TestRefreshOfARetainedStateAfterTrim(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 8, 8, 8, "out")
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	st.Retain(6*batchLen, []Range{st.Cuts[6], st.Cuts[7]}, map[uint64]bool{6 * batchLen: true, 7 * batchLen: true})
	deleteAll(t, m, trimTo(t, m, fixture, 4*batchLen, "out"))
	fill(t, m, fixture, 8, 9, 9, 9, "out")
	changed, err := Refresh(ctx, m, fixture, st)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, uint64(4*batchLen), st.TrimStart)
	require.Equal(t, []Range{{60, 70}, {70, 80}, {80, 90}}, st.Cuts)

	empty, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	empty.Retain(9*batchLen, nil, nil)
	fill(t, m, fixture, 9, 10, 10, 10, "out")
	deleteAll(t, m, trimTo(t, m, fixture, 9*batchLen, "out"))
	changed, err = Refresh(ctx, m, fixture, empty)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, uint64(9*batchLen), empty.TrimStart)
	require.Equal(t, []Range{{90, 100}}, empty.Cuts)
}

// TestRefreshRejectsAMarkerInsideABatch: a marker that is not a boundary of
// the chain a state holds is corruption.
func TestRefreshRejectsAMarkerInsideABatch(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 4, 4, 4, "out")
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.NoError(t, putTrim(ctx, m, fixture, 15, TrimRecord{Ports: map[string]TrimPort{"out": NewTrimPort(4, 0)}}))
	_, err = Refresh(ctx, m, fixture, st)
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestTrimmedOutput: a trimmed port begins at the marker, with its
// checksum; a read below is ErrTrimmed naming both offsets (it panicked
// before); reads above give the untrimmed twin's bytes.
func TestTrimmedOutput(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 6, 6, 6, "out")
	twin := copyStore(t, m)
	deleteAll(t, m, trimTo(t, m, fixture, 4*batchLen, "out"))
	o, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	ref, err := OpenOutput(ctx, twin, fixture, "out", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(4*4), o.TrimPoint(), "four batches of \"pout\"")
	require.Equal(t, uint64(4*batchLen), o.TrimStart())
	require.Equal(t, ref.End(), o.End())
	_, err = o.ReadAt(ctx, 3, 10)
	require.ErrorIs(t, err, stream.ErrTrimmed)
	require.ErrorContains(t, err, "offset 3 is below 16")
	for off := o.TrimPoint(); off < o.End(); off++ {
		a, err := o.ReadAt(ctx, off, 3)
		require.NoError(t, err)
		b, err := ref.ReadAt(ctx, off, 3)
		require.NoError(t, err)
		require.Equal(t, b, a)
	}
}

// TestSealOfATrimmedPort (property): a node with random outputs per port
// (empty ones too), trimmed at a random released batch, possibly again
// later, seals every port to the same sealed.json as its untrimmed twin,
// reopened or not.
func TestSealOfATrimmedPort(t *testing.T) {
	ctx := context.Background()
	for seed := range uint64(40) {
		rnd := rand.New(rand.NewPCG(seed, 7))
		ports := []string{"a", "b"}
		m, twin := objstore.NewMem(), objstore.NewMem()
		n := 3 + rnd.IntN(12)
		outs := map[string]*Output{}
		for _, s := range []objstore.Store{m, twin} {
			for _, port := range ports {
				o, err := OpenOutput(ctx, s, fixture, port, nil)
				require.NoError(t, err)
				outs[fmt.Sprintf("%p/%s", s, port)] = o
			}
		}
		for i := range n {
			start := uint64(i * batchLen)
			e := Execution{Slot: i % 2, Seq: uint64(i)}
			c := Commit{Execution: e, Ports: map[string]PortOutput{}}
			var data [][]string
			for range ports {
				var parts []string
				for range rnd.IntN(3) {
					parts = append(parts, strings.Repeat(string(rune('a'+rnd.IntN(26))), 1+rnd.IntN(9)))
				}
				data = append(data, parts)
			}
			for _, s := range []objstore.Store{m, twin} {
				_, err := Cut(ctx, s, fixture, Range{Start: start, End: start + batchLen})
				require.NoError(t, err)
				for j, port := range ports {
					for seq, p := range data[j] {
						require.NoError(t, PutPart(ctx, s, fixture, start, e, port, seq, []byte(p)))
					}
					c.Ports[port] = output(data[j]...)
				}
				_, _, err = CommitBatch(ctx, s, fixture, start, c)
				require.NoError(t, err)
				for _, port := range ports {
					require.NoError(t, outs[fmt.Sprintf("%p/%s", s, port)].Release(ctx, start, e, c.Ports[port]))
				}
			}
			if i >= 2 && rnd.IntN(3) == 0 {
				at := uint64((1 + rnd.IntN(i-1)) * batchLen)
				if at > outs[fmt.Sprintf("%p/a", m)].TrimStart() {
					garbage := trimTo(t, m, fixture, at, ports...)
					if rnd.IntN(2) == 0 {
						deleteAll(t, m, garbage)
					}
					for _, port := range ports {
						_, err := outs[fmt.Sprintf("%p/%s", m, port)].AdoptTrim(ctx)
						require.NoError(t, err)
					}
				}
			}
		}
		for _, port := range ports {
			if rnd.IntN(2) == 0 {
				o, err := OpenOutput(ctx, m, fixture, port, nil)
				require.NoError(t, err)
				outs[fmt.Sprintf("%p/%s", m, port)] = o
			}
			require.NoError(t, Seal(ctx, m, fixture, port, outs[fmt.Sprintf("%p/%s", m, port)]))
			require.NoError(t, Seal(ctx, twin, fixture, port, outs[fmt.Sprintf("%p/%s", twin, port)]))
			k := stream.SealedKey(fixture.Prefix, stream.Key{Namespace: fixture.Namespace, RunUID: fixture.RunUID, Node: fixture.Node, Port: port})
			a, _, err := m.Get(ctx, k)
			require.NoError(t, err)
			b, _, err := twin.Get(ctx, k)
			require.NoError(t, err)
			require.Equal(t, string(b), string(a), "seed %d port %s", seed, port)
		}
	}
}

// TestRestartCostAfterTrim (design done criterion 6): the store requests of
// Load and OpenOutput after a restart do not grow with the batches already
// released and trimmed: 10 000 against 100.
func TestRestartCostAfterTrim(t *testing.T) {
	ctx := context.Background()
	count := func(n int) [5]int64 {
		m := objstore.NewMem()
		fill(t, m, fixture, 0, n, n, n, "out")
		deleteAll(t, m, trimTo(t, m, fixture, uint64((n-3)*batchLen), "out"))
		c := &counting{Store: m}
		st, err := Load(ctx, c, fixture)
		require.NoError(t, err)
		require.Len(t, st.Cuts, 3)
		_, err = OpenOutput(ctx, c, fixture, "out", nil)
		require.NoError(t, err)
		return [5]int64{c.puts.Load(), c.gets.Load(), c.heads.Load(), c.lists.Load(), c.deletes.Load()}
	}
	small := count(100)
	require.Equal(t, small, count(10000), "puts, gets, heads, lists, deletes")
	t.Logf("requests of Load + OpenOutput (puts, gets, heads, lists, deletes): %v", small)
}

// TestTrimMarker: the guard is asked before the marker is written; two
// owners trimming to the same point both succeed; another body is a
// conflict; a trim below the highest marker writes nothing and returns what
// lies below that one.
func TestTrimMarker(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 8, 8, 8, "out")
	v, err := ListReleased(ctx, m, fixture, []string{"out"})
	require.NoError(t, err)
	rec, err := v.Marker(ctx, m, fixture, 4)
	require.NoError(t, err)
	tp := rec.Ports
	require.EqualValues(t, 4, rec.Batches, "four batches before the first marker")

	_, err = Trim(ctx, m, fixture, 4*batchLen, rec, func() bool { return false })
	require.ErrorIs(t, err, ErrTrimNotNow)
	in, err := TrimStart(ctx, m, fixture)
	require.NoError(t, err)
	require.Zero(t, in, "nothing written")

	g1, err := Trim(ctx, m, fixture, 4*batchLen, rec, func() bool { return true })
	require.NoError(t, err)
	g2, err := Trim(ctx, m, fixture, 4*batchLen, rec, nil)
	require.NoError(t, err, "a second owner deciding the same trim")
	require.Equal(t, g1, g2)
	require.NoError(t, m.Delete(ctx, trimKey(fixture, 4*batchLen)))
	other := map[string]TrimPort{"out": NewTrimPort(tp["out"].Out, 1)}
	require.NoError(t, putTrim(ctx, m, fixture, 4*batchLen, rec))
	err = putTrim(ctx, m, fixture, 4*batchLen, TrimRecord{Ports: other, Batches: rec.Batches})
	require.ErrorIs(t, err, ErrConflict)
	// Another count with the same ports is a contradiction too: the create
	// loses, the loser reads the stored body, and nothing is written.
	err = putTrim(ctx, m, fixture, 4*batchLen, TrimRecord{Ports: tp, Batches: rec.Batches + 1})
	require.ErrorIs(t, err, ErrConflict)
	_, got, _, err := ReadTrim(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, rec, got, "the stored marker is unchanged")

	tp6, err := v.Marker(ctx, m, fixture, 6)
	require.NoError(t, err)
	_, err = Trim(ctx, m, fixture, 6*batchLen, tp6, nil)
	require.NoError(t, err)
	g, err := Trim(ctx, m, fixture, 4*batchLen, rec, func() bool { t.Fatal("the guard of a trim that writes nothing"); return false })
	require.NoError(t, err)
	require.Contains(t, g, objstore.ObjectInfo{Key: trimKey(fixture, 4*batchLen), Size: int64(len(mustEncode(t, rec)))})
	for _, o := range g {
		require.Less(t, garbageBatch(t, o.Key), uint64(6*batchLen), o.Key)
	}
}

func mustEncode(t *testing.T, v any) []byte {
	t.Helper()
	data, err := encode(v)
	require.NoError(t, err)
	return data
}

// TestOutputAdoptsATrim: a writer whose index lags the store (another owner
// released and trimmed) adopts the marker: it ends at the marker's out and
// releases the next batch at the store's place; a release before the
// marker is refused without breaking it; a read of a part a trim deleted
// is ErrTrimmed, and the index then begins at the marker.
func TestOutputAdoptsATrim(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 2, 2, 2, "out")
	lag, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	reader, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	fill(t, m, fixture, 2, 7, 7, 7, "out")
	deleteAll(t, m, trimTo(t, m, fixture, 5*batchLen, "out"))

	_, err = reader.ReadAt(ctx, 1, 1)
	require.ErrorIs(t, err, stream.ErrTrimmed, "its part is gone")
	require.Equal(t, uint64(5*batchLen), reader.TrimStart())

	changed, err := lag.AdoptTrim(ctx)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, uint64(5*4), lag.End())
	e := Execution{Slot: 9}
	err = lag.Release(ctx, 3*batchLen, e, PortOutput{})
	require.ErrorIs(t, err, ErrBelowTrim)
	require.NoError(t, lag.Err())
	c, err := LoadCommit(ctx, m, fixture, 5*batchLen)
	require.NoError(t, err)
	require.NoError(t, lag.Release(ctx, 5*batchLen, c.Execution, c.Ports["out"]), "the same record as the store's")
	c, err = LoadCommit(ctx, m, fixture, 6*batchLen)
	require.NoError(t, err)
	require.NoError(t, lag.Release(ctx, 6*batchLen, c.Execution, c.Ports["out"]))
	fresh, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	require.Equal(t, fresh.End(), lag.End())
}

// TestFirstUnreleased: the input offset of the first batch not released on
// every port, from the store: a batch released on one port only is not.
func TestFirstUnreleased(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	v, err := ListReleased(ctx, m, fixture, []string{"out", "err"})
	require.NoError(t, err)
	f, err := v.FirstUnreleased(ctx, m, fixture)
	require.NoError(t, err)
	require.Zero(t, f)

	fill(t, m, fixture, 0, 5, 5, 3, "out", "err")
	o, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	c, err := LoadCommit(ctx, m, fixture, 3*batchLen)
	require.NoError(t, err)
	require.NoError(t, o.Release(ctx, 3*batchLen, c.Execution, c.Ports["out"]))
	v, err = ListReleased(ctx, m, fixture, []string{"out", "err"})
	require.NoError(t, err)
	require.Len(t, v.Batches, 3)
	f, err = v.FirstUnreleased(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, uint64(3*batchLen), f)

	deleteAll(t, m, trimTo(t, m, fixture, 2*batchLen, "out", "err"))
	v, err = ListReleased(ctx, m, fixture, []string{"out", "err"})
	require.NoError(t, err)
	require.Equal(t, uint64(2*batchLen), v.TrimStart)
	require.Len(t, v.Batches, 1)
	f, err = v.FirstUnreleased(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, uint64(3*batchLen), f)
}

// twice lists every key twice in a row, as MinIO's listing may show a key
// while keys are created and deleted around it.
type twice struct{ objstore.Store }

func (s twice) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	return s.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		var doubled []objstore.ObjectInfo
		for _, o := range page {
			doubled = append(doubled, o, o)
		}
		return fn(doubled)
	})
}

func (s twice) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := s.ListPages(ctx, prefix, "", func(p []objstore.ObjectInfo) error { out = append(out, p...); return nil })
	return out, err
}

// TestKeysListedTwice: Load, OpenOutput and ListReleased of a store whose
// listings show each key twice find what they find in one that does not.
func TestKeysListedTwice(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 6, 5, 4, "out")
	deleteAll(t, m, trimTo(t, m, fixture, 2*batchLen, "out"))
	want, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	got, err := Load(ctx, twice{m}, fixture)
	require.NoError(t, err)
	require.Equal(t, want, got)
	o, err := OpenOutput(ctx, twice{m}, fixture, "out", nil)
	require.NoError(t, err)
	ref, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	require.Equal(t, ref.recs, o.recs)
	v, err := ListReleased(ctx, twice{m}, fixture, []string{"out"})
	require.NoError(t, err)
	require.Len(t, v.Batches, 2)
}

// hookGet runs before, once, ahead of the first Get of key.
type hookGet struct {
	objstore.Store
	key    string
	before func()
	done   bool
}

func (h *hookGet) Get(ctx context.Context, key string) ([]byte, uint32, error) {
	if key == h.key && !h.done {
		h.done = true
		h.before()
	}
	return h.Store.Get(ctx, key)
}

// TestFirstUnreleasedReadsAStaleCut (review of Task 10, fix round 1):
// between ListReleased's listings and FirstUnreleased's GET of the newest
// released batch's cut, another owner releases two more batches and trims
// past that batch (its cut is deleted), and a stale owner cuts it again
// with a longer end. FirstUnreleased must not return the stale cut's end,
// beyond the first batch that is not released: the marker listing after
// its GET shows the trim, and it decides nothing.
func TestFirstUnreleasedReadsAStaleCut(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 6, 6, 4, "out")
	h := &hookGet{Store: m, key: cutKey(fixture, 3*batchLen)}
	v, err := ListReleased(ctx, h, fixture, []string{"out"})
	require.NoError(t, err)
	require.Len(t, v.Batches, 4)
	h.before = func() {
		o, err := OpenOutput(ctx, m, fixture, "out", nil)
		require.NoError(t, err)
		for _, start := range []uint64{4 * batchLen, 5 * batchLen} {
			c, err := LoadCommit(ctx, m, fixture, start)
			require.NoError(t, err)
			require.NoError(t, o.Release(ctx, start, c.Execution, c.Ports["out"]))
		}
		deleteAll(t, m, trimTo(t, m, fixture, 5*batchLen, "out"))
		got, err := Cut(ctx, m, fixture, Range{Start: 3 * batchLen, End: 3*batchLen + 100})
		require.NoError(t, err)
		require.Equal(t, uint64(130), got.End, "the stale owner's create won")
	}
	f, err := v.FirstUnreleased(ctx, h, fixture)
	require.ErrorIs(t, err, ErrTrimmedMeanwhile, "returned %d; the first batch not released starts at 60", f)
}

// TestOpenOutputRejectsAMarkerAtAnotherOut: the first record kept after a
// trim marker must be the marker's batch at the marker's out; another out
// is corruption.
func TestOpenOutputRejectsAMarkerAtAnotherOut(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 4, 4, 4, "out")
	require.NoError(t, putTrim(ctx, m, fixture, 2*batchLen, TrimRecord{Ports: map[string]TrimPort{"out": NewTrimPort(5, 0)}}))
	_, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.ErrorIs(t, err, ErrCorrupt)
	require.ErrorContains(t, err, "places batch 20 at 5")
}

// TestAdoptBreaksOnAContradiction: an index that reaches beyond the
// marker's out with no record of the marker's batch, or holds the marker's
// batch at another out, breaks the Output.
func TestAdoptBreaksOnAContradiction(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 4, 4, 4, "out")
	o, err := OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	require.Equal(t, uint64(16), o.End())
	err = o.Adopt(9*batchLen, NewTrimPort(10, 0), 9)
	require.ErrorContains(t, err, "beyond the trim marker's 10 with no record of its batch")
	require.Error(t, o.Err())

	o, err = OpenOutput(ctx, m, fixture, "out", nil)
	require.NoError(t, err)
	err = o.Adopt(2*batchLen, NewTrimPort(7, 0), 2)
	require.ErrorContains(t, err, "places batch 20 at 7")
	require.Error(t, o.Err())
}

// TestLoadReadsAStaleLastCut (fix round 1, the same shape at the loader):
// between Load's listings and its GET of the last cut listed, another owner
// releases it and the next batch and trims past it, and a stale owner cuts
// it again with a longer end. Load must not take that end for its chain's
// (the next cut would be made at the wrong offset): it fails, and loading
// again finds the newer view.
func TestLoadReadsAStaleLastCut(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 4, 4, 3, "out")
	h := &hookGet{Store: m, key: cutKey(fixture, 3*batchLen), before: func() {
		o, err := OpenOutput(ctx, m, fixture, "out", nil)
		require.NoError(t, err)
		c, err := LoadCommit(ctx, m, fixture, 3*batchLen)
		require.NoError(t, err)
		require.NoError(t, o.Release(ctx, 3*batchLen, c.Execution, c.Ports["out"]))
		fill(t, m, fixture, 4, 5, 5, 5, "out")
		deleteAll(t, m, trimTo(t, m, fixture, 4*batchLen, "out"))
		got, err := Cut(ctx, m, fixture, Range{Start: 3 * batchLen, End: 3*batchLen + 100})
		require.NoError(t, err)
		require.Equal(t, uint64(130), got.End, "the stale owner's create won")
	}}
	st, err := Load(ctx, h, fixture)
	require.ErrorIs(t, err, ErrTrimmedMeanwhile, "loaded %+v", st)
	st, err = Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, []Range{{40, 50}}, st.Cuts)
}

// TestMarkerCountFromAnyView (final review D, I1): the count of batches
// before a marker is the same whichever marker the deciding view began at:
// a stale view from before the first trim and a fresh one from after it
// write byte-identical bodies for the same in-start, so the second owner's
// conditional create finds an equal body. A view that began at a marker
// since deleted (a newer trim) decides nothing.
func TestMarkerCountFromAnyView(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 8, 8, 8, "out")
	stale, err := ListReleased(ctx, m, fixture, []string{"out"})
	require.NoError(t, err)
	deleteAll(t, m, trimTo(t, m, fixture, 3*batchLen, "out"))
	fresh, err := ListReleased(ctx, m, fixture, []string{"out"})
	require.NoError(t, err)
	require.Equal(t, uint64(3*batchLen), fresh.TrimStart)

	a, err := stale.Marker(ctx, m, fixture, 6)
	require.NoError(t, err)
	b, err := fresh.Marker(ctx, m, fixture, 3)
	require.NoError(t, err)
	require.EqualValues(t, 6, a.Batches)
	require.Equal(t, string(mustEncode(t, a)), string(mustEncode(t, b)), "byte-identical bodies")
	_, err = Trim(ctx, m, fixture, 6*batchLen, b, nil)
	require.NoError(t, err)
	_, err = Trim(ctx, m, fixture, 6*batchLen, a, nil)
	require.NoError(t, err, "the second owner finds the same body")

	// A view that began at the marker at 60, which a trim to 70 deleted
	// (its records not yet): the count's base is gone.
	at60, err := ListReleased(ctx, m, fixture, []string{"out"})
	require.NoError(t, err)
	require.Equal(t, uint64(6*batchLen), at60.TrimStart)
	for _, g := range trimTo(t, m, fixture, 7*batchLen, "out") {
		if strings.Contains(g.Key, "/"+trimDir) {
			require.NoError(t, m.Delete(ctx, g.Key))
		}
	}
	_, err = at60.Marker(ctx, m, fixture, 1)
	require.ErrorIs(t, err, ErrTrimmedMeanwhile)
}

// TestLoserLookupTrimmedMeanwhile (final review D, Minor 5): a commit marker
// of a batch with losers that a trim deleted between Load's listing and its
// read is reported as a trim meanwhile (loading again finds the newer
// view), not as corruption.
func TestLoserLookupTrimmedMeanwhile(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 8, 8, 8, "out")
	loser := Execution{Slot: 9, Attempt: 1, Seq: 99}
	require.NoError(t, PutPart(ctx, m, fixture, 5*batchLen, loser, "out", 0, []byte("lost")))
	h := &hookGet{Store: m, key: commitKey(fixture, 5*batchLen), before: func() {
		deleteAll(t, m, trimTo(t, m, fixture, 6*batchLen, "out"))
	}}
	_, err := Load(ctx, h, fixture)
	require.ErrorIs(t, err, ErrTrimmedMeanwhile)
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, uint64(6*batchLen), st.TrimStart)
}
