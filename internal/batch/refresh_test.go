package batch

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
)

const batchLen = 10

// fill writes batches [from, to) of batchLen bytes to s as a node's run
// does: each is cut and gets one part per port from execution s<i%3>; those
// below committed are committed by it, those below released are released
// on every port, in order. The others stay open, with that execution's
// parts.
func fill(t *testing.T, s objstore.Store, k Key, from, to, committed, released int, ports ...string) {
	t.Helper()
	ctx := context.Background()
	outs := map[string]*Output{}
	for _, port := range ports {
		o, err := OpenOutput(ctx, s, k, port, nil)
		require.NoError(t, err)
		outs[port] = o
	}
	for i := from; i < to; i++ {
		start := uint64(i * batchLen)
		_, err := Cut(ctx, s, k, Range{Start: start, End: start + batchLen})
		require.NoError(t, err)
		e := Execution{Slot: i % 3, Attempt: 1, Seq: uint64(i)}
		c := Commit{Execution: e, Ports: map[string]PortOutput{}}
		for _, port := range ports {
			require.NoError(t, PutPart(ctx, s, k, start, e, port, 0, []byte("p"+port)))
			c.Ports[port] = output("p" + port)
		}
		if i >= committed {
			continue
		}
		_, won, err := CommitBatch(ctx, s, k, start, c)
		require.NoError(t, err)
		require.True(t, won)
		if i >= released {
			continue
		}
		for _, port := range ports {
			require.NoError(t, outs[port].Release(ctx, start, e, c.Ports[port]))
		}
	}
}

// TestLoadByPages: a load that gets its keys seven at a time finds what a
// load in one page finds, and the store shows the paging.
func TestLoadByPages(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 500, 490, 480, "out", "err")
	require.NoError(t, RecordFailure(ctx, m, fixture, 4950, Failure{Execution: Execution{Slot: 2, Attempt: 3}, ExitCode: 1}))

	m.SetPageSize(1 << 20)
	whole, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Len(t, whole.Cuts, 500)
	require.Len(t, whole.Committed, 490)
	require.Len(t, whole.Started, 10)

	m.SetPageSize(7)
	before := m.Calls(objstore.OpList)
	paged, err := Load(ctx, objstore.Bounded(m, time.Minute), fixture)
	require.NoError(t, err)
	require.Equal(t, whole, paged)
	// Under Bounded every page is a listing of its own: the node's keys
	// (500 cuts, 490 commits, 1000 parts, 960 release records, a failure)
	// came seven at a time.
	require.GreaterOrEqual(t, m.Calls(objstore.OpList)-before, (500+490+1000+960+1)/7)
}

// TestLoadKeepsNoPartsOfReleasedBatches: Load holds the executions of one
// batch's parts at a time while it lists; a committed batch whose parts are
// the winner's leaves nothing behind.
func TestLoadKeepsNoPartsOfReleasedBatches(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	m.SetPageSize(5)
	fill(t, m, fixture, 0, 300, 300, 300, "out", "err")
	// Loser parts on batch 10: the one committed batch that is kept.
	require.NoError(t, PutPart(ctx, m, fixture, 100, Execution{Slot: 7, Attempt: 1}, "out", 0, []byte("l")))

	var sc scan
	st, err := loadState(ctx, m, fixture, &sc)
	require.NoError(t, err)
	require.Equal(t, map[uint64][]Execution{100: {{Slot: 7, Attempt: 1}}}, st.Losers)
	require.Empty(t, st.Started)
	require.LessOrEqual(t, sc.peak, 2, "executions held at once while listing")
}

// TestRefreshSeesAnotherOwnersWork: after a load, another writer cuts,
// commits and releases 20 batches and stores 2 failures; Refresh reports a
// change and the state equals a fresh load.
func TestRefreshSeesAnotherOwnersWork(t *testing.T) {
	eachStore(t, func(t *testing.T, s objstore.Store) {
		ctx := context.Background()
		fill(t, s, fixture, 0, 30, 25, 20, "out", "err")
		st, err := Load(ctx, s, fixture)
		require.NoError(t, err)

		changed, err := Refresh(ctx, s, fixture, st)
		require.NoError(t, err)
		require.False(t, changed, "nothing new")

		// The other owner commits and releases what was open, then cuts,
		// commits and releases 20 more batches and leaves two open, one
		// failed twice.
		ex := func(i int) (uint64, Execution) {
			return uint64(i * batchLen), Execution{Slot: i % 3, Attempt: 1, Seq: uint64(i)}
		}
		for i := 25; i < 30; i++ {
			start, e := ex(i)
			_, won, err := CommitBatch(ctx, s, fixture, start, Commit{Execution: e, Ports: map[string]PortOutput{"out": output("pout"), "err": output("perr")}})
			require.NoError(t, err)
			require.True(t, won)
		}
		for _, port := range []string{"out", "err"} {
			o, err := OpenOutput(ctx, s, fixture, port, nil)
			require.NoError(t, err)
			for i := 20; i < 30; i++ {
				start, e := ex(i)
				require.NoError(t, o.Release(ctx, start, e, output("p"+port)))
			}
		}
		fill(t, s, fixture, 30, 52, 50, 50, "out", "err")
		for _, e := range []Execution{{Slot: 1, Attempt: 2}, {Slot: 0, Attempt: 4}} {
			require.NoError(t, RecordFailure(ctx, s, fixture, 510, Failure{Execution: e, ExitCode: 3}))
		}

		changed, err = Refresh(ctx, s, fixture, st)
		require.NoError(t, err)
		require.True(t, changed)
		fresh, err := Load(ctx, s, fixture)
		require.NoError(t, err)
		require.Equal(t, fresh, st)
		require.Len(t, st.Cuts, 52)
		require.Len(t, st.Committed, 50)
		require.Len(t, st.Failures[510], 2)

		changed, err = Refresh(ctx, s, fixture, st)
		require.NoError(t, err)
		require.False(t, changed)
		require.Equal(t, fresh, st)
	})
}

// TestRefreshRejectsAGap: a cut that does not continue the chain is an
// error, and the state is left as it was.
func TestRefreshRejectsAGap(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 3, 3, 3, "out")
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	want, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	_, err = Cut(ctx, m, fixture, Range{Start: 40, End: 50})
	require.NoError(t, err)
	_, err = Refresh(ctx, m, fixture, st)
	require.Error(t, err)
	require.Equal(t, want, st)
}

// pages counts the pages a store hands on, by listing prefix.
type pages struct {
	objstore.Store
	mu sync.Mutex
	n  map[string]int // pages by prefix, from 0 for every prefix listed
}

func (p *pages) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	p.mu.Lock()
	p.n[prefix] += 0
	p.mu.Unlock()
	return p.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		p.mu.Lock()
		p.n[prefix]++
		p.mu.Unlock()
		return fn(page)
	})
}

func (p *pages) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := p.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	return out, err
}

// TestRefreshCostIsBounded: with 10 000 batches released, a Refresh that
// finds nothing lists at most 3 pages of each kind of record.
func TestRefreshCostIsBounded(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 10_000, 10_000, 10_000, "out")
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)

	p := &pages{Store: m, n: map[string]int{}}
	changed, err := Refresh(ctx, p, fixture, st)
	require.NoError(t, err)
	require.False(t, changed)
	require.NotEmpty(t, p.n, "nothing listed")
	for prefix, n := range p.n {
		require.LessOrEqual(t, n, 3, prefix)
		require.False(t, strings.HasSuffix(prefix, "/batches/") || strings.HasSuffix(prefix, "/ports/"),
			"Refresh lists the whole of %s", prefix)
	}
}

// meddler runs write once, right before the listing number at (from 1) of
// those made through it: another owner working while Refresh or Load
// lists. With pageSize set it lists through Mem pages of that size and
// counts pages instead, as Load makes a single listing.
type meddler struct {
	objstore.Store
	mu    sync.Mutex
	at, n int
	write func()
}

func (m *meddler) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	m.mu.Lock()
	m.n++
	run := m.n == m.at && m.write != nil
	m.mu.Unlock()
	if run {
		m.write()
	}
	return m.Store.ListPages(ctx, prefix, after, fn)
}

func (m *meddler) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	var out []objstore.ObjectInfo
	err := m.ListPages(ctx, prefix, "", func(page []objstore.ObjectInfo) error {
		out = append(out, page...)
		return nil
	})
	return out, err
}

// TestRefreshWhileAnotherOwnerWrites: another owner cuts a batch and writes
// records of it while Refresh lists, between any two of its listings.
// Refresh succeeds (what it missed is not corruption), and the next Refresh
// sees the batch.
func TestRefreshWhileAnotherOwnerWrites(t *testing.T) {
	e := Execution{Slot: 2, Attempt: 1, Seq: 9}
	for name, records := range map[string]func(t *testing.T, s objstore.Store, start uint64){
		"part": func(t *testing.T, s objstore.Store, start uint64) {
			require.NoError(t, PutPart(context.Background(), s, fixture, start, e, "out", 0, []byte("x")))
		},
		"commit and failure": func(t *testing.T, s objstore.Store, start uint64) {
			ctx := context.Background()
			require.NoError(t, RecordFailure(ctx, s, fixture, start, Failure{Execution: Execution{Slot: 1, Attempt: 1}, ExitCode: 2}))
			_, _, err := CommitBatch(ctx, s, fixture, start, Commit{Execution: e})
			require.NoError(t, err)
		},
	} {
		for at := 2; at <= 4; at++ {
			t.Run(fmt.Sprintf("%s before listing %d", name, at), func(t *testing.T) {
				ctx := context.Background()
				m := objstore.NewMem()
				fill(t, m, fixture, 0, 5, 5, 5, "out")
				st, err := Load(ctx, m, fixture)
				require.NoError(t, err)
				w := &meddler{Store: m, at: at, write: func() {
					_, err := Cut(ctx, m, fixture, Range{Start: 50, End: 60})
					require.NoError(t, err)
					records(t, m, 50)
				}}
				_, err = Refresh(ctx, w, fixture, st)
				require.NoError(t, err, "a record of a batch cut meanwhile is not corruption")
				_, err = Refresh(ctx, m, fixture, st)
				require.NoError(t, err)
				fresh, err := Load(ctx, m, fixture)
				require.NoError(t, err)
				require.Equal(t, fresh, st)
				require.Equal(t, Range{Start: 50, End: 60}, st.Cuts[len(st.Cuts)-1])
			})
		}
	}
}

// pageHook runs write once, after the first page whose last key is beyond
// the cuts: Load's one listing has passed cut/ when the batch is cut.
type pageHook struct {
	objstore.Store
	once  sync.Once
	write func()
}

func (p *pageHook) ListPages(ctx context.Context, prefix, after string, fn func([]objstore.ObjectInfo) error) error {
	return p.Store.ListPages(ctx, prefix, after, func(page []objstore.ObjectInfo) error {
		err := fn(page)
		if last := page[len(page)-1].Key; strings.Contains(last, "/batches/out/") {
			p.once.Do(p.write)
		}
		return err
	})
}

// TestLoadWhileAnotherOwnerWrites: a batch is cut and gets a failure record
// and a part after Load's listing passed the cuts. Load succeeds without
// it, and a Refresh then finds it.
func TestLoadWhileAnotherOwnerWrites(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 5, 4, 4, "out")
	m.SetPageSize(1)
	h := &pageHook{Store: m, write: func() {
		_, err := Cut(ctx, m, fixture, Range{Start: 50, End: 60})
		require.NoError(t, err)
		require.NoError(t, RecordFailure(ctx, m, fixture, 50, Failure{Execution: Execution{Slot: 1, Attempt: 1}}))
		require.NoError(t, PutPart(ctx, m, fixture, 50, Execution{Slot: 2, Attempt: 1}, "out", 0, []byte("x")))
	}}
	st, err := Load(ctx, h, fixture)
	require.NoError(t, err, "a record of a batch cut meanwhile is not corruption")
	require.Len(t, st.Cuts, 5)
	changed, err := Refresh(ctx, m, fixture, st)
	require.NoError(t, err)
	require.True(t, changed)
	fresh, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, fresh, st)
}

// TestRetainBoundsRefresh: a state reduced to what its holder knows (the
// newest released batch and none open) after 2 000 batches refreshes with at
// most 3 pages per kind of record, holds only those batches, and still
// learns another owner's new batches.
func TestRetainBoundsRefresh(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	m.SetPageSize(10)
	fill(t, m, fixture, 0, 2000, 2000, 2000, "out")
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	last := st.Cuts[len(st.Cuts)-1]
	st.Retain(last.Start, []Range{last}, map[uint64]bool{last.Start: true})
	require.Equal(t, []Range{last}, st.Cuts)
	require.Len(t, st.Committed, 1)

	fill(t, m, fixture, 2000, 2003, 2002, 2001, "out")
	p := &pages{Store: m, n: map[string]int{}}
	changed, err := Refresh(ctx, p, fixture, st)
	require.NoError(t, err)
	require.True(t, changed)
	for prefix, n := range p.n {
		require.LessOrEqual(t, n, 3, prefix)
	}
	require.Len(t, st.Cuts, 4)
	require.Len(t, st.Committed, 3)
	require.Equal(t, map[uint64][]Execution{20020: {{Slot: 2002 % 3, Attempt: 1, Seq: 2002}}}, st.Started)
}

// TestRetainForgetsFailedExecutions: the executions with a failure record
// are complete after a load, also those of released batches; Retain forgets
// those of batches before its first, as it does Failures (their holder
// keeps what it still needs); Refresh adds a new one.
func TestRetainForgetsFailedExecutions(t *testing.T) {
	ctx := context.Background()
	m := objstore.NewMem()
	fill(t, m, fixture, 0, 10, 8, 8, "out")
	old, open := Execution{Slot: 1, Attempt: 3, Seq: 7}, Execution{Slot: 2, Attempt: 1, Seq: 9}
	require.NoError(t, RecordFailure(ctx, m, fixture, 2*batchLen, Failure{Execution: old, ExitCode: 1, Pod: true}))
	st, err := Load(ctx, m, fixture)
	require.NoError(t, err)
	require.Equal(t, map[Execution]uint64{old: 2 * batchLen}, st.FailedExecs)

	last := st.Cuts[7]
	st.Retain(last.Start, []Range{last, st.Cuts[8], st.Cuts[9]}, map[uint64]bool{last.Start: true})
	require.Empty(t, st.Failures)
	require.Empty(t, st.FailedExecs, "Retain keeps no record of a batch before its first")

	require.NoError(t, RecordFailure(ctx, m, fixture, 9*batchLen, Failure{Execution: open, ExitCode: 2}))
	changed, err := Refresh(ctx, m, fixture, st)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, map[Execution]uint64{open: 9 * batchLen}, st.FailedExecs)
}
