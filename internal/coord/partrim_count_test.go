package coord

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/batch"
	"runnel.stream/runnel/internal/restart"
	"runnel.stream/runnel/internal/stream"
)

// parCommitted is the parallel node's committed count as status reports
// it (Run.status's batches.committed; the operator's progress signal).
func (e *testEnv) parCommitted() uint64 {
	e.t.Helper()
	return uint64(e.parStatus().Parallel.Committed)
}

// parMarkerBatches is the count of batches below the trim marker at in, as
// its body records it.
func (e *testEnv) parMarkerBatches(in uint64) uint64 {
	e.t.Helper()
	got, rec, ok, err := batch.ReadTrim(context.Background(), e.mem, e.parKey())
	require.NoError(e.t, err)
	require.True(e.t, ok)
	require.Equal(e.t, in, got, "the highest marker")
	return rec.Batches
}

// TestCommittedCountSurvivesTrimAndReload (review D, I1): the committed
// count of a trimmed parallel node is the same after a reload (a
// coordinator restart) as before: the marker carries the batches below it.
// The operator's restart tracker, fed the count as progress, therefore
// resets at the next commit after the reload, as it did before.
func TestCommittedCountSurvivesTrimAndReload(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(6*1024, 10)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 4 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "four batches released")
	consumeTo(e, consumerHello(t, e, "sink", 1), "sink", 1, 3*1024)
	e.trimPass()
	require.Equal(t, uint64(3*1024), e.parTrimStart())
	require.EqualValues(t, 3, e.parMarkerBatches(3*1024), "three batches lie below the marker")
	before := e.parCommitted()
	require.EqualValues(t, 4, before)

	tracker := restart.NewTracker(3)
	tracker.Failed(true, before) // a failure counted with the count before the reload
	r.close()
	e.restart()
	r = dialReplica(t, e, 0, 2) // loads the node
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "loaded")
	require.Equal(t, before, e.parCommitted(), "the count after the reload")

	r.run(r.take())
	e.eventually(func() bool { return e.parCommitted() == before+1 }, "one more batch committed")
	tracker.Failed(true, e.parCommitted())
	require.Equal(t, 1, tracker.Consecutive(), "progress after the reload resets the node's failures")
}

// TestCommittedCountAcrossTwoTrims: two successive trims, each counting from
// the one before; the count survives a reload after the second.
func TestCommittedCountAcrossTwoTrims(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	e := parTrimEnv(t, nodes)
	data := payload(8*1024, 11)
	checkpointSource(t, e, data)
	r := dialReplica(t, e, 0, 1)
	for range 4 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 4*1024 }, "four batches released")
	sink := consumerHello(t, e, "sink", 1)
	consumeTo(e, sink, "sink", 1, 2*1024)
	e.trimPass()
	require.Equal(t, uint64(2*1024), e.parTrimStart())
	require.EqualValues(t, 2, e.parMarkerBatches(2*1024))

	for range 2 {
		r.run(r.take())
	}
	e.eventually(func() bool { return e.parStatus().InputPosition == 6*1024 }, "six batches released")
	consumeTo(e, sink, "sink", 2, 5*1024)
	e.trimPass()
	require.Equal(t, uint64(5*1024), e.parTrimStart())
	require.EqualValues(t, 5, e.parMarkerBatches(5*1024), "the first marker's two and the three after it")
	require.Equal(t, []string{"batches/trim/00000000000000005120"}, e.parMarkers(), "the first marker is deleted")
	before := e.parCommitted()
	require.EqualValues(t, 6, before)

	r.close()
	e.restart()
	_ = dialReplica(t, e, 0, 2)
	e.eventually(func() bool { return e.parStatus().InputPosition == 6*1024 }, "loaded")
	require.Equal(t, before, e.parCommitted())
}

// TestCommittedCountTwoOwners: two coordinators that both hold par trim it at
// once; both compute the same body (the count included), so the store holds
// one marker; the stale owner, which never saw the batches below it, counts
// them once it adopts the marker; and a reload counts them too.
func TestCommittedCountTwoOwners(t *testing.T) {
	nodes := parTrimNodes(stream.ModeCheckpoint)
	a := parTrimEnv(t, nodes, func(c *Config) { c.BatchRefresh = time.Hour })
	data := payload(6*1024, 12)
	checkpointSource(t, a, data)
	r0 := dialReplica(t, a, 0, 1)
	b := a.second()
	_ = dialReplica(t, b, 1, 1) // B loads par before anything is cut
	for range 4 {
		r0.run(r0.take())
	}
	a.eventually(func() bool { return a.parStatus().InputPosition == 4*1024 }, "A released four batches")
	consumeTo(a, consumerHello(t, a, "sink", 1), "sink", 1, 3*1024)

	var wg sync.WaitGroup
	for _, e := range []*testEnv{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := e.srv.lookupRun(testNS, testRun)
			r.janitor.trimPass()
			require.NoError(t, e.srv.deleter.flush(context.Background()))
		}()
	}
	wg.Wait()
	b.trimPass()
	require.Equal(t, []string{"batches/trim/00000000000000003072"}, a.parMarkers())
	require.EqualValues(t, 3, a.parMarkerBatches(3*1024))
	require.EqualValues(t, 4, a.parCommitted())
	b.eventually(func() bool { return b.parStatus().InputPosition >= 3*1024 }, "B's view begins at the marker")
	b.eventually(func() bool { return b.parCommitted() == 4 }, "B counts the three batches below the marker and the one after it")

	r0.close()
	a.restart()
	_ = dialReplica(t, a, 0, 2)
	a.eventually(func() bool { return a.parStatus().InputPosition == 4*1024 }, "A loaded again")
	require.EqualValues(t, 4, a.parCommitted())
}
