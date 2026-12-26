package coord

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/segcache"
	"runnel.stream/runnel/internal/wire"
)

// pacedClock is a fake clock that the deleter's sleeps advance.
type pacedClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *pacedClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *pacedClock) sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return nil
}

// recordedDeletes is a Store that records the keys of each DeleteMany
// request.
type recordedDeletes struct {
	objstore.Store
	mu       sync.Mutex
	requests [][]string
}

func (r *recordedDeletes) DeleteMany(ctx context.Context, keys []string) error {
	r.mu.Lock()
	r.requests = append(r.requests, append([]string(nil), keys...))
	r.mu.Unlock()
	return r.Store.DeleteMany(ctx, keys)
}

func (r *recordedDeletes) sizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []int
	for _, q := range r.requests {
		out = append(out, len(q))
	}
	return out
}

// putObjects stores n one-byte objects under prefix and returns them.
func putObjects(t *testing.T, s objstore.Store, prefix string, n int) []objstore.ObjectInfo {
	t.Helper()
	var out []objstore.ObjectInfo
	for i := range n {
		k := fmt.Sprintf("%s%06d", prefix, i)
		data := []byte{byte(i)}
		require.NoError(t, s.PutIfAbsent(context.Background(), k, data, wire.CRC32C(data)))
		out = append(out, objstore.ObjectInfo{Key: k, Size: 1})
	}
	return out
}

// pacedDeleter returns a started deleter over s whose pace is measured on
// a fake clock.
func pacedDeleter(t *testing.T, s objstore.Store, m *Metrics, cache *segcache.Cache) (*deleter, *pacedClock) {
	t.Helper()
	clk := &pacedClock{t: time.Unix(1_000_000, 0)}
	d := newDeleter(s, m, cache, t.Logf)
	d.now, d.sleep = clk.now, clk.sleep
	d.start()
	t.Cleanup(d.stop)
	return d, clk
}

// TestDeleterPace: 1 000 single-key jobs take at least 9 s of the clock at
// 100 requests per second; one DeleteMany request carries up to 1 000
// keys; every deleted key is counted and forgotten by the cache; a full
// queue drops the job and counts it.
func TestDeleterPace(t *testing.T) {
	ctx := context.Background()
	m, collect := testMetrics(t)
	mem := objstore.NewMem()
	rec := &recordedDeletes{Store: mem}
	cache := segcache.New(1<<20, nil)
	d, clk := pacedDeleter(t, rec, m, cache)

	objs := putObjects(t, mem, "a/", 1000)
	for _, o := range objs {
		cache.Add(o.Key, []byte{1})
	}
	began := clk.now()
	for _, o := range objs {
		d.enqueue(reasonEpoch, []objstore.ObjectInfo{o})
	}
	require.NoError(t, d.flush(ctx))
	took := clk.now().Sub(began)
	require.GreaterOrEqual(t, took, 9*time.Second, "1000 requests at 100 per second")
	require.Less(t, took, 11*time.Second)
	require.Len(t, rec.sizes(), 1000, "one request per single-key job")
	require.Empty(t, mem.Keys("a/"))
	require.Zero(t, cache.Bytes(), "every deleted key is forgotten")
	rm := collect()
	n, _ := value(rm, metricDeletedObjects, attrReason, reasonEpoch)
	require.Equal(t, int64(1000), n)
	b, _ := value(rm, metricDeletedBytes, attrReason, reasonEpoch)
	require.Equal(t, int64(1000), b)

	// One job of 2 500 keys: three requests of at most 1 000.
	rec.mu.Lock()
	rec.requests = nil
	rec.mu.Unlock()
	objs = putObjects(t, mem, "b/", 2500)
	require.NoError(t, d.run(ctx, reasonRetention, objs))
	require.Equal(t, []int{1000, 1000, 500}, rec.sizes())
	require.Empty(t, mem.Keys("b/"))
	n, _ = value(collect(), metricDeletedObjects, attrReason, reasonRetention)
	require.Equal(t, int64(2500), n)

	// A full queue: the first job is taken and stalls in the store, the
	// next deleterQueue wait, and the rest are dropped and counted.
	release := mem.Stall(objstore.OpDeleteMany)
	objs = putObjects(t, mem, "c/", deleterQueue+4)
	calls := mem.Calls(objstore.OpDeleteMany)
	d.enqueue(reasonTrim, objs[:1])
	require.Eventually(t, func() bool { return mem.Calls(objstore.OpDeleteMany) == calls+1 }, waitFor, time.Millisecond)
	for _, o := range objs[1:] {
		d.enqueue(reasonTrim, []objstore.ObjectInfo{o})
	}
	dropped, _ := value(collect(), metricDeletionsDropped, attrReason, reasonTrim)
	require.Equal(t, int64(3), dropped)
	release()
	require.NoError(t, d.flush(ctx))
	require.Equal(t, []string{objs[len(objs)-3].Key, objs[len(objs)-2].Key, objs[len(objs)-1].Key}, mem.Keys("c/"),
		"only the dropped jobs' keys are left")
}

// The waited form returns the first error, with the keys after it left;
// enqueue's failures are only logged; neither stops the deleter.
func TestDeleterErrors(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMem()
	d, _ := pacedDeleter(t, mem, nil, nil)

	objs := putObjects(t, mem, "a/", 1500)
	mem.FailDeleteManyAfter(10, errors.New("cut short"))
	err := d.run(ctx, reasonLoser, objs)
	require.ErrorContains(t, err, "cut short")
	require.Len(t, mem.Keys("a/"), 1490, "the first request deleted 10 keys, the second was not made")

	mem.FailNext(objstore.OpDeleteMany, 1, errors.New("down"))
	d.enqueue(reasonEpoch, objs)
	require.NoError(t, d.flush(ctx))
	require.Len(t, mem.Keys("a/"), 1490, "a job stops at its first failed request (logged; the next pass derives its keys again)")
	d.enqueue(reasonEpoch, objs)
	require.NoError(t, d.flush(ctx))
	require.Empty(t, mem.Keys("a/"), "the deleter goes on")
}

// After stop, enqueue does nothing and the waited forms return at once.
func TestDeleterStopped(t *testing.T) {
	mem := objstore.NewMem()
	d := newDeleter(mem, nil, nil, t.Logf)
	d.start()
	d.stop()
	d.stop() // idempotent
	objs := putObjects(t, mem, "a/", 2)
	d.enqueue(reasonEpoch, objs)
	require.ErrorIs(t, d.run(context.Background(), reasonEpoch, objs), errDeleterStopped)
	require.ErrorIs(t, d.flush(context.Background()), errDeleterStopped)
	require.Len(t, mem.Keys("a/"), 2)
}

// TestDeleterHoldsEachKeyOnce (final review B, Minor 2): keys that a queued
// job holds are not queued again by another job of enqueueOnce, whoever
// queues it (a run evicted and loaded again has a new janitor, whose first
// pass lists the same keys): each object is deleted, and counted, once.
// Once the job is done, the keys may be queued again.
func TestDeleterHoldsEachKeyOnce(t *testing.T) {
	mem := objstore.NewMem()
	rec := &recordedDeletes{Store: mem}
	objs := putObjects(t, mem, "p/garbage/", 5)
	d := newDeleter(rec, nil, nil, t.Logf)
	gate := make(chan struct{})
	d.sleep = func(ctx context.Context, _ time.Duration) error {
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	d.now = func() time.Time { return time.Unix(0, 0) } // every request waits for gate
	d.start()
	t.Cleanup(d.stop)
	var ended [2]chan error
	for i := range ended {
		ended[i] = make(chan error, 1)
	}
	d.enqueueOnce(reasonTrim, objs[:3], nil, func(err error) { ended[0] <- err })
	d.enqueueOnce(reasonTrim, objs, nil, func(err error) { ended[1] <- err }) // a reloaded run's janitor
	close(gate)
	require.NoError(t, <-ended[0])
	require.NoError(t, <-ended[1])
	var keys []string
	rec.mu.Lock()
	for _, q := range rec.requests {
		keys = append(keys, q...)
	}
	rec.mu.Unlock()
	require.Len(t, keys, 5, "each key in one request only: %v", keys)

	d.enqueueOnce(reasonTrim, objs[:1], nil, nil)
	require.NoError(t, d.flush(context.Background()))
	require.Len(t, rec.sizes(), 3, "a key no job holds is queued again")
}
