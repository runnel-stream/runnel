package operator

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
)

// This file puts the coordinator's progress numbers into Run status,
// rationed so that thousands of runs do not load the API server: a run's
// progress is read at most once per ProgressInterval, and written only when
// it changed, as part of the supervision pass's one status write
// (supervisePass).

// The rationing of progress reads.
const (
	progressBase    = 5 * time.Second
	progressStep    = time.Second
	progressPerStep = 200 // running runs per progressStep
	progressMax     = time.Minute
	// countEvery is how often the Running runs are recounted.
	countEvery = 10 * time.Second
)

// ProgressInterval is how often the progress of each Running run is read
// when runningRuns runs are Running: 5 s plus 1 s per 200 runs, at most 60 s.
func ProgressInterval(runningRuns int) time.Duration {
	d := progressBase + time.Duration(max(runningRuns, 0)/progressPerStep)*progressStep
	return min(d, progressMax)
}

// progressDueAt is when the progress of a run with status st is next read:
// an interval after the newest of its start, its last progress write and
// lastRead (this operator's last read, written or not).
func progressDueAt(st v1alpha1.RunStatus, lastRead time.Time, interval time.Duration) time.Time {
	base := lastRead
	for _, t := range []*metav1.Time{st.StartTime, st.ProgressTime} {
		if t != nil && t.After(base) {
			base = t.Time
		}
	}
	return base.Add(interval)
}

// progressMemo remembers when this operator last read each run's progress,
// whether the read changed anything or not: a read that changes nothing
// writes nothing, so status alone cannot ration it. A run is known by name
// and UID, so a new run under an old name starts afresh.
type progressMemo struct {
	mu sync.Mutex
	m  map[types.NamespacedName]progressRead
}

type progressRead struct {
	uid   types.UID
	at    time.Time
	final bool // the final progress of the terminal run is settled
	// givenUp is when its release without a final read was first tried.
	givenUp time.Time
}

// last is when the run was last read; zero when it was not.
func (m *progressMemo) last(key types.NamespacedName, uid types.UID) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.m[key]; ok && r.uid == uid {
		return r.at
	}
	return time.Time{}
}

func (m *progressMemo) mark(key types.NamespacedName, uid types.UID, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil {
		m.m = map[types.NamespacedName]progressRead{}
	}
	r := m.m[key]
	if r.uid != uid {
		r = progressRead{uid: uid}
	}
	r.at = at
	m.m[key] = r
}

// final reports whether the run's final progress is settled (stored, or
// given up on).
func (m *progressMemo) final(key types.NamespacedName, uid types.UID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.m[key]
	return ok && r.uid == uid && r.final
}

func (m *progressMemo) markFinal(key types.NamespacedName, uid types.UID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil {
		m.m = map[types.NamespacedName]progressRead{}
	}
	r := m.m[key]
	if r.uid != uid {
		r = progressRead{uid: uid}
	}
	r.final = true
	m.m[key] = r
}

// givenUp is when the run's release without a final read was first tried;
// zero when it was not.
func (m *progressMemo) givenUp(key types.NamespacedName, uid types.UID) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.m[key]; ok && r.uid == uid {
		return r.givenUp
	}
	return time.Time{}
}

func (m *progressMemo) markGivenUp(key types.NamespacedName, uid types.UID, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.m == nil {
		m.m = map[types.NamespacedName]progressRead{}
	}
	r := m.m[key]
	if r.uid != uid {
		r = progressRead{uid: uid}
	}
	r.givenUp = at
	m.m[key] = r
}

// forget drops a run that is gone, or released.
func (m *progressMemo) forget(key types.NamespacedName) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.m, key)
}

// runningCounter is a manager Runnable that recounts the Running runs from
// the cache every countEvery; ProgressInterval is computed from its count.
// With metrics, the same reading feeds the operator's gauges (readRuns).
type runningCounter struct {
	reader  client.Reader
	metrics *Metrics
	// every is how often it recounts; zero is countEvery.
	every time.Duration
	n     atomic.Int64
}

// Start recounts until ctx ends. A failed count keeps the previous one.
func (c *runningCounter) Start(ctx context.Context) error {
	every := c.every
	if every <= 0 {
		every = countEvery
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if err := c.recount(ctx); err != nil {
			log.FromContext(ctx).V(1).Info("counting running runs failed", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// recount reads the runs once and publishes the reading.
func (c *runningCounter) recount(ctx context.Context) error {
	v, err := readRuns(ctx, c.reader, c.metrics != nil)
	if err != nil {
		return err
	}
	c.n.Store(int64(v.running))
	c.metrics.publish(&v)
	return nil
}

// Load is the latest count; 0 before the first.
func (c *runningCounter) Load() int {
	if c == nil {
		return 0
	}
	return int(c.n.Load())
}

// countRunning counts the Running runs r lists.
func countRunning(ctx context.Context, r client.Reader, opts ...client.ListOption) (int, error) {
	v, err := readRuns(ctx, r, false, opts...)
	return v.running, err
}
