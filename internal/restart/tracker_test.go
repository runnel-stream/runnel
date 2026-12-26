package restart

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGiveUpAfterMaxConsecutive(t *testing.T) {
	tr := NewTracker(3)
	for i := 1; i <= 3; i++ {
		require.False(t, tr.Failed(true, 0), "failure %d", i)
		require.Equal(t, i, tr.Consecutive())
	}
	require.True(t, tr.Failed(true, 0))
	require.Equal(t, 4, tr.Consecutive())
}

func TestProgressResets(t *testing.T) {
	tr := NewTracker(3)
	for range 3 {
		require.False(t, tr.Failed(true, 0))
	}
	require.False(t, tr.Failed(true, 500))
	require.Equal(t, 1, tr.Consecutive())
}

func TestUncountedIgnored(t *testing.T) {
	tr := NewTracker(3)
	for range 100 {
		require.False(t, tr.Failed(false, 0))
	}
	require.Equal(t, 0, tr.Consecutive())
}

func TestFirstCountedFailureAtZero(t *testing.T) {
	tr := NewTracker(3)
	require.False(t, tr.Failed(true, 0))
	require.Equal(t, 1, tr.Consecutive())
}

func TestEqualProgressIncrements(t *testing.T) {
	tr := NewTracker(3)
	require.False(t, tr.Failed(true, 100))
	require.False(t, tr.Failed(true, 100))
	require.Equal(t, 2, tr.Consecutive())
}

func TestUncountedNeitherResetsNorAdvances(t *testing.T) {
	tr := NewTracker(3)
	require.False(t, tr.Failed(true, 100))
	// An uncounted failure with more progress must not become the baseline:
	// the next counted failure at 200 still shows progress over 100.
	require.False(t, tr.Failed(false, 200))
	require.Equal(t, 1, tr.Consecutive())
	require.False(t, tr.Failed(true, 100))
	require.Equal(t, 2, tr.Consecutive())
	require.False(t, tr.Failed(false, 0))
	require.Equal(t, 2, tr.Consecutive())
	require.False(t, tr.Failed(true, 200))
	require.Equal(t, 1, tr.Consecutive())
}

func TestZeroMaxGivesUpOnFirstCounted(t *testing.T) {
	tr := NewTracker(0)
	require.False(t, tr.Failed(false, 0))
	require.True(t, tr.Failed(true, 0))
}

func TestRestoreGivesUpLikeUnrestored(t *testing.T) {
	live := NewTracker(3)
	require.False(t, live.Failed(true, 100))
	require.False(t, live.Failed(true, 100))

	restored := Restore(3, 2, 100)
	c, p := restored.State()
	require.Equal(t, 2, c)
	require.Equal(t, uint64(100), p)
	lc, lp := live.State()
	require.Equal(t, lc, c)
	require.Equal(t, lp, p)

	for range 2 {
		want := live.Failed(true, 100)
		require.Equal(t, want, restored.Failed(true, 100))
		require.Equal(t, live.Consecutive(), restored.Consecutive())
	}
	require.True(t, restored.Failed(true, 100))
	require.Equal(t, 5, restored.Consecutive())
}

func TestRestoreProgressResets(t *testing.T) {
	tr := Restore(3, 3, 100)
	require.False(t, tr.Failed(true, 101))
	c, p := tr.State()
	require.Equal(t, 1, c)
	require.Equal(t, uint64(101), p)
}

func TestBackoff(t *testing.T) {
	want := []time.Duration{1, 2, 4, 8, 16, 32, 64, 120, 120}
	for i, w := range want {
		require.Equal(t, w*time.Second, Backoff(i+1, time.Second, 2*time.Minute), "failures %d", i+1)
	}
	require.Equal(t, time.Second, Backoff(0, time.Second, 2*time.Minute))
	require.Equal(t, time.Second, Backoff(-1, time.Second, 2*time.Minute))
	require.Equal(t, 2*time.Minute, Backoff(1<<30, time.Second, 2*time.Minute), "no overflow")
	require.Equal(t, 2*time.Second, Backoff(10, 100*time.Millisecond, 2*time.Second))
}

func TestBackoffNonPositiveMin(t *testing.T) {
	require.Equal(t, time.Duration(0), Backoff(5, 0, time.Minute))
	require.Equal(t, time.Duration(0), Backoff(5, -time.Second, time.Minute))
}

const mib = 1 << 20

// TestHighWaterMarkJitterGivesUp: a node crashing at the same place, whose
// measured progress jitters around it, gives up: only a value above the
// highest seen so far is progress.
func TestHighWaterMarkJitterGivesUp(t *testing.T) {
	tr := NewTracker(2)
	positions := []float64{10.3, 10.7, 10.2, 10.5}
	for i, p := range positions[:3] {
		require.False(t, tr.Failed(true, uint64(p*mib)), "failure %d", i+1)
	}
	require.True(t, tr.Failed(true, uint64(positions[3]*mib)))
}

// TestHighWaterMarkGrowingNeverGivesUp: progress beyond every earlier value
// resets the count however often the node fails.
func TestHighWaterMarkGrowingNeverGivesUp(t *testing.T) {
	tr := NewTracker(2)
	for i := range 5 {
		require.False(t, tr.Failed(true, uint64(i*10*mib)), "failure %d", i+1)
		require.Equal(t, 1, tr.Consecutive())
	}
}

// TestLowerValueNeverLowersBaseline: a lower (stale or unknown) value
// counts as no progress and keeps the baseline, so the value seen before it
// is still no progress afterwards.
func TestLowerValueNeverLowersBaseline(t *testing.T) {
	tr := NewTracker(3)
	require.False(t, tr.Failed(true, 100))
	require.False(t, tr.Failed(true, 0))
	_, p := tr.State()
	require.Equal(t, uint64(100), p)
	require.False(t, tr.Failed(true, 100))
	require.Equal(t, 3, tr.Consecutive())
}
