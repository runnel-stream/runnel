// Package restart decides when a node that keeps failing must fail its run.
// It is pure logic, shared by the local test harness and the operator.
package restart

import "time"

// Tracker counts one node's consecutive counted failures without progress.
// It is not safe for concurrent use.
type Tracker struct {
	maxRestarts int
	consecutive int
	// progress is the highest progress seen at any counted failure: the
	// high-water mark progress is measured against.
	progress uint64
}

// NewTracker returns a Tracker that gives up once a node has failed more
// than maxRestarts times in a row without progress.
func NewTracker(maxRestarts int) *Tracker { return &Tracker{maxRestarts: maxRestarts} }

// Restore returns a Tracker in the state State reported, so that a tracker
// whose state was stored and read back behaves exactly like the original.
func Restore(maxRestarts, consecutive int, progress uint64) *Tracker {
	return &Tracker{maxRestarts: maxRestarts, consecutive: consecutive, progress: progress}
}

// State is the tracker's state for Restore: the consecutive count and the
// highest progress seen at a counted failure.
func (t *Tracker) State() (consecutive int, progress uint64) {
	return t.consecutive, t.progress
}

// Failed records a failure of one node. counted is false for kills from outside
// (eviction, deletion). progress is the node's measure of work done: the sum
// of the output it released, or, for a node no other node reads from (a
// sink), its input position. Returns true when the run must fail.
//
// An uncounted failure changes nothing. A counted failure sets the
// consecutive count to 1 when it is the first one or when progress exceeds
// the highest progress seen at any earlier counted failure (the high-water
// mark), and increments it otherwise. The mark only rises: a lower value (a
// stale or unknown reading, or the jitter of a node crashing at the same
// record) can never lower the baseline the next failure is compared with.
func (t *Tracker) Failed(counted bool, progress uint64) (giveUp bool) {
	if !counted {
		return false
	}
	if t.consecutive == 0 || progress > t.progress {
		t.consecutive = 1
	} else {
		t.consecutive++
	}
	t.progress = max(t.progress, progress)
	return t.consecutive > t.maxRestarts
}

// Consecutive is the number of counted failures since progress was last
// seen.
func (t *Tracker) Consecutive() int { return t.consecutive }

// Backoff is the delay before restarting a node after failures failures
// without progress: minDelay for the first (and for none), doubling with
// each further one, capped at maxDelay. A non-positive minDelay gives 0.
func Backoff(failures int, minDelay, maxDelay time.Duration) time.Duration {
	if minDelay <= 0 {
		return 0
	}
	d := minDelay
	for i := 1; i < failures && d < maxDelay; i++ {
		d *= 2
	}
	return min(d, maxDelay)
}
