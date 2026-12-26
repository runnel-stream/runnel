package coord

import (
	"sync"
	"time"
)

// trimGate decides whether this process may delete on rules that rely on
// every coordinator recording the attempts of checkpoint-mode nodes (old
// checkpoints, stream.CheckpointsToDelete): only once every member of the
// membership has announced the capability names.CapTrim without
// interruption for the settle period (Config.TrimSettle), measured from
// this process's own observations of the membership. An observation in
// which a member lacks the capability, or no member is known, restarts the
// period; a process that has just started begins with the period not yet
// served (its first observation starts it).
//
// Why a settle period. A coordinator of the previous version starts
// attempts without recording them. One that is shutting down deletes its
// Lease first and still answers HELLOs while it evicts its runs and shuts
// down, and a HELLO it accepted goes on for up to its store bound, writing
// an epoch marker at the end; the others drop it from their view within a
// Lease renewal. The settle period (DefaultTrimSettle) is therefore at
// least the sum of: the Lease duration, within which a member that stopped
// renewing is still in the view; the pod's termination grace
// (terminationGrace, 30 s in deploy/base/coordinator.yaml, which bounds
// the Lease deletion, the evictions and Server.Shutdown of
// cmd/runnel-coordinator); and the store bound of a HELLO (StoreBound).
//
// The janitor asks before a pass and again just before it queues a
// decision, and the queued job carries the gate as its guard, which the
// deleter asks immediately before each request (deleter.enqueueGuarded):
// a job decided before the gate closed and reached after is dropped.
//
// A view this process cannot refresh closes the gate. With --kube the
// coordinator command asks CanTrim through trimAllowed, which also requires
// the membership view to be fresh: its last successful list of the Leases
// less than one --lease-duration old (kube.LeaseMembers.Fresh). A view
// frozen by an API outage would otherwise stay "yes" for the whole outage
// and never show a coordinator of the previous version started meanwhile.
// Once the view is fresh again the settle period starts again. The gate
// asks only when something is about to be decided or deleted and when the
// members change, so a stale period can pass without a question; CanTrim
// therefore also answers no, once, when the view has become fresh again
// since its last answer (kube.LeaseMembers.Regained), and the period
// starts at the first answer after that.
//
// Stated limits:
//   - A coordinator of the previous version that starts (a rollback) and
//     serves a HELLO before this process's gate has seen its Lease. That
//     coordinator renews its Lease before it serves, so the window ends at
//     this process's next successful list of the membership (within one
//     --lease-renew while the API server answers it), or, when this
//     process cannot list, once its last successful list is one
//     --lease-duration old (the view is stale and the gate closes): at
//     most one --lease-duration after that coordinator's start. For
//     checkpoint cleanup, harm needs all of: the gate open (no
//     previous-version member for the whole settle period before); that
//     coordinator's HELLO starting a new attempt of a checkpoint-mode node
//     inside the window; and a cleanup pass of this process for that node
//     deciding, from a listing taken after that attempt listed its
//     checkpoints and before its epoch marker, more than 16 checkpoints
//     below a checkpoint of the node's previously newest attempt stored
//     meanwhile, and that job running inside the window. Every pass and
//     every queued request after the gate has closed decides or deletes
//     nothing for the settle period.
//   - For trimming (janitor.trimStream, trimParallel) the same window
//     matters more: a trim has no cushion (cleanup keeps 16 checkpoints
//     below the choice), and its irreversible step is the marker write. If
//     that coordinator answers a HELLO of a new, unrecorded attempt of a
//     checkpoint-mode node inside the window, a checkpoint of the older
//     attempt is stored after that HELLO listed, and this process decides
//     and writes a trim inside the window from a listing that shows the
//     checkpoint but not the attempt, the new attempt may resume its input
//     (a consumer) or start its epoch (a producer) below the trim marker.
//     Nothing is served from a gap: a coordinator of this version that
//     serves the node then refuses it for good (the HELLO's below-trim
//     check, or the contradicted marker, stream.ErrContradicted: lost); the
//     coordinator of the previous version knows no trim markers and cannot
//     open a trimmed stream at all (its index needs segments contiguous
//     from offset 0): it answers every HELLO of the run's nodes that touch
//     the stream with a retried store error. The marker write itself asks
//     the gate (Log.Trim's guard, after Trim's own listing), so a trim
//     decided before the window closed and written after is not written.
//     More generally, a rollback past this version leaves every live run
//     whose streams have been trimmed stuck on retried store errors under
//     the previous version, whatever --trim-interval says; runs without
//     trimConsumed are unaffected. What an operator does (the operations
//     guide, "Upgrades"): set --trim-interval=0 on every coordinator, then
//     let the runs with retention.trimConsumed finish or stop them, and
//     only then roll back. --trim-settle (Config.TrimSettle) below the
//     default narrows the second and third terms of the settle period, and
//     is safe only where no coordinator of the previous version can serve a
//     run.
//   - A coordinator of the previous version that can no longer renew its
//     Lease but keeps serving HELLOs (it keeps its last view of the
//     membership). The members whose views are fresh drop its Lease one
//     --lease-duration after its last renewal, and their gates open a
//     settle period later; from then on they do not see it, for as long as
//     it serves. Harm needs that process still able to authenticate pods
//     (it reads the Pod and the Run from the API server at every HELLO)
//     while unable to renew a Lease on the same API server; a HELLO it
//     serves starting a new, unrecorded attempt of a checkpoint-mode node,
//     at any time while it serves; and a cleanup or trim of another member
//     deciding from a listing taken inside that HELLO (after the attempt
//     listed its checkpoints, before its epoch marker; at most its store
//     bound), with the consequences the first two limits describe.
type trimGate struct {
	canTrim func() bool // nil: always open
	settle  time.Duration
	now     func() time.Time

	mu    sync.Mutex
	since time.Time // since when every observation said yes; zero: the last said no

	stop chan struct{}
	done chan struct{}
}

// newTrimGate returns the gate of canTrim (nil: always open), observed at
// once and, when changed is not nil, at every change it signals.
func newTrimGate(canTrim func() bool, changed func() <-chan struct{}, settle time.Duration, now func() time.Time) *trimGate {
	g := &trimGate{canTrim: canTrim, settle: settle, now: now, stop: make(chan struct{}), done: make(chan struct{})}
	if canTrim == nil {
		close(g.done)
		return g
	}
	if changed == nil {
		g.observe()
		close(g.done)
		return g
	}
	ch := changed() // before the observation, to lose no change
	g.observe()
	go g.watch(changed, ch)
	return g
}

func (g *trimGate) watch(changed func() <-chan struct{}, ch <-chan struct{}) {
	defer close(g.done)
	for {
		select {
		case <-g.stop:
			return
		case <-ch:
		}
		ch = changed()
		g.observe()
	}
}

// observe records one observation of the membership. The read of the
// view and the update are one step under the gate's lock: a "yes" read
// before a member without the capability appeared cannot land after the
// watcher's "no" and restart the period from that member's appearance.
func (g *trimGate) observe() {
	g.mu.Lock()
	defer g.mu.Unlock()
	ok := g.canTrim()
	switch {
	case !ok:
		g.since = time.Time{}
	case g.since.IsZero():
		g.since = g.now()
	}
}

// open reports whether the gate is open now, after observing once more.
func (g *trimGate) open() bool {
	if g.canTrim == nil {
		return true
	}
	g.observe()
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.since.IsZero() && g.now().Sub(g.since) >= g.settle
}

// minTrimSettle and terminationGrace are terms of DefaultTrimSettle.
const (
	minTrimSettle = 2 * time.Minute
	// terminationGrace is the coordinator pod's terminationGracePeriodSeconds
	// (deploy/base/coordinator.yaml): how long a terminating coordinator
	// may still serve after it deleted its Lease.
	terminationGrace = 30 * time.Second
	// settleLeaseDuration is kube.DefaultLeaseDuration, the Lease duration
	// withDefaults assumes (cmd/runnel-coordinator passes its own).
	settleLeaseDuration = 15 * time.Second
)

// DefaultTrimSettle is the settle period of the trim gate for a membership
// whose Leases last leaseDuration (a member that stopped renewing stays in
// the view that long) and a HELLO store bound of storeBound (a HELLO a
// leaving coordinator accepted may write its epoch marker that late): the
// larger of 2 minutes and leaseDuration + terminationGrace + storeBound.
func DefaultTrimSettle(leaseDuration, storeBound time.Duration) time.Duration {
	return max(minTrimSettle, leaseDuration+terminationGrace+storeBound)
}

// close stops watching the membership.
func (g *trimGate) close() {
	select {
	case <-g.stop:
	default:
		close(g.stop)
	}
	<-g.done
}
