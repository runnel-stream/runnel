package operator

import (
	"fmt"
	"math"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
)

// This file scales a parallel node (spec of node replicas, section 7) and
// fails it on a batch that failed too often (section 5). Both act only on
// a fresh reading: the coordinator's answer read in this pass. A reading
// that is missing, failed, or does not hold the node changes nothing; the
// numbers status keeps from earlier readings are never acted on.

// Event reasons of scaling.
const (
	// reasonScaled (Normal): a parallel node's desired replicas changed.
	reasonScaled = "Scaled"
	// reasonScaledDown (Normal): a surplus replica pod is deleted.
	reasonScaledDown = "ScaledDown"
)

// desiredReplicas is ceil(backlog/scaleAtBacklog) kept within 1..max.
func desiredReplicas(backlog, scaleAtBacklog int64, max int32) int32 {
	hi := int64(max)
	if hi < 1 {
		hi = 1
	}
	if backlog <= 0 || scaleAtBacklog <= 0 {
		return 1
	}
	n := (backlog-1)/scaleAtBacklog + 1 // no overflow, unlike backlog+at-1
	return int32(min(n, hi))
}

// parallelReading is the batch state of node in a fresh reading; nil when
// cv was not read, failed, or does not hold the node as parallel.
func parallelReading(cv coordView, node string) *coord.ParallelStatus {
	if !cv.read || cv.err != nil || !cv.found {
		return nil
	}
	return cv.status.Nodes[node].Parallel
}

// batchFailureMessage is the message a node and its run fail with when one
// of the node's batches failed too often.
func batchFailureMessage(node string, fb v1alpha1.FailedBatch) string {
	return fmt.Sprintf("node %s: the batch at input offset %d failed %d times: %s", node, fb.InputOffset, fb.Failures, fb.Message)
}

// failedOnBatch reports whether ns failed on a batch (failBatch): its
// message is then the run's message as it stands.
func failedOnBatch(ns v1alpha1.NodeStatus) bool {
	return ns.Phase == v1alpha1.NodeFailed && ns.FailedBatch != nil && ns.Message == batchFailureMessage(ns.ID, *ns.FailedBatch)
}

// failBatch fails ns when the fresh reading p names the exhausted batch,
// which the coordinator stopped leasing the node on at maxRestarts + 1
// failures, or else, from a coordinator that does not send it, shows a
// batch that failed more often than maxRestarts, whoever recorded the
// failures. It reports whether it did.
func failBatch(d *decision, ns *v1alpha1.NodeStatus, p *coord.ParallelStatus, rules nodeRules) bool {
	if p == nil || rules.cancel {
		return false
	}
	w := p.Exhausted
	if w == nil && p.Worst != nil && p.Worst.Failures > rules.maxRestarts {
		w = p.Worst
	}
	if w == nil {
		return false
	}
	fb := v1alpha1.FailedBatch{InputOffset: clampInt64(w.InputOffset), Failures: int32(min(w.Failures, math.MaxInt32)), Message: w.Message}
	ns.FailedBatch = &fb
	ns.Phase, ns.Message, ns.NextAttemptTime = v1alpha1.NodeFailed, batchFailureMessage(ns.ID, fb), nil
	d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed, ns.Message})
	return true
}

// scaleParallel keeps ns.Replicas within 1..maxReplicas and, from the
// fresh reading p, moves it toward the desired number: up at once, down
// only once the desired number has been lower since ScaleDownAfter, set
// scaleDownDelay after it first was. A cancelled run scales nothing.
func scaleParallel(d *decision, ns *v1alpha1.NodeStatus, par *v1alpha1.ResolvedParallel, p *coord.ParallelStatus, now time.Time, rules nodeRules) {
	hi := max(par.MaxReplicas, 1)
	cur := min(max(*ns.Replicas, 1), hi)
	if cur != *ns.Replicas {
		ns.Replicas = ptr(cur)
	}
	if rules.cancel {
		return
	}
	if p != nil {
		want := desiredReplicas(clampInt64(p.Backlog), par.ScaleAtBacklog, hi)
		set := func() {
			d.events = append(d.events, runEvent{corev1.EventTypeNormal, reasonScaled,
				fmt.Sprintf("node %q: %d replicas wanted, was %d (backlog %d bytes)", ns.ID, want, cur, p.Backlog)})
			ns.Replicas, ns.ScaleDownAfter = ptr(want), nil
		}
		switch {
		case want > cur:
			set()
		case want < cur:
			if ns.ScaleDownAfter == nil && rules.scaleDownDelay > 0 {
				ns.ScaleDownAfter = &metav1.Time{Time: ceilSecond(now.Add(rules.scaleDownDelay))}
			}
			if ns.ScaleDownAfter == nil || !now.Before(ns.ScaleDownAfter.Time) {
				set()
			}
		default:
			ns.ScaleDownAfter = nil
		}
	}
	if t := ns.ScaleDownAfter; t != nil && now.Before(t.Time) {
		// Past it, the next reading (at its own interval) scales down.
		d.requeueIn(t.Sub(now))
	}
}

// surplusReplicas are the pods to delete when more slots of ns are live
// than it wants. A slot counts as live here only while its pod runs and is
// not being deleted: a draining pod is already on its way out, a finished
// pod waits for its ending to be recorded, and a slot without a pod cannot
// be chosen. Victims: slots the reading p does not show busy, highest first,
// then the highest slots. Without a fresh reading nothing is deleted.
func surplusReplicas(ns *v1alpha1.NodeStatus, pods map[int][]attemptPod, p *coord.ParallelStatus) []*corev1.Pod {
	if p == nil {
		return nil
	}
	type candidate struct {
		slot int
		pod  *corev1.Pod
	}
	var cands []candidate
	live := 0
	for i := range ns.Slots {
		s := &ns.Slots[i]
		if !slotLive(s) {
			continue
		}
		var pod *corev1.Pod
		for _, ap := range pods[i] {
			if ap.attempt == int(s.Attempt) {
				pod = ap.pod
			}
		}
		if pod == nil || pod.DeletionTimestamp != nil || finished(pod) {
			continue
		}
		live++
		cands = append(cands, candidate{i, pod})
	}
	n := live - int(*ns.Replicas)
	if n <= 0 {
		return nil
	}
	slices.SortFunc(cands, func(a, b candidate) int {
		ab, bb := slices.Contains(p.Busy, a.slot), slices.Contains(p.Busy, b.slot)
		if ab != bb {
			if ab {
				return 1
			}
			return -1
		}
		return b.slot - a.slot
	})
	var out []*corev1.Pod
	for _, c := range cands[:min(n, len(cands))] {
		out = append(out, c.pod)
	}
	return out
}

// unscale gives the parallel nodes of d the replica counts of before, for
// a run that ends in this pass: nothing is scaled then.
func unscale(d *decision, before v1alpha1.RunStatus) {
	d.events = slices.DeleteFunc(d.events, func(ev runEvent) bool { return ev.reason == reasonScaled })
	for i := range d.status.Nodes {
		ns := &d.status.Nodes[i]
		if parallelOf(d.status, ns.ID) == nil {
			continue
		}
		if b := nodeOf(before, ns.ID); b != nil && b.Replicas != nil {
			ns.Replicas, ns.ScaleDownAfter = ptr(*b.Replicas), b.ScaleDownAfter.DeepCopy()
		}
	}
}
