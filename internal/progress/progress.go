// Package progress turns the coordinator's view of a run into the progress
// numbers of its Run status. The operator writes them into status; the
// console computes the same numbers live.
package progress

import (
	"math"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
)

// Apply returns st with the progress numbers of cs, the coordinator's
// view of the run, per node it holds: ports (bytes released, sealed, trimmed),
// inputBytes (input position) and lagBytes (what the upstream port released
// beyond it) for a node with an input whose upstream port cs reports, and
// lastCheckpoint unless cs reports
// the zero time. Nodes cs does not hold keep their numbers. progressTime is
// set to now only when a number changed. Times are kept to the second, as
// they are stored. st is not modified.
func Apply(st v1alpha1.RunStatus, cs coordapi.RunStatus, now time.Time) v1alpha1.RunStatus {
	out := *st.DeepCopy()
	for i := range out.Nodes {
		ns := &out.Nodes[i]
		cn, ok := cs.Nodes[ns.ID]
		if !ok {
			continue
		}
		rn := ResolvedNode(out, ns.ID)
		if rn == nil {
			continue
		}
		var ports []v1alpha1.PortStatus
		for _, o := range rn.Outputs {
			for _, p := range cn.Ports {
				if p.Name == o.Name {
					ports = append(ports, v1alpha1.PortStatus{Name: p.Name, Bytes: clampInt64(p.Released), Sealed: p.Sealed,
						Trimmed: clampInt64(p.Trimmed)})
				}
			}
		}
		if len(ports) > 0 {
			ns.Ports = ports
		}
		// inputBytes and lagBytes change together, and only when the
		// coordinator reports the upstream port too: a lag left from an
		// older read next to a newer input position would be wrong.
		if in := rn.Input; in != nil {
			for _, p := range cs.Nodes[in.Node].Ports {
				if p.Name == in.Port {
					pos := clampInt64(cn.InputPosition)
					lag := clampInt64(p.Released - min(p.Released, cn.InputPosition))
					ns.InputBytes, ns.LagBytes = &pos, &lag
				}
			}
		}
		if !cn.LastCheckpoint.IsZero() {
			t := metav1.NewTime(cn.LastCheckpoint).Rfc3339Copy()
			ns.LastCheckpoint = &t
		}
		if p := cn.Parallel; p != nil && rn.Parallel != nil {
			parallelProgress(ns, p, out.Phase.Terminal())
		}
	}
	if !equality.Semantic.DeepEqual(st.Nodes, out.Nodes) {
		t := metav1.NewTime(now).Rfc3339Copy()
		out.ProgressTime = &t
	}
	return out
}

// parallelProgress puts the batch numbers of a parallel node into ns: the
// backlog, the batch counts, the exhausted batch or else the one with the
// most failures, and which live slots hold a batch (none once the run
// ended: its pods are gone). A node that failed keeps the batch it failed
// on, as the run's message states it, whatever later readings report (a
// draining replica may fail that batch once more before the last read).
func parallelProgress(ns *v1alpha1.NodeStatus, p *coord.ParallelStatus, ended bool) {
	backlog := clampInt64(p.Backlog)
	ns.BacklogBytes = &backlog
	ns.Batches = &v1alpha1.BatchCounts{Committed: p.Committed, Running: p.Running,
		OldestRunningSeconds: p.OldestRunningSeconds}
	w := p.Exhausted
	if w == nil {
		w = p.Worst
	}
	switch {
	case ns.Phase == v1alpha1.NodeFailed && ns.FailedBatch != nil:
	case w != nil:
		ns.FailedBatch = &v1alpha1.FailedBatch{InputOffset: clampInt64(w.InputOffset),
			Failures: int32(min(w.Failures, math.MaxInt32)), Message: w.Message}
	case ns.Phase != v1alpha1.NodeFailed:
		ns.FailedBatch = nil
	}
	for i := range ns.Slots {
		s := &ns.Slots[i]
		s.Busy = !ended && SlotLive(s) && slices.Contains(p.Busy, i)
	}
}

// ResolvedNode is node id as st resolved it; nil when st has no such node.
func ResolvedNode(st v1alpha1.RunStatus, id string) *v1alpha1.ResolvedNode {
	for i := range st.Resolved {
		if st.Resolved[i].ID == id {
			return &st.Resolved[i]
		}
	}
	return nil
}

// SlotLive reports whether the slot's newest attempt has a pod that has not
// been recorded as ended. It is the one rule both Busy here and the
// operator's slot handling use.
func SlotLive(s *v1alpha1.SlotStatus) bool {
	return s.Attempt > 0 && (s.LastFailure == nil || s.LastFailure.Attempt != s.Attempt)
}

// clampInt64 is v, or math.MaxInt64 when v is larger.
func clampInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
