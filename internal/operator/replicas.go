package operator

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/progress"
	"runnel.stream/runnel/internal/restart"
)

// This file supervises a parallel node (spec of node replicas, sections 5,
// 7 and 8). The node runs as replica pods in numbered slots; each slot has
// its own attempt numbers, kept in NodeStatus.Slots, indexed by slot. The
// rules of supervise.go apply per slot: a slot's attempt is recorded in
// status before its pod is created, by the pass whose status write records
// it; a recorded attempt without a pod and without a recorded ending is
// gone; a pod of a newer attempt than recorded makes the slot jump to it.
// Attempt numbers of different slots are never compared.
//
// NodeStatus.Replicas is how many slots should have a live pod; a slot's
// pod is live from the pass that records its attempt until the pass that
// records how it ended (SlotStatus.LastFailure.Attempt). A new replica takes
// the lowest slot without a live pod; a slot whose backoff has not passed
// counts as taken, so that its backoff is not skipped by starting another
// slot instead.
//
// The node succeeds only when the coordinator reports it done; replica pods
// exiting 0 never make it succeed. An ending that does not count (deleted,
// stopped, exit 92, exit 0 before the node is done, pod gone) is replaced
// only while the other live slots are fewer than Replicas; one that is not
// replaced is recorded in its slot and costs nothing. A replaced ending, or
// any counted failure, adds to the slot's ConsecutiveEndings (reset when the
// node's committed batches pass the slot's LastFailure.Progress); the slot
// waits restart.Backoff of that count before its next attempt, except that
// a first ending that does not count is replaced at once. Only counted
// failures feed the node's restart counter (ConsecutiveFailures,
// FailureProgress), which fails the node; progress for it is the
// coordinator's count of committed batches.

// replicaConnectedBound is how long after its pod finished a replica
// failure answered 409 (a session of that slot attempt still connected) is
// reported again. It sits above the TCP keepalive bound, about 2.5
// minutes, that ends a dead session on the coordinator; past it the
// failure is recorded as not charged, against the node.
const replicaConnectedBound = 3 * time.Minute

// ReasonExitedBeforeDone is the reason recorded when a replica exits 0
// while the coordinator does not report its node done.
const ReasonExitedBeforeDone = "ExitedBeforeDone"

// Event reasons of replica slots.
const (
	// reasonReplicaEnded (Normal): a replica ended in a way that does not
	// count.
	reasonReplicaEnded = "ReplicaEnded"
	// reasonMalformedReplica (Warning): a pod of the run carries a replica
	// label that is not a slot; it is deleted.
	reasonMalformedReplica = "MalformedReplicaLabel"
)

// slotRef names the pod of one attempt of a parallel node's replica slot.
type slotRef struct {
	node          string
	slot, attempt int
}

// parallelOf is the resolved parallel block of node, nil when the node is
// not parallel.
func parallelOf(st v1alpha1.RunStatus, node string) *v1alpha1.ResolvedParallel {
	if rn := progress.ResolvedNode(st, node); rn != nil {
		return rn.Parallel
	}
	return nil
}

// podSlot reads pod's replica label: replica is whether it has one, ok
// whether it is a slot in canonical decimal form (the form the coordinator
// accepts).
func podSlot(pod *corev1.Pod) (slot int, replica, ok bool) {
	label, has := pod.Labels[names.LabelReplica]
	if !has {
		return 0, false, true
	}
	n, err := strconv.Atoi(label)
	if err != nil || n < 0 || strconv.Itoa(n) != label {
		return 0, true, false
	}
	return n, true, true
}

// slotPods are the replica pods of a parallel node by slot. Pods without a
// valid slot below maxReplicas are not its replicas and are left out.
func slotPods(pods []attemptPod, maxReplicas int) map[int][]attemptPod {
	out := map[int][]attemptPod{}
	for _, p := range pods {
		if slot, replica, ok := podSlot(p.pod); replica && ok && slot < maxReplicas {
			out[slot] = append(out[slot], p)
		}
	}
	return out
}

// slotRecorded reports whether the ending of attempt is in the slot's
// status.
func slotRecorded(s *v1alpha1.SlotStatus, attempt int) bool {
	return s.LastFailure != nil && int(s.LastFailure.Attempt) == attempt
}

// slotLive reports whether the slot's newest attempt has a pod that has not
// been recorded as ended: progress.SlotLive, the rule Busy is read by too.
func slotLive(s *v1alpha1.SlotStatus) bool {
	return progress.SlotLive(s)
}

// slotWaiting reports whether the slot waits for its backoff at now.
func slotWaiting(s *v1alpha1.SlotStatus, now time.Time) bool {
	return !slotLive(s) && s.NextAttemptTime != nil && now.Before(s.NextAttemptTime.Time)
}

// liveSlots counts the node's live slots.
func liveSlots(ns *v1alpha1.NodeStatus) int {
	n := 0
	for i := range ns.Slots {
		if slotLive(&ns.Slots[i]) {
			n++
		}
	}
	return n
}

// ensureSlots extends ns.Slots to at least n entries, each with its index.
func ensureSlots(ns *v1alpha1.NodeStatus, n int) {
	for len(ns.Slots) < n {
		ns.Slots = append(ns.Slots, v1alpha1.SlotStatus{Slot: int32(len(ns.Slots))})
	}
}

// markSlotAttempt records attempt as the slot's newest, running: when a
// pass starts it (before its pod is created), or when a pod of a higher
// attempt is found.
func markSlotAttempt(ns *v1alpha1.NodeStatus, slot, attempt int) {
	ensureSlots(ns, slot+1)
	s := &ns.Slots[slot]
	s.Attempt = int32(attempt)
	s.Phase = v1alpha1.NodeRunning
	s.Message = ""
	s.NextAttemptTime = nil
	s.PullFailingSince = nil
	s.Busy = false // its new pod holds nothing yet
	ns.Phase = v1alpha1.NodeRunning
	ns.Message = ""
}

// coordDone reports whether the coordinator's reading says node is done.
func coordDone(cv coordView, node string) bool {
	return cv.read && cv.err == nil && cv.found && cv.status.Nodes[node].Done
}

// coordFinishes reports whether reading cv makes a parallel node of st
// that is not finished succeed: the pass then decides again with it.
func coordFinishes(st v1alpha1.RunStatus, cv coordView) bool {
	for _, ns := range st.Nodes {
		if ns.Phase != v1alpha1.NodeSucceeded && ns.Phase != v1alpha1.NodeFailed &&
			parallelOf(st, ns.ID) != nil && coordDone(cv, ns.ID) {
			return true
		}
	}
	return false
}

// superviseParallel judges one active parallel node: its success, its live
// slots' pods, and which slots to start. It returns the slot attempts to
// start; starting them is recorded by the caller (markSlotAttempt).
func superviseParallel(d *decision, ns *v1alpha1.NodeStatus, par *v1alpha1.ResolvedParallel, obs observation, rules nodeRules) []slotRef {
	now := obs.now
	if ns.Replicas == nil {
		// A parallel node starts with one replica.
		ns.Replicas = ptr(int32(1))
	}
	if coordDone(obs.coord, ns.ID) {
		// Pods still running are told by the coordinator to finish; they
		// exit by themselves and are pruned when finished.
		ns.Phase, ns.Message, ns.NextAttemptTime = v1alpha1.NodeSucceeded, "", nil
		return nil
	}
	reading := parallelReading(obs.coord, ns.ID)
	if failBatch(d, ns, reading, rules) {
		return nil
	}
	scaleParallel(d, ns, par, reading, now, rules)
	maxSlots := int(par.MaxReplicas)
	pods := slotPods(obs.pods[ns.ID], maxSlots)

	// Pods newer than status: jump to them.
	for slot, ps := range pods {
		newest := 0
		for _, p := range ps {
			newest = max(newest, p.attempt)
		}
		if slot >= len(ns.Slots) || newest > int(ns.Slots[slot].Attempt) {
			markSlotAttempt(ns, slot, newest)
		}
	}

	for i := range ns.Slots {
		s := &ns.Slots[i]
		if !slotLive(s) {
			continue
		}
		attempt := int(s.Attempt)
		var pod *corev1.Pod
		for _, p := range pods[i] {
			if p.attempt == attempt {
				pod = p.pod
			}
		}
		s.PullFailingSince = pullFailingSince(s.PullFailingSince, pod, now)
		v := classifyReplica(pod, attempt, now, pullBy(s.PullFailingSince, rules.pullDeadline), obs.said(pod))
		judgeSlot(d, ns, s, attempt, v, pod, obs, rules)
		if ns.Phase == v1alpha1.NodeFailed {
			return nil
		}
	}
	if d.needCoord || len(d.needCharge) > 0 {
		return nil
	}
	d.surplus = append(d.surplus, surplusReplicas(ns, pods, reading)...)

	want := int(*ns.Replicas)
	taken := 0
	for i := range ns.Slots {
		s := &ns.Slots[i]
		switch {
		case slotLive(s):
			taken++
		case slotWaiting(s, now):
			taken++
			d.requeueIn(s.NextAttemptTime.Sub(now))
		}
	}
	var starts []slotRef
	for i := 0; taken < want && i < maxSlots; i++ {
		var s v1alpha1.SlotStatus
		if i < len(ns.Slots) {
			s = ns.Slots[i]
		}
		if slotLive(&s) || slotWaiting(&s, now) {
			continue
		}
		starts = append(starts, slotRef{ns.ID, i, int(s.Attempt) + 1})
		taken++
	}
	parallelPhase(ns, now, len(starts) > 0)
	return starts
}

// parallelPhase sets the phase and message of an active parallel node from
// its slots: Running while a slot is live or about to start, else Backoff
// while a slot waits for its backoff. The message is the first live slot's
// waiting reason, or the first waiting slot's message.
func parallelPhase(ns *v1alpha1.NodeStatus, now time.Time, starting bool) {
	var live, waiting *v1alpha1.SlotStatus
	for i := range ns.Slots {
		s := &ns.Slots[i]
		if live == nil && slotLive(s) {
			live = s
		}
		if waiting == nil && slotWaiting(s, now) {
			waiting = s
		}
	}
	switch {
	case live != nil:
		ns.Phase, ns.Message = v1alpha1.NodeRunning, live.Message
	case starting:
		ns.Phase, ns.Message = v1alpha1.NodeRunning, ""
	case waiting != nil:
		ns.Phase, ns.Message = v1alpha1.NodeBackoff, fmt.Sprintf("slot %d: %s", waiting.Slot, waiting.Message)
	}
}

// classifyReplica is Classify for the pod of a replica's attempt, with the
// exit codes that only replicas have: ExitReplace, a replica that ended so
// as to be replaced without counting (its failure was already reported to
// the coordinator, or a batch its worker had read was taken away); and
// ExitStartFailed, a replica whose worker failed before it was ready: a
// counted ending with cause RestartStart, which the coordinator is told
// charges no batch (recordSlotEnding), so it counts against the node.
func classifyReplica(pod *corev1.Pod, attempt int, now, pullBy time.Time, said scaleUp) Verdict {
	v := classifySaid(pod, attempt, attempt, now, pullBy, said)
	if v.Outcome == Restart && v.Counted && pod != nil {
		switch t := terminated(nodeStatus(pod)); {
		case t == nil:
		case t.ExitCode == names.ExitReplace:
			v.Counted = false
			v.Message = fmt.Sprintf("exit %d (replaced without counting)", t.ExitCode)
			v.Cause = RestartReplace
		case t.ExitCode == names.ExitStartFailed:
			v.Message = fmt.Sprintf("exit %d (the worker failed before it was ready)", t.ExitCode)
			v.Cause = RestartStart
		}
	}
	return v
}

// judgeSlot applies the verdict on a live slot's newest attempt.
func judgeSlot(d *decision, ns *v1alpha1.NodeStatus, s *v1alpha1.SlotStatus, attempt int, v Verdict, pod *corev1.Pod, obs observation, rules nodeRules) {
	now := obs.now
	switch v.Outcome {
	case Running:
		s.Phase = v1alpha1.NodeRunning
		s.Message = v.Waiting
		wakeForPod(d, pod, v, pullBy(s.PullFailingSince, rules.pullDeadline), now)
	case Done:
		// Exit 0: the node is complete only when the coordinator says so,
		// which superviseParallel checked first.
		if rules.cancel {
			return
		}
		if !obs.coord.read && !obs.now.Before(obs.blocked) {
			d.needCoord = true
			return
		}
		if !obs.coord.read || obs.coord.err != nil {
			// Whether the node is done is unknown: judge it again after the
			// next reading, which respects the progress breaker; the slot
			// stays live meanwhile.
			s.Message = "exited 0; waiting to read whether the node is done"
			d.requeueIn(max(settlePoll, obs.blocked.Sub(now)))
			return
		}
		v = Verdict{Outcome: Restart, Reason: ReasonExitedBeforeDone,
			Message: "exit 0 before the node was done", FinishedAt: v.FinishedAt, Cause: RestartExit}
		recordSlotEnding(d, ns, s, attempt, v, obs, rules)
	case Permanent:
		msg := describeVerdict(v)
		ns.Phase = v1alpha1.NodeFailed
		ns.Message = fmt.Sprintf("slot %d failed at attempt %d: %s", s.Slot, attempt, msg)
		ns.NextAttemptTime = nil
		s.Phase, s.Message, s.NextAttemptTime = v1alpha1.NodeFailed, msg, nil
		s.LastFailure = failureOf(v, attempt, 0, now)
		d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed,
			fmt.Sprintf("node %q slot %d attempt %d failed: %s", ns.ID, s.Slot, attempt, msg)})
	case Ignore:
	case Restart:
		recordSlotEnding(d, ns, s, attempt, v, obs, rules)
	}
}

// recordSlotEnding records how a slot's attempt ended. An ending that does
// not count is replaced only while the other live slots are fewer than
// Replicas; one that is not replaced is recorded and costs nothing. A
// replaced ending or a counted failure is recorded with the node's progress
// (its committed batches, read from the coordinator), adds to the slot's
// ConsecutiveEndings and sets its backoff; a counted failure also feeds the
// node's restart counter, which fails the node. A cancelled run records
// nothing: it ends in this pass.
func recordSlotEnding(d *decision, ns *v1alpha1.NodeStatus, s *v1alpha1.SlotStatus, attempt int, v Verdict, obs observation, rules nodeRules) {
	if rules.cancel {
		return
	}
	now := obs.now
	msg := describeVerdict(v)
	charged := false
	if v.Counted {
		// A counted failure of a replica is charged to the batch the pod
		// held, if it held one (spec section 5): the coordinator is asked
		// first, and the ending is recorded only with its answer. Until
		// then the slot stays live and is not replaced; once recorded, its
		// LastFailure.Attempt keeps it from being judged, or reported,
		// again. A worker that failed before it was ready (RestartStart) is
		// reported so: the coordinator releases what the pod holds and
		// charges nothing, and the failure is the node's.
		ref := slotRef{ns.ID, int(s.Slot), attempt}
		ans, ok := obs.charges[ref]
		switch {
		case !ok && !now.Before(obs.blocked):
			d.needCharge = append(d.needCharge, chargeRequest{ref: ref, exitCode: int(v.ExitCode), message: msg, start: v.Cause == RestartStart})
			return
		case ok && errors.Is(ans.err, coord.ErrReplicaConnected) && (v.FinishedAt.IsZero() || now.Sub(v.FinishedAt) > replicaConnectedBound):
			// The coordinator still sees a session of a pod that ended long
			// ago (or whose end time is unknown): it is taken to have held
			// no batch, and the failure is the node's.
		case ok && (errors.Is(ans.err, coordapi.ErrRejected) || errors.Is(ans.err, coord.ErrNoRoom)):
			// Refused (a 4xx, or no room for the run there now): the breaker was not tripped, so the slot
			// itself waits a progress interval before asking again.
			s.Message = fmt.Sprintf("attempt %d failed: %s; waiting to report it to the coordinator", attempt, msg)
			d.requeueIn(max(settlePoll, rules.progressInterval, obs.blocked.Sub(now)))
			return
		case !ok || ans.err != nil:
			s.Message = fmt.Sprintf("attempt %d failed: %s; waiting to report it to the coordinator", attempt, msg)
			d.requeueIn(max(settlePoll, obs.blocked.Sub(now)))
			return
		case ans.charged:
			charged = true
			v.Counted = false
			v.Message = "charged to the batch the replica held: " + msg
			msg = describeVerdict(v)
		}
	}
	var slotProgress int64
	if s.LastFailure != nil {
		slotProgress = s.LastFailure.Progress
	}
	if !v.Counted && liveSlots(ns)-1 >= int(*ns.Replicas) {
		s.LastFailure = failureOf(v, attempt, uint64(max(slotProgress, 0)), now)
		s.Phase, s.NextAttemptTime = v1alpha1.NodePending, nil
		s.Message = fmt.Sprintf("attempt %d ended: %s; not replaced: %d replicas wanted", attempt, msg, *ns.Replicas)
		d.events = append(d.events, runEvent{corev1.EventTypeNormal, reasonReplicaEnded,
			fmt.Sprintf("node %q slot %d attempt %d ended: %s; not replaced", ns.ID, s.Slot, attempt, msg)})
		return
	}
	cv := obs.coord
	if !cv.read {
		d.needCoord = true
		return
	}
	value, known, _ := readProgress(cv, ns.ID, attempt, false)
	if !known {
		value = lastKnownProgress(ns, false)
	}
	if s.LastFailure != nil && value > uint64(max(slotProgress, 0)) {
		s.ConsecutiveEndings = 0
	}
	s.ConsecutiveEndings++
	s.LastFailure = failureOf(v, attempt, max(value, uint64(max(slotProgress, 0))), now)
	nf := *s.LastFailure
	nf.Message = fmt.Sprintf("slot %d: %s", s.Slot, nf.Message)
	ns.LastFailure = &nf

	switch {
	case v.Counted:
		// The pod held no batch: the failure is the node's.
		tracker := restart.Restore(rules.maxRestarts, int(ns.ConsecutiveFailures), uint64(max(ns.FailureProgress, 0)))
		giveUp := tracker.Failed(true, value)
		consecutive, progress := tracker.State()
		ns.ConsecutiveFailures = int32(consecutive)
		ns.FailureProgress = clampInt64(progress)
		d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed,
			fmt.Sprintf("node %q slot %d attempt %d failed: %s", ns.ID, s.Slot, attempt, msg)})
		if giveUp {
			ns.Phase = v1alpha1.NodeFailed
			ns.Message = fmt.Sprintf("gave up after %d failures in a row without progress; last: slot %d attempt %d: %s",
				consecutive, s.Slot, attempt, msg)
			ns.NextAttemptTime = nil
			s.Phase, s.Message, s.NextAttemptTime = v1alpha1.NodeFailed, msg, nil
			return
		}
		d.restarts = append(d.restarts, restartRecord{node: ns.ID, counted: true, reason: v.Cause})
	case charged:
		d.restarts = append(d.restarts, restartRecord{node: ns.ID, reason: v.Cause})
		d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed,
			fmt.Sprintf("node %q slot %d attempt %d failed: %s", ns.ID, s.Slot, attempt, msg)})
	default:
		d.restarts = append(d.restarts, restartRecord{node: ns.ID, reason: v.Cause})
		d.events = append(d.events, runEvent{corev1.EventTypeNormal, reasonReplicaEnded,
			fmt.Sprintf("node %q slot %d attempt %d ended: %s; replacing", ns.ID, s.Slot, attempt, msg)})
	}
	var delay time.Duration
	if v.Counted || charged || s.ConsecutiveEndings > 1 {
		delay = restart.Backoff(int(s.ConsecutiveEndings), rules.backoffMin, rules.backoffMax)
	}
	s.Phase = v1alpha1.NodeBackoff
	s.Message = fmt.Sprintf("attempt %d ended: %s; replacing", attempt, msg)
	s.NextAttemptTime = nil
	if delay > 0 {
		next := ceilSecond(now.Add(delay))
		s.NextAttemptTime = &metav1.Time{Time: next}
		d.requeueIn(next.Sub(now))
	}
}

// malformedReplicas are the pods of the run, not being deleted, whose
// replica label is not a slot: no slot owns them, so they are deleted.
func malformedReplicas(pods map[string][]attemptPod) []*corev1.Pod {
	var out []*corev1.Pod
	for _, node := range sortedKeys(pods) {
		for _, p := range pods[node] {
			if _, replica, ok := podSlot(p.pod); replica && !ok && p.pod.DeletionTimestamp == nil {
				out = append(out, p.pod)
			}
		}
	}
	return out
}

// protectedReplica reports whether p is the pod of a live slot's newest
// attempt in st: its ending is not recorded yet, so it is not pruned.
func protectedReplica(st v1alpha1.RunStatus, node string, p attemptPod) bool {
	slot, replica, ok := podSlot(p.pod)
	ns := nodeOf(st, node)
	if !replica || !ok || ns == nil || slot >= len(ns.Slots) {
		return false
	}
	s := &ns.Slots[slot]
	return slotLive(s) && int(s.Attempt) == p.attempt
}

// afterReplicaCreate decides what a failed create of a slot attempt's pod
// means, as afterCreates does for a node attempt.
func afterReplicaCreate(d *decision, ref slotRef, v Verdict, obs observation, rules nodeRules) {
	ns := nodeOf(d.status, ref.node)
	if ns == nil || ref.slot >= len(ns.Slots) {
		return
	}
	s := &ns.Slots[ref.slot]
	if int(s.Attempt) != ref.attempt || slotRecorded(s, ref.attempt) {
		return
	}
	judgeSlot(d, ns, s, ref.attempt, v, nil, obs, rules)
}

// missingNewestReplicas are the attempts of live slots of the active
// parallel nodes whose pods the listing lacks; see missingNewest.
func missingNewestReplicas(st v1alpha1.RunStatus, pods map[string][]attemptPod) []slotRef {
	var out []slotRef
	for _, ns := range st.Nodes {
		par := parallelOf(st, ns.ID)
		if par == nil || ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed {
			continue
		}
		bySlot := slotPods(pods[ns.ID], int(par.MaxReplicas))
		for i := range ns.Slots {
			s := &ns.Slots[i]
			if !slotLive(s) {
				continue
			}
			newest := int(s.Attempt)
			found := false
			for _, p := range bySlot[i] {
				found = found || p.attempt >= newest
			}
			if !found {
				out = append(out, slotRef{ns.ID, i, newest})
			}
		}
	}
	return out
}

// isReplicaPod reports whether pod carries the labels of ref's pod.
func isReplicaPod(pod *corev1.Pod, ref slotRef) bool {
	slot, replica, ok := podSlot(pod)
	return replica && ok && slot == ref.slot && pod.Labels[names.LabelNode] == ref.node &&
		pod.Labels[names.LabelAttempt] == strconv.Itoa(ref.attempt)
}
