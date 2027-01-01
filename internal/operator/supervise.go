package operator

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/progress"
	"runnel.stream/runnel/internal/restart"
)

// This file is the decision core of run supervision: given a Run and what
// was observed of the world, it computes the Run's next status and what to
// do. It does no I/O, so every outcome follows from its inputs alone.
//
// The rules that make a pass safe to kill anywhere and safe to run on a
// stale view (see supervisePass for the order of acting):
//   - An attempt number is recorded in status before its pod is created,
//     and a pod is created only by the pass whose status write recorded it.
//     A stale pass loses that write and creates nothing.
//   - An attempt number is never used for a second pod: a recorded attempt
//     without a pod and without a recorded failure is gone (an uncounted
//     failure); the next attempt has the next number.
//   - A pod of the run with a higher attempt than recorded makes the
//     recorded attempt jump to it (a defence; nothing creates such pods).
//   - A failure is recorded together with its attempt, so it counts once.

// settlePoll is how often a failed attempt's progress is re-read while the
// coordinator has not settled it.
const settlePoll = time.Second

// Event reasons on a Run.
const (
	reasonNodeFailed     = "NodeFailed"
	reasonRunFailed      = "RunFailed"
	reasonRunSucceeded   = "RunSucceeded"
	reasonRunCancelled   = "RunCancelled"
	msgCancelled         = "cancelled"
	msgAllNodesSucceeded = "all nodes succeeded"
	msgNoMaxRestarts     = "spec.maxRestarts is not set (the API server defaults it; is the CRD current?)"
)

// ReasonCreateFailed is the failure reason of an attempt whose pod could not
// be created.
const ReasonCreateFailed = "CreateFailed"

// attemptPod is one of the run's pods with the attempt from its label.
type attemptPod struct {
	attempt int
	pod     *corev1.Pod
}

// coordView is the result of one Coord.RunStatus call.
type coordView struct {
	read   bool // RunStatus was called; the other fields are its result
	status coordapi.RunStatus
	found  bool
	err    error
}

// errNotRead stands for a coordinator that was not asked.
var errNotRead = errors.New("coordinator not read")

// notRead is the view of a coordinator deliberately not asked. Unlike the
// zero coordView, which says nothing was read yet, and unlike a read that
// found nothing (the run not held), it says the progress is unknown.
var notRead = coordView{read: true, err: errNotRead}

// observation is what one reconcile pass saw.
type observation struct {
	now time.Time
	// pods are the pods controlled by the run, by node ID.
	pods map[string][]attemptPod
	// scaleUps are what the autoscaler last said about the pods that wait
	// for a machine, by pod UID (scaleup.go).
	scaleUps map[types.UID]scaleUp
	coord    coordView
	// blocked is the shared progress breaker (progressBlockedUntil): a
	// reading that is only wanted, not needed to count a failure, is not
	// asked for before it, nor is a replica's failure reported.
	blocked time.Time
	// charges are the coordinator's answers to the replica failures this
	// pass reported (reportReplicaFailure).
	charges map[slotRef]chargeAnswer
}

// said is what the autoscaler last said about pod (nil: nothing).
func (o observation) said(pod *corev1.Pod) scaleUp {
	if pod == nil {
		return scaleUp{}
	}
	return o.scaleUps[pod.UID]
}

// chargeAnswer is the coordinator's answer to a reported replica failure:
// whether it charged the batch the pod held, or the call's error.
type chargeAnswer struct {
	charged bool
	err     error
}

// chargeRequest is a counted failure of a replica pod to report to the
// coordinator before it is recorded.
type chargeRequest struct {
	ref      slotRef
	exitCode int
	message  string
	// start: the pod's worker failed before it was ready (exit 93); the
	// coordinator charges no batch for it.
	start bool
}

// podRef names the pod of one node attempt.
type podRef struct {
	node    string
	attempt int
}

// runEvent is a Kubernetes Event to emit on the Run.
type runEvent struct {
	typ, reason, note string
}

// decision is what one pass does.
type decision struct {
	// status is the Run's next status.
	status v1alpha1.RunStatus
	// needCoord: a failed attempt's progress is needed and observation.coord
	// was not read. The caller reads it and decides again; nothing else in
	// this decision is to be used.
	needCoord bool
	// needCharge: counted failures of replica pods to report to the
	// coordinator (observation.charges); like needCoord, the caller asks
	// and decides again.
	needCharge []chargeRequest
	// surplus are replica pods beyond the replicas wanted (scale.go),
	// deleted unless the run ends in this pass.
	surplus []*corev1.Pod
	// halt: the run cannot be supervised; status carries the message and
	// the pass acts on nothing.
	halt bool
	// creates are the pods of the attempts status records as new; they are
	// created only after status is written.
	creates []podRef
	// replicaCreates are creates of replica slot attempts (replicas.go).
	replicaCreates []slotRef
	// deletes are the pods to delete after status is written.
	deletes []*corev1.Pod
	// events are emitted once status is written.
	events []runEvent
	// restarts are the endings status records as answered with a new
	// attempt; they are counted once status is written.
	restarts []restartRecord
	// requeue is when to look again; zero means only on a watch event.
	requeue time.Duration
}

func (d *decision) requeueIn(after time.Duration) {
	after = max(after, time.Millisecond)
	if d.requeue == 0 || after < d.requeue {
		d.requeue = after
	}
}

// limits are the Config values supervision decides with.
type limits struct {
	backoffMin, backoffMax time.Duration
	progressSettle         time.Duration
	pullDeadline           time.Duration
	keepFinished           int
	// progressInterval is how often progress is read (ProgressInterval).
	progressInterval time.Duration
	// scaleDownDelay is how long a parallel node's desired replicas must
	// stay lower before they drop (ScaleDownDelay).
	scaleDownDelay time.Duration
	// reportBudget bounds the replica failure reports of one pass
	// (reportCharges); zero is DefaultReportBudget.
	reportBudget time.Duration
}

func limitsOf(cfg Config) limits {
	return limits{
		backoffMin: cfg.BackoffMin, backoffMax: cfg.BackoffMax,
		progressSettle: cfg.ProgressSettle,
		pullDeadline:   cfg.PullDeadline,
		scaleDownDelay: cfg.ScaleDownDelay,
		// The newest attempt's pod is always kept: its failure may not be
		// recorded yet.
		keepFinished: max(cfg.KeepFinishedPods, 1),
	}
}

// nodeRules is what judging one node needs besides its status.
type nodeRules struct {
	limits
	maxRestarts int
	cancel      bool
}

// supervise decides one pass over a Running run.
func supervise(run *v1alpha1.Run, obs observation, lim limits) decision {
	d := decision{status: *run.Status.DeepCopy()}
	if run.Spec.MaxRestarts == nil {
		d.status.Message = msgNoMaxRestarts
		d.halt = true
		return d
	}
	rules := nodeRules{limits: lim, maxRestarts: v1alpha1.CappedMaxRestarts(*run.Spec.MaxRestarts), cancel: run.Spec.Cancel}
	var starts []podRef
	var slotStarts []slotRef
	for i := range d.status.Nodes {
		ns := &d.status.Nodes[i]
		if ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed {
			continue
		}
		if par := parallelOf(d.status, ns.ID); par != nil {
			slotStarts = append(slotStarts, superviseParallel(&d, ns, par, obs, rules)...)
			continue
		}
		if next, ok := superviseNode(&d, ns, obs, rules); ok {
			starts = append(starts, podRef{ns.ID, next})
		}
	}
	if d.needCoord || len(d.needCharge) > 0 {
		// A node that failed for good ends the run in this pass: another
		// node's restart need not wait for its progress or its charge.
		if !slices.ContainsFunc(d.status.Nodes, func(n v1alpha1.NodeStatus) bool { return n.Phase == v1alpha1.NodeFailed }) {
			return decision{status: *run.Status.DeepCopy(), needCoord: d.needCoord, needCharge: d.needCharge}
		}
		d.needCoord, d.needCharge = false, nil
	}
	concluded := conclude(&d, run, obs.now)
	clearBusy(&d.status, concluded)
	if concluded {
		d.requeue = 0
		d.deletes = unfinishedPods(obs.pods)
		d.restarts = nil // no attempt answers an ending of a run that has ended
		unscale(&d, run.Status)
	} else {
		for _, ref := range starts {
			markAttempt(nodeOf(d.status, ref.node), ref.attempt)
		}
		d.creates = starts
		for _, ref := range slotStarts {
			markSlotAttempt(nodeOf(d.status, ref.node), ref.slot, ref.attempt)
		}
		d.replicaCreates = slotStarts
		// The message of a Running run is this alone: a run left alone in
		// a namespace no longer enrolled does not come here.
		d.status.Message = waitingMessage(d.status, obs.pods)
		roomMessages(run.Status, &d.status, obs.coord)
		d.deletes = superseded(d.status, obs.pods)
		for _, p := range d.surplus {
			d.deletes = append(d.deletes, p)
			d.events = append(d.events, runEvent{corev1.EventTypeNormal, reasonScaledDown,
				fmt.Sprintf("deleting pod %s of slot %s: more replicas live than wanted", p.Name, p.Labels[names.LabelReplica])})
		}
		for _, p := range malformedReplicas(obs.pods) {
			d.deletes = append(d.deletes, p)
			d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonMalformedReplica,
				fmt.Sprintf("deleting pod %s: its label %s=%q is not a replica slot", p.Name, names.LabelReplica, p.Labels[names.LabelReplica])})
		}
	}
	st := d.status
	for _, p := range prunableExcept(obs.pods, lim.keepFinished, func(node string, p attemptPod) bool {
		return protectedReplica(st, node, p)
	}) {
		// A pod already listed (a finished pod with a malformed replica
		// label) is deleted once.
		if !slices.ContainsFunc(d.deletes, func(q *corev1.Pod) bool { return q.Name == p.Name }) {
			d.deletes = append(d.deletes, p)
		}
	}
	stampNodeTimes(run.Status, &d.status, obs.now)
	return d
}

// createFailure is a pod create of a pass that failed: the pod could not be
// built (what is wrong), was refused as invalid (the rejected fields), was
// refused by Pod Security admission (the violations), or failed for another
// reason (a stable description).
type createFailure struct {
	ref podRef
	// replica is set for the pod of a replica slot attempt; ref then holds
	// its node and attempt.
	replica     *slotRef
	unbuildable string
	invalid     []string
	policy      string
	reason      string
}

// afterCreates decides what failed creates mean for a run whose status
// already records their attempts: a pod that cannot be built, is invalid or
// violates Pod Security fails the node and the run; any other failure makes
// the attempt gone, an uncounted failure.
func afterCreates(run *v1alpha1.Run, failures []createFailure, obs observation, lim limits) decision {
	d := decision{status: *run.Status.DeepCopy()}
	rules := nodeRules{limits: lim}
	if run.Spec.MaxRestarts != nil {
		rules.maxRestarts = v1alpha1.CappedMaxRestarts(*run.Spec.MaxRestarts)
	}
	obs.coord = notRead
	for _, f := range failures {
		v := createVerdict(f)
		if f.replica != nil {
			afterReplicaCreate(&d, *f.replica, v, obs, rules)
			continue
		}
		ns := nodeOf(d.status, f.ref.node)
		if ns == nil || int(ns.Attempt) != f.ref.attempt || recorded(ns, f.ref.attempt) {
			continue
		}
		judge(&d, ns, f.ref.attempt, v, nil, obs, rules)
	}
	concluded := conclude(&d, run, obs.now)
	clearBusy(&d.status, concluded)
	if concluded {
		d.requeue = 0
		d.deletes = unfinishedPods(obs.pods)
		d.restarts = nil // no attempt answers an ending of a run that has ended
	}
	stampNodeEnds(&d.status, obs.now)
	return d
}

// createVerdict is the verdict on an attempt whose pod create failed.
func createVerdict(f createFailure) Verdict {
	v := Verdict{Outcome: Restart, Reason: ReasonCreateFailed, Message: "creating the pod failed: " + f.reason, Cause: RestartDeleted}
	switch {
	case f.unbuildable != "":
		v = Verdict{Outcome: Permanent, Reason: ReasonCreateFailed,
			Message: "the pod cannot be built: " + f.unbuildable}
	case f.invalid != nil:
		v = Verdict{Outcome: Permanent, Reason: ReasonCreateFailed,
			Message: "the pod was refused as invalid: " + strings.Join(f.invalid, ", ")}
	case f.policy != "":
		v = Verdict{Outcome: Permanent, Reason: ReasonCreateFailed,
			Message: "the pod was refused by Pod Security admission: " + f.policy}
	}
	return v
}

// stampNodeTimes records when the nodes of st, a pass's decision on a run
// whose status was before, started and ended; a time once set is kept. A
// node gets its StartTime when this pass takes it from pending to running
// (its first attempt, or a parallel node's first replica, is started); a
// restart keeps it, and a node running before the field existed gets none
// rather than a wrong one. Its end is as stampNodeEnds says.
func stampNodeTimes(before v1alpha1.RunStatus, st *v1alpha1.RunStatus, now time.Time) {
	for i := range st.Nodes {
		ns := &st.Nodes[i]
		if ns.StartTime != nil || ns.Phase != v1alpha1.NodeRunning {
			continue
		}
		if was := nodeOf(before, ns.ID); was == nil || was.Phase == "" || was.Phase == v1alpha1.NodePending {
			ns.StartTime = timePtr(now)
		}
	}
	stampNodeEnds(st, now)
}

// stampNodeEnds sets the CompletionTime of each node of st that has none:
// now for a node that succeeded or failed; once the run has ended, the
// run's CompletionTime (else now) for a node that started and has not
// ended, as its pods are deleted.
func stampNodeEnds(st *v1alpha1.RunStatus, now time.Time) {
	runEnd := now
	if st.CompletionTime != nil {
		runEnd = st.CompletionTime.Time
	}
	for i := range st.Nodes {
		ns := &st.Nodes[i]
		switch {
		case ns.CompletionTime != nil:
		case ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed:
			ns.CompletionTime = timePtr(now)
		case terminal(st.Phase) && ns.StartTime != nil:
			ns.CompletionTime = timePtr(runEnd)
		}
	}
}

func timePtr(t time.Time) *metav1.Time {
	m := metav1.NewTime(t)
	return &m
}

// markAttempt records attempt as the node's newest, running: when a pass
// starts it (before its pod is created), or when a pod of a higher attempt
// is found.
func markAttempt(ns *v1alpha1.NodeStatus, attempt int) {
	ns.Attempt = int32(attempt)
	ns.Phase = v1alpha1.NodeRunning
	ns.Message = ""
	ns.NextAttemptTime = nil
	ns.PullFailingSince = nil
}

// superviseNode judges one active node. It returns the attempt to start,
// if any; starting it is recorded by the caller.
func superviseNode(d *decision, ns *v1alpha1.NodeStatus, obs observation, rules nodeRules) (int, bool) {
	now := obs.now
	var pods []attemptPod
	for _, p := range obs.pods[ns.ID] {
		if _, replica, _ := podSlot(p.pod); !replica {
			pods = append(pods, p)
		}
	}

	// A pod newer than status: jump to it.
	newestPod := 0
	for _, p := range pods {
		newestPod = max(newestPod, p.attempt)
	}
	if newestPod > int(ns.Attempt) {
		markAttempt(ns, newestPod)
	}
	attempt := int(ns.Attempt)

	if attempt == 0 {
		return 1, true
	}
	if recorded(ns, attempt) {
		if t := ns.NextAttemptTime; t != nil && now.Before(t.Time) {
			d.requeueIn(t.Sub(now))
			return 0, false
		}
		return attempt + 1, true
	}

	// Judge the newest attempt's pod; none is a pod gone.
	var pod *corev1.Pod
	for _, p := range pods {
		if p.attempt == attempt {
			pod = p.pod
		}
	}
	ns.PullFailingSince = pullFailingSince(ns.PullFailingSince, pod, now)
	v := classifySaid(pod, attempt, attempt, now, pullBy(ns.PullFailingSince, rules.pullDeadline), obs.said(pod))
	judge(d, ns, attempt, v, pod, obs, rules)
	return 0, false
}

// judge applies the verdict on the newest attempt to the node.
func judge(d *decision, ns *v1alpha1.NodeStatus, attempt int, v Verdict, pod *corev1.Pod, obs observation, rules nodeRules) {
	now := obs.now
	switch v.Outcome {
	case Running:
		ns.Phase = v1alpha1.NodeRunning
		ns.Message = v.Waiting
		wakeForPod(d, pod, v, pullBy(ns.PullFailingSince, rules.pullDeadline), now)
	case Done:
		ns.Phase = v1alpha1.NodeSucceeded
		ns.Message = ""
		ns.NextAttemptTime = nil
	case Permanent:
		ns.Phase = v1alpha1.NodeFailed
		ns.Message = fmt.Sprintf("failed at attempt %d: %s", attempt, describeVerdict(v))
		ns.NextAttemptTime = nil
		ns.LastFailure = failureOf(v, attempt, 0, now)
		d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed,
			fmt.Sprintf("node %q attempt %d failed: %s", ns.ID, attempt, describeVerdict(v))})
	case Ignore:
	case Restart:
		recordRestart(d, ns, attempt, v, obs, rules)
	}
}

// wakeForPod asks to look again when Classify's verdict on a running pod
// changes by time alone: once pullBy has passed (zero: no pull is failing),
// and when it is stuck terminating.
func wakeForPod(d *decision, pod *corev1.Pod, v Verdict, pullBy, now time.Time) {
	if v.Outcome == Running && !pullBy.IsZero() {
		d.requeueIn(pullBy.Sub(now) + time.Millisecond)
	}
	if pod != nil && pod.DeletionTimestamp != nil {
		// A lost node sends no event: wake up when Classify gives up on the
		// pod.
		d.requeueIn(pod.DeletionTimestamp.Add(stuckTerminating).Sub(now) + time.Millisecond)
	}
}

// recorded reports whether the failure of attempt is in status.
func recorded(ns *v1alpha1.NodeStatus, attempt int) bool {
	return ns.LastFailure != nil && int(ns.LastFailure.Attempt) == attempt
}

// recordRestart records the failure of attempt under the restart rule, once
// its progress is settled. A cancelled run records nothing: it ends in this
// pass and needs no progress.
func recordRestart(d *decision, ns *v1alpha1.NodeStatus, attempt int, v Verdict, obs observation, rules nodeRules) {
	if rules.cancel {
		return
	}
	now := obs.now
	// Past the settle time the last known progress is used without asking
	// the coordinator; a pod without a finish time has none to wait for,
	// so its progress is still read.
	pastSettle := !v.FinishedAt.IsZero() && !now.Before(v.FinishedAt.Add(rules.progressSettle))
	cv := obs.coord
	if !cv.read {
		if !pastSettle {
			d.needCoord = true
			return
		}
		// Skipped on purpose: the last known progress is used.
		cv = notRead
	}
	sink := isSink(d.status, ns.ID)
	value, known, settled := readProgress(cv, ns.ID, attempt, sink)
	if !settled && !errors.Is(cv.err, errNotRead) {
		// A pod without a finish time (gone, stuck terminating) gives
		// nothing to wait from: its last known progress is used at once.
		if !v.FinishedAt.IsZero() {
			if deadline := v.FinishedAt.Add(rules.progressSettle); now.Before(deadline) {
				ns.Message = fmt.Sprintf("attempt %d failed: %s; waiting for its progress to settle", attempt, describeVerdict(v))
				d.requeueIn(min(settlePoll, deadline.Sub(now)))
				return
			}
		}
	}
	if !known {
		value = lastKnownProgress(ns, sink)
	}
	// Progress is measured against high-water marks that only rise, so an
	// unknown or stale lower value never lowers a baseline: the counted
	// one in the tracker, and lastFailure.progress for the uncounted streak,
	// which starts again when the node progressed beyond every earlier
	// failure, counted or not.
	recordedProgress := value
	grew := false
	if ns.LastFailure != nil {
		prev := uint64(max(ns.LastFailure.Progress, 0))
		grew = value > prev
		recordedProgress = max(value, prev)
	}

	tracker := restart.Restore(rules.maxRestarts, int(ns.ConsecutiveFailures), uint64(max(ns.FailureProgress, 0)))
	giveUp := tracker.Failed(v.Counted, value)
	consecutive, progress := tracker.State()
	ns.ConsecutiveFailures = int32(consecutive)
	ns.FailureProgress = clampInt64(progress)
	if v.Counted || grew {
		ns.UncountedStreak = 0
	}
	if !v.Counted {
		ns.UncountedStreak++
	}
	ns.LastFailure = failureOf(v, attempt, recordedProgress, now)
	d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonNodeFailed,
		fmt.Sprintf("node %q attempt %d failed: %s", ns.ID, attempt, describeVerdict(v))})

	if giveUp {
		ns.Phase = v1alpha1.NodeFailed
		ns.Message = fmt.Sprintf("gave up after %d attempts (%d in a row without progress); last: %s",
			attempt, consecutive, describeVerdict(v))
		ns.NextAttemptTime = nil
		return
	}
	d.restarts = append(d.restarts, restartRecord{node: ns.ID, counted: v.Counted, reason: v.Cause})
	next := ceilSecond(now.Add(restart.Backoff(consecutive+int(ns.UncountedStreak), rules.backoffMin, rules.backoffMax)))
	ns.Phase = v1alpha1.NodeBackoff
	ns.Message = fmt.Sprintf("attempt %d failed: %s; restarting", attempt, describeVerdict(v))
	ns.NextAttemptTime = &metav1.Time{Time: next}
	d.requeueIn(next.Sub(now))
}

// ceilSecond rounds t up to a whole second: status times are stored to the
// second, and a stored backoff must not end before the computed one.
func ceilSecond(t time.Time) time.Time {
	if r := t.Truncate(time.Second); !r.Equal(t) {
		return r.Add(time.Second)
	}
	return t
}

// readProgress is the coordinator's word on a failed attempt's progress:
// the sum of Released over the node's ports, or its input position for a
// sink (see isSink). known is whether the coordinator holds the node;
// settled is whether the value can no longer grow from that attempt: the
// read succeeded and the coordinator does not hold the run or the node, or
// shows another attempt, or shows the attempt disconnected.
func readProgress(cv coordView, node string, attempt int, sink bool) (value uint64, known, settled bool) {
	if cv.err != nil {
		return 0, false, false
	}
	if !cv.found {
		return 0, false, true
	}
	st, ok := cv.status.Nodes[node]
	if !ok {
		return 0, false, true
	}
	switch {
	case st.Parallel != nil:
		// A parallel node progresses by committing batches.
		value = uint64(max(st.Parallel.Committed, 0))
	case sink:
		value = st.InputPosition
	default:
		for _, p := range st.Ports {
			value += p.Released
		}
	}
	return value, true, st.Attempt != attempt || !st.Connected
}

// lastKnownProgress is the node's progress as status last recorded it, by
// the same measure as readProgress: its committed batches for a parallel
// node, its input bytes for a sink, else its ports' bytes; else the
// high-water mark of its counted failures.
func lastKnownProgress(ns *v1alpha1.NodeStatus, sink bool) uint64 {
	switch {
	case ns.Batches != nil:
		return uint64(max(ns.Batches.Committed, 0))
	case sink && ns.InputBytes != nil:
		return uint64(max(*ns.InputBytes, 0))
	case !sink && len(ns.Ports) > 0:
		var sum uint64
		for _, p := range ns.Ports {
			sum += uint64(max(p.Bytes, 0))
		}
		return sum
	}
	return uint64(max(ns.FailureProgress, 0))
}

// isSink reports whether node is a sink of the run's topology: it has an
// input and no other node reads from it. Its output, if it writes any, is
// seen by nobody, so its progress is its input position (spec section 8).
// A node without an input has no input position and is judged by its
// released output like every other node.
func isSink(st v1alpha1.RunStatus, node string) bool {
	rn := progress.ResolvedNode(st, node)
	if rn == nil || rn.Input == nil {
		return false
	}
	for _, n := range st.Resolved {
		if n.Input != nil && n.Input.Node == node {
			return false
		}
	}
	return true
}

// nodeOf is the status of node id in st, nil if st has none. It points into
// st.Nodes.
func nodeOf(st v1alpha1.RunStatus, id string) *v1alpha1.NodeStatus {
	for i := range st.Nodes {
		if st.Nodes[i].ID == id {
			return &st.Nodes[i]
		}
	}
	return nil
}

func clampInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

func failureOf(v Verdict, attempt int, progress uint64, now time.Time) *v1alpha1.NodeFailure {
	at := v.FinishedAt
	if at.IsZero() {
		at = now
	}
	return &v1alpha1.NodeFailure{
		Attempt:  int32(attempt),
		ExitCode: v.ExitCode,
		Reason:   v.Reason,
		Message:  describeVerdict(v),
		Counted:  v.Counted,
		Progress: clampInt64(progress),
		Time:     metav1.NewTime(at),
	}
}

// describeVerdict is the verdict's message, with the meaning of the shim's
// permanent exit codes spelled out and, for a permanent failure, the
// reason the shim wrote to the termination log (Verdict.Detail).
func describeVerdict(v Verdict) string {
	if v.Outcome != Permanent {
		return v.Message
	}
	msg := v.Message
	switch v.ExitCode {
	case names.ExitNonDeterministic:
		msg += " (non-deterministic: the replayed output differs from the output already released)"
	case names.ExitFatal:
		msg += " (fatal: authentication or protocol error, a command that cannot start, or data the node needs is gone from the store)"
	case names.ExitSuperseded:
		msg += " (superseded: a newer attempt of the node exists)"
	}
	if v.Detail != "" {
		msg += ": " + v.Detail
	}
	return msg
}

// conclude puts the run into a terminal phase when its nodes say so: any
// node failed, else every node succeeded, else spec.cancel. It reports
// whether it did.
func conclude(d *decision, run *v1alpha1.Run, now time.Time) bool {
	st := &d.status
	var failed []string
	allDone := true
	for _, ns := range st.Nodes {
		switch {
		case failedOnBatch(ns):
			failed = append(failed, ns.Message)
		case ns.Phase == v1alpha1.NodeFailed:
			failed = append(failed, fmt.Sprintf("node %q %s", ns.ID, ns.Message))
		}
		allDone = allDone && ns.Phase == v1alpha1.NodeSucceeded
	}
	var ev runEvent
	switch {
	case len(failed) > 0:
		st.Phase, st.Message = v1alpha1.RunFailed, strings.Join(failed, "; ")
		ev = runEvent{corev1.EventTypeWarning, reasonRunFailed, st.Message}
	case allDone:
		st.Phase, st.Message = v1alpha1.RunSucceeded, ""
		ev = runEvent{corev1.EventTypeNormal, reasonRunSucceeded, msgAllNodesSucceeded}
	case run.Spec.Cancel:
		st.Phase, st.Message = v1alpha1.RunCancelled, msgCancelled
		ev = runEvent{corev1.EventTypeNormal, reasonRunCancelled, msgCancelled}
	default:
		return false
	}
	t := metav1.NewTime(now)
	st.CompletionTime = &t
	d.events = append(d.events, ev)
	return true
}

// clearBusy clears SlotStatus.Busy of every slot of st without a live pod,
// and with all of every slot: the run ended and its pods are deleted.
func clearBusy(st *v1alpha1.RunStatus, all bool) {
	for i := range st.Nodes {
		for j := range st.Nodes[i].Slots {
			if s := &st.Nodes[i].Slots[j]; all || !slotLive(s) {
				s.Busy = false
			}
		}
	}
}

func finished(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// unfinishedPods are the pods not finished and not already being deleted.
func unfinishedPods(pods map[string][]attemptPod) []*corev1.Pod {
	var out []*corev1.Pod
	for _, node := range sortedKeys(pods) {
		for _, p := range pods[node] {
			if !finished(p.pod) && p.pod.DeletionTimestamp == nil {
				out = append(out, p.pod)
			}
		}
	}
	return out
}

// superseded are the unfinished pods, not already being deleted, of an
// attempt below their node's recorded attempt: a create that timed out on
// the client but was persisted, or a slow create by a former leader, would
// otherwise leave a live pod of an attempt already given up on.
func superseded(st v1alpha1.RunStatus, pods map[string][]attemptPod) []*corev1.Pod {
	var out []*corev1.Pod
	for _, node := range sortedKeys(pods) {
		ns := nodeOf(st, node)
		if ns == nil {
			continue
		}
		for _, p := range pods[node] {
			if finished(p.pod) || p.pod.DeletionTimestamp != nil {
				continue
			}
			if slot, replica, ok := podSlot(p.pod); replica {
				// A replica is superseded by a newer attempt of its slot.
				if ok && slot < len(ns.Slots) && p.attempt < int(ns.Slots[slot].Attempt) {
					out = append(out, p.pod)
				}
				continue
			}
			if p.attempt < int(ns.Attempt) {
				out = append(out, p.pod)
			}
		}
	}
	return out
}

// prunable are, per node, the finished pods beyond the newest keep, oldest
// attempts first out. Pods already being deleted are left alone. Replica
// pods of a parallel node are kept apart (prunableExcept).
func prunable(pods map[string][]attemptPod, keep int) []*corev1.Pod {
	return prunableExcept(pods, keep, nil)
}

// prunableExcept is prunable, and for the replica pods of a node (attempts
// of different slots are not comparable) keeps the newest keep by finish
// time across slots; a pod for which protect is true (its slot's ending is
// not recorded yet) is never pruned.
func prunableExcept(pods map[string][]attemptPod, keep int, protect func(node string, p attemptPod) bool) []*corev1.Pod {
	var out []*corev1.Pod
	for _, node := range sortedKeys(pods) {
		var done, replicas []attemptPod
		for _, p := range pods[node] {
			if !finished(p.pod) || p.pod.DeletionTimestamp != nil {
				continue
			}
			if _, replica, _ := podSlot(p.pod); replica {
				replicas = append(replicas, p)
			} else {
				done = append(done, p)
			}
		}
		slices.SortFunc(done, func(a, b attemptPod) int { return b.attempt - a.attempt })
		for _, p := range done[min(keep, len(done)):] {
			out = append(out, p.pod)
		}
		slices.SortFunc(replicas, func(a, b attemptPod) int {
			ta, tb := podFinish(a.pod), podFinish(b.pod)
			if c := tb.Compare(ta); c != 0 {
				return c
			}
			return strings.Compare(a.pod.Name, b.pod.Name)
		})
		for _, p := range replicas[min(keep, len(replicas)):] {
			if protect == nil || !protect(node, p) {
				out = append(out, p.pod)
			}
		}
	}
	return out
}

// podFinish is when a finished pod's node container ended, else its
// creation time.
func podFinish(pod *corev1.Pod) time.Time {
	if t := finishedAt(pod, nodeStatus(pod)); !t.IsZero() {
		return t
	}
	return pod.CreationTimestamp.Time
}

// wrapUp is what a pass does for a run already in a terminal phase: delete
// what is still running (a pass that stored the phase may have died before
// deleting) and prune finished pods.
func wrapUp(pods map[string][]attemptPod, lim limits) []*corev1.Pod {
	return append(unfinishedPods(pods), prunable(pods, lim.keepFinished)...)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
