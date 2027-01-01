package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/progress"
)

// passWorld is everything one supervision pass does to the outside world.
// The reconciler serves it from the API server (apiWorld); the tests serve
// it from a simulation that can be stale and can die at any call.
type passWorld interface {
	// listPods lists the run's pods by node, possibly from a stale cache.
	listPods(ctx context.Context) (map[string][]attemptPod, error)
	// getPod reads one node attempt's pod straight from the API server; nil
	// when it does not exist or the run does not control it.
	getPod(ctx context.Context, node string, attempt int) (*corev1.Pod, error)
	// getReplica is getPod for the pod of a replica slot attempt; nil also
	// when the pod of that name is not that slot attempt's.
	getReplica(ctx context.Context, ref slotRef) (*corev1.Pod, error)
	// scaleUps is what the autoscaler last said about each of pods, the
	// run's pods that wait for a machine, by pod UID: from the pods'
	// Events, or from memory. It never fails and is bounded: what cannot
	// be read is left out.
	scaleUps(ctx context.Context, pods []*corev1.Pod, now time.Time) map[types.UID]scaleUp
	// coordStatus reads the run's state from the coordinator, bounded by
	// the client's own timeout: failures are counted with it.
	coordStatus(ctx context.Context) (coordapi.RunStatus, bool, error)
	// progressStatus is coordStatus bounded by the short progress timeout:
	// for numbers in status, which nothing waits for.
	progressStatus(ctx context.Context) (coordapi.RunStatus, bool, error)
	// updateStatus writes run's status, failing on a stale resourceVersion;
	// on success run carries the stored object.
	updateStatus(ctx context.Context, run *v1alpha1.Run) error
	// freshRun reads the run straight from the API server; nil when it is
	// gone.
	freshRun(ctx context.Context) (*v1alpha1.Run, error)
	// evict tells the coordinator the run is over and, with e, when its
	// data is due.
	evict(ctx context.Context, e *coord.Ended) error
	createPod(ctx context.Context, run *v1alpha1.Run, ref podRef) error
	// createReplica creates the pod of a replica slot attempt.
	createReplica(ctx context.Context, run *v1alpha1.Run, ref slotRef) error
	// missingConfigMap reads the run's ConfigMap straight from the API
	// server when the run needs one (a node has a config) and returns its
	// name when it does not exist, is being deleted or is not the run's;
	// "" otherwise.
	missingConfigMap(ctx context.Context) (string, error)
	deletePod(ctx context.Context, pod *corev1.Pod) error
	event(run *v1alpha1.Run, ev runEvent)
	// restarted counts the restarts a status write just recorded.
	restarted(run *v1alpha1.Run, rs []restartRecord)
	// lastProgressRead is when this operator last read the run's progress
	// in a pass that went through; zero when it did not. It is memory:
	// lost when the operator restarts.
	lastProgressRead() time.Time
	markProgressRead(at time.Time)
	// finalProgressDone reports whether the final progress of the
	// (terminal) run is settled: read and stored, or given up on;
	// markFinalProgress records that it is. Memory, like lastProgressRead.
	finalProgressDone() bool
	markFinalProgress()
	// finalReadGivenUp is when a pass first went on to release the run
	// without a final read, past finalReadBound; zero when none did.
	// markFinalReadGivenUp records it. Memory too.
	finalReadGivenUp() time.Time
	markFinalReadGivenUp(at time.Time)
	// progressBlockedUntil is the shared breaker: no progress of a Running
	// run is read before it. finalReadBlockedUntil is the same for the final
	// read of an ended run, which waits progressBase at most.
	// blockProgress moves both for a call that failed at at: Running runs
	// wait pause from then.
	progressBlockedUntil() time.Time
	finalReadBlockedUntil() time.Time
	blockProgress(at time.Time, pause time.Duration)
	// jitter is a random duration in [0, max).
	jitter(max time.Duration) time.Duration
	// reportReplicaFailure tells the coordinator that the pod of a replica
	// slot attempt ended with a failure that counts; charged is whether it
	// charged the batch the pod held. start: the pod's worker failed
	// before it was ready, which is never charged. Safe to repeat.
	reportReplicaFailure(ctx context.Context, node string, slot, attempt, exitCode int, message string, start bool) (charged bool, err error)
}

// supervisePass is one pass over a Running run. Its order of acting:
//
//  1. Observe: the pods (from the cache, with the newest attempt of each
//     active node confirmed straight from the API server when the cache
//     lacks it), the Events of pods that wait for a machine (rationed, for
//     their message only: scaleup.go), and the coordinator only when a
//     failed attempt's progress is needed.
//  2. Decide (supervise), entirely in memory. Only a pass with nothing
//     else to decide (status unchanged, nothing to create or delete, no
//     coordinator read needed) reads progress, when it is due and the
//     breaker allows, and puts it into the new status (progress.Apply). A
//     pass with a decision writes it without waiting for the coordinator;
//     progress comes in a later pass. A progress read is bounded by the
//     short progress timeout; a failed one leaves the numbers, trips the
//     shared breaker and delays nothing. The read a failure is counted
//     with is bounded only by the client's timeout, and is skipped when
//     the failure's settle time has passed or the run fails anyway.
//  3. Write status once. Its resourceVersion check is what proves the
//     pass's view of the Run current: a stale pass fails here and acts on
//     nothing. A pass whose write fails does not record its read as made
//     (markProgressRead), so the next pass may read again.
//  4. Create the pods of the attempts that write recorded. Failed creates
//     are decided on (afterCreates) and written in a second update, made on
//     the object the first one returned.
//  5. Delete pods. A pass that wrote nothing first proves its view current
//     by reading the Run straight from the API server.
func supervisePass(ctx context.Context, w passWorld, run *v1alpha1.Run, now func() time.Time, lim limits) (ctrl.Result, error) {
	pods, err := w.listPods(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	for _, ref := range missingNewest(run.Status, pods) {
		p, err := w.getPod(ctx, ref.node, ref.attempt)
		if err != nil {
			return ctrl.Result{}, err
		}
		if p != nil {
			pods[ref.node] = append(pods[ref.node], attemptPod{attempt: ref.attempt, pod: p})
		}
	}
	for _, ref := range missingNewestReplicas(run.Status, pods) {
		p, err := w.getReplica(ctx, ref)
		if err != nil {
			return ctrl.Result{}, err
		}
		if p != nil {
			pods[ref.node] = append(pods[ref.node], attemptPod{attempt: ref.attempt, pod: p})
		}
	}
	obs := observation{now: now(), pods: pods, blocked: w.progressBlockedUntil()}
	obs.scaleUps = w.scaleUps(ctx, unscheduledPods(pods), obs.now)
	d := supervise(run, obs, lim)
	read := func(get func(context.Context) (coordapi.RunStatus, bool, error)) {
		st, found, err := get(ctx)
		obs.coord = coordView{read: true, status: st, found: found, err: err}
		if err != nil {
			w.blockProgress(obs.now, lim.progressInterval)
			obs.blocked = w.progressBlockedUntil()
		}
	}
	// asked: this pass made a call that a progress read must not follow
	// (a reading, or a report that was not answered 409).
	asked := false
	// Each round answers what the decision asked for: a replica failure is
	// reported first, and its recording may then need the reading.
	for range 4 {
		if !d.needCoord && len(d.needCharge) == 0 {
			break
		}
		if len(d.needCharge) > 0 {
			if obs.charges == nil {
				obs.charges = map[slotRef]chargeAnswer{}
			}
			answers, tripped := reportCharges(ctx, w, d.needCharge, lim)
			for ref, a := range answers {
				obs.charges[ref] = a
				if !errors.Is(a.err, coord.ErrReplicaConnected) {
					asked = true
				}
			}
			if tripped {
				// The coordinator is unwell: trip the breaker; the reports
				// not made wait for it.
				w.blockProgress(obs.now, lim.progressInterval)
				obs.blocked = w.progressBlockedUntil()
			}
		}
		if d.needCoord && !obs.coord.read {
			// Failure accounting reads regardless of the breaker, and is not
			// cut short by the progress timeout.
			asked = true
			read(w.coordStatus)
		}
		d = supervise(run, obs, lim)
	}
	if !asked && progressDue(run, d, w, obs.now, lim.progressInterval) {
		read(w.progressStatus)
		if obs.coord.err == nil && (coordFinishes(run.Status, obs.coord) || activeParallel(run.Status) ||
			obs.coord.status.Waiting != roomMessage(run.Status)) {
			// The reading may complete, scale or fail a parallel node, or
			// say that the run waits for room or does so no more: decide
			// with it.
			d = supervise(run, obs, lim)
		}
	}
	if len(d.surplus) > 0 {
		// Surplus pods are chosen on the cache, which may not show a
		// deletion asked for moments ago: read the live replica pods of
		// those nodes straight from the API server and choose again.
		if err := freshReplicas(ctx, w, d.status, d.surplus, obs.pods); err != nil {
			return ctrl.Result{}, err
		}
		d = supervise(run, obs, lim)
	}
	if obs.coord.read && obs.coord.err == nil && obs.coord.found {
		d.status = progress.Apply(d.status, obs.coord.status, obs.now)
	}
	if len(d.creates) > 0 || len(d.replicaCreates) > 0 {
		// Only the start sequence creates the ConfigMap, and a pod without
		// it waits for its volume for ever: fail the run instead. Checked
		// only when a pod is about to be created.
		name, err := w.missingConfigMap(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		if name != "" {
			d = withoutConfigMap(run, d, obs, name, lim)
		}
	}

	wrote := false
	if !equality.Semantic.DeepEqual(run.Status, d.status) {
		run.Status = d.status
		if err := w.updateStatus(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
		wrote = true
		w.restarted(run, d.restarts)
	}
	if obs.coord.read {
		w.markProgressRead(obs.now)
	}
	if d.halt {
		return ctrl.Result{}, fmt.Errorf("run %s/%s: %s", run.Namespace, run.Name, d.status.Message)
	}
	for _, ev := range d.events {
		w.event(run, ev)
	}

	if !wrote {
		// Every create comes with the status write recording its attempt;
		// without that write there is nothing to create.
		d.creates, d.replicaCreates = nil, nil
	}
	var failures []createFailure
	for _, c := range d.creates {
		if err := w.createPod(ctx, run, c); err != nil {
			failures = append(failures, describeCreateError(c, err))
		}
	}
	for _, c := range d.replicaCreates {
		if err := w.createReplica(ctx, run, c); err != nil {
			f := describeCreateError(podRef{c.node, c.attempt}, err)
			f.replica = &c
			failures = append(failures, f)
		}
	}
	if len(failures) > 0 {
		after := afterCreates(run, failures, obs, lim)
		if !equality.Semantic.DeepEqual(run.Status, after.status) {
			run.Status = after.status
			if err := w.updateStatus(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
			w.restarted(run, after.restarts)
		}
		for _, ev := range after.events {
			w.event(run, ev)
		}
		d.status = after.status
		d.deletes = append(d.deletes, after.deletes...)
		if after.requeue > 0 {
			d.requeueIn(after.requeue)
		}
	}

	if len(d.deletes) > 0 && !wrote {
		fresh, err := w.freshRun(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		if fresh == nil || fresh.ResourceVersion != run.ResourceVersion {
			// The view was stale; the newer version's watch event brings
			// the run back.
			return ctrl.Result{RequeueAfter: settlePoll}, nil
		}
	}
	var errs []error
	for _, p := range d.deletes {
		if err := w.deletePod(ctx, p); err != nil {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	if terminal(d.status.Phase) {
		return ctrl.Result{RequeueAfter: windDownAfter}, nil
	}
	next := progressDueAt(d.status, w.lastProgressRead(), lim.progressInterval)
	if b := w.progressBlockedUntil(); b.After(next) {
		next = b
	}
	d.requeueIn(next.Sub(obs.now))
	return ctrl.Result{RequeueAfter: d.requeue}, nil
}

// The bounds of the replica failure reports of one pass: at most
// reportConcurrency at once, and none started once reportBudget has passed
// since the first (limits.reportBudget; each call keeps its own deadline,
// and the coordinator may take seconds to store a record).
const (
	reportConcurrency   = 8
	DefaultReportBudget = 10 * time.Second
)

// errReportDeferred answers a replica failure this pass did not report: the
// budget was spent, or the coordinator failed another report first. It is
// reported in a later pass.
var errReportDeferred = errors.New("reporting the failure is deferred to a later pass")

// reportCharges reports reqs to the coordinator, reportConcurrency at a
// time, starting none once the budget has passed or a report failed other
// than with a 409 (tripped). Every ref gets an answer; the ones not asked
// get errReportDeferred. A panic of a call is raised again here.
func reportCharges(ctx context.Context, w passWorld, reqs []chargeRequest, lim limits) (map[slotRef]chargeAnswer, bool) {
	budget := lim.reportBudget
	if budget <= 0 {
		budget = DefaultReportBudget
	}
	start := time.Now()
	var (
		mu       sync.Mutex
		answers  = map[slotRef]chargeAnswer{}
		tripped  bool
		panicked any
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, reportConcurrency)
	for _, c := range reqs {
		sem <- struct{}{}
		mu.Lock()
		stop := tripped || panicked != nil || time.Since(start) >= budget
		mu.Unlock()
		if stop {
			<-sem
			break
		}
		wg.Add(1)
		go func(c chargeRequest) {
			defer wg.Done()
			defer func() { <-sem }()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					panicked = r
					mu.Unlock()
				}
			}()
			charged, err := w.reportReplicaFailure(ctx, c.ref.node, c.ref.slot, c.ref.attempt, c.exitCode, c.message, c.start)
			mu.Lock()
			defer mu.Unlock()
			answers[c.ref] = chargeAnswer{charged: charged, err: err}
			// A 409 or a 4xx answers this report only (a live session, a
			// refused request, no room for this run), not a sick coordinator: the breaker shared
			// by every run is left alone, and the slot asks again later
			// (recordSlotEnding).
			if err != nil && !errors.Is(err, coord.ErrReplicaConnected) &&
				!errors.Is(err, coordapi.ErrRejected) && !errors.Is(err, coord.ErrNoRoom) {
				tripped = true
			}
		}(c)
	}
	wg.Wait()
	if panicked != nil {
		panic(panicked)
	}
	for _, c := range reqs {
		if _, ok := answers[c.ref]; !ok {
			answers[c.ref] = chargeAnswer{err: errReportDeferred}
		}
	}
	return answers, tripped
}

// freshReplicas replaces, in pods, the pods of the live slots of the nodes
// of surplus with what the API server holds now (none when gone).
func freshReplicas(ctx context.Context, w passWorld, st v1alpha1.RunStatus, surplus []*corev1.Pod, pods map[string][]attemptPod) error {
	nodes := map[string]bool{}
	for _, p := range surplus {
		nodes[p.Labels[names.LabelNode]] = true
	}
	for _, node := range sortedKeys(nodes) {
		ns := nodeOf(st, node)
		if ns == nil {
			continue
		}
		for i := range ns.Slots {
			s := &ns.Slots[i]
			if !slotLive(s) {
				continue
			}
			ref := slotRef{node, i, int(s.Attempt)}
			p, err := w.getReplica(ctx, ref)
			if err != nil {
				return err
			}
			pods[node] = slices.DeleteFunc(pods[node], func(ap attemptPod) bool {
				slot, replica, ok := podSlot(ap.pod)
				return replica && ok && slot == i && ap.attempt == ref.attempt
			})
			if p != nil {
				pods[node] = append(pods[node], attemptPod{attempt: ref.attempt, pod: p})
			}
		}
	}
	return nil
}

// activeParallel reports whether st has a parallel node that is neither
// succeeded nor failed.
func activeParallel(st v1alpha1.RunStatus) bool {
	return slices.ContainsFunc(st.Nodes, func(ns v1alpha1.NodeStatus) bool {
		return ns.Phase != v1alpha1.NodeSucceeded && ns.Phase != v1alpha1.NodeFailed && parallelOf(st, ns.ID) != nil
	})
}

// progressDue reports whether a pass that decided d reads the run's
// progress: d decides nothing (status unchanged, nothing to create or
// delete, the run stays Running), the read is due and the breaker allows
// it. A run this operator has not read yet (it just started, or restarted)
// is first due at a random offset within one interval, so that many runs
// do not read in one burst.
func progressDue(run *v1alpha1.Run, d decision, w passWorld, now time.Time, interval time.Duration) bool {
	last := w.lastProgressRead()
	if last.IsZero() {
		last = now.Add(w.jitter(interval) - interval)
		w.markProgressRead(last)
	}
	quiet := !d.halt && len(d.creates) == 0 && len(d.replicaCreates) == 0 && len(d.deletes) == 0 && !terminal(d.status.Phase) &&
		equality.Semantic.DeepEqual(run.Status, d.status)
	return quiet && !now.Before(progressDueAt(run.Status, last, interval)) && !now.Before(w.progressBlockedUntil())
}

// withoutConfigMap turns decision d, which would create pods, into the
// failure of the run because its ConfigMap name is missing: the attempts d
// was about to start are not recorded, nothing is created, and the
// unfinished pods are deleted.
func withoutConfigMap(run *v1alpha1.Run, d decision, obs observation, name string, lim limits) decision {
	restore := func(node string) {
		if ns, before := nodeOf(d.status, node), nodeOf(run.Status, node); ns != nil && before != nil {
			*ns = *before.DeepCopy()
		}
	}
	for _, ref := range d.creates {
		restore(ref.node)
	}
	for _, ref := range d.replicaCreates {
		restore(ref.node)
	}
	// The run ends in this pass: no ending is answered with a new attempt.
	d.restarts = nil
	d.creates, d.replicaCreates = nil, nil
	msg := fmt.Sprintf("ConfigMap %s, which holds the node configs, is missing; it is created only at start, so no pod can run", name)
	d.status.Phase, d.status.Message = v1alpha1.RunFailed, msg
	t := metav1.NewTime(obs.now)
	d.status.CompletionTime = &t
	d.events = append(d.events, runEvent{corev1.EventTypeWarning, reasonRunFailed, msg})
	stampNodeEnds(&d.status, obs.now)
	d.requeue = 0
	d.deletes = append(unfinishedPods(obs.pods), prunable(obs.pods, lim.keepFinished)...)
	return d
}

// podSecurityViolation is the phrase of the Pod Security admission
// plugin's refusal ("pods \"x\" is forbidden: violates PodSecurity
// \"restricted:latest\": <violations>"). A pod refused with it can never be
// created, unlike one refused as Forbidden for another reason (an exceeded
// quota), which may succeed later.
const podSecurityViolation = "violates PodSecurity"

// describeCreateError turns a failed pod create into what afterCreates
// needs, from stable inputs only: what keeps the pod from being built (from
// the frozen status), the rejected fields of an invalid pod, the violations
// of a pod refused by Pod Security admission (the same for the same pod),
// else the kind of failure, never the error text.
func describeCreateError(ref podRef, err error) createFailure {
	f := createFailure{ref: ref}
	var foreign *foreignPodError
	var unbuildable *buildPodError
	switch {
	case errors.As(err, &unbuildable):
		f.unbuildable = unbuildable.Error()
	case errors.As(err, &foreign):
		f.reason = foreign.Error()
	case apierrors.IsInvalid(err):
		f.invalid = invalidFields(err)
	case apierrors.IsForbidden(err) && strings.Contains(err.Error(), podSecurityViolation):
		msg := err.Error()
		f.policy = msg[strings.Index(msg, podSecurityViolation):]
	case apierrors.ReasonForError(err) != metav1.StatusReasonUnknown:
		f.reason = "the API server answered " + string(apierrors.ReasonForError(err))
	default:
		f.reason = "the API server could not be reached"
	}
	return f
}

// invalidFields are the sorted field paths of an Invalid error's causes.
func invalidFields(err error) []string {
	var fields []string
	var status apierrors.APIStatus
	if errors.As(err, &status) && status.Status().Details != nil {
		for _, c := range status.Status().Details.Causes {
			if c.Field != "" && !slices.Contains(fields, c.Field) {
				fields = append(fields, c.Field)
			}
		}
	}
	if len(fields) == 0 {
		return []string{"(no field named)"}
	}
	slices.Sort(fields)
	return fields
}

// missingNewest are the newest attempts of the active nodes whose pods the
// listing lacks: a pod created moments ago may not be in the cache yet and
// must not be taken for a pod gone. Parallel nodes are left to
// missingNewestReplicas.
func missingNewest(st v1alpha1.RunStatus, pods map[string][]attemptPod) []podRef {
	var out []podRef
	for _, ns := range st.Nodes {
		if ns.Phase == v1alpha1.NodeSucceeded || ns.Phase == v1alpha1.NodeFailed || parallelOf(st, ns.ID) != nil {
			continue
		}
		var own []attemptPod
		for _, p := range pods[ns.ID] {
			if _, replica, _ := podSlot(p.pod); !replica {
				own = append(own, p)
			}
		}
		newest := int(ns.Attempt)
		for _, p := range own {
			newest = max(newest, p.attempt)
		}
		if newest == 0 || slices.ContainsFunc(own, func(p attemptPod) bool { return p.attempt == newest }) {
			continue
		}
		out = append(out, podRef{ns.ID, newest})
	}
	return out
}

// finalReadBound is how long after its end a run's release waits for the
// final progress read while that read cannot be made (the breaker is open)
// or fails. It is below historyHeartbeat, after which the final record no
// longer waits for the release, by more than a read's timeout.
const finalReadBound = 30 * time.Second

// windDownPass is a pass over a terminal run: delete its pods that still
// run (the pass that stored the phase may have died first) and prune
// finished ones, read the run's final progress and write it if it changed,
// then, when the frozen spec sets afterEnd, record when its data is due
// (status.retention.deleteAfter, decided once by deleteAfterOf and written
// before the first release call; without afterEnd nothing is recorded and
// the data is kept), tell the coordinator the run is over, with that time
// or as kept (endedOf), and record
// status.coordinatorReleased once it has answered. The phase was stored
// before, so the coordinator refuses the run's pods from then on; a failed
// release is repeated (the error requeues the run) and names the recorded
// due time each time.
//
// A released run is never read again, so it is released only once its
// final progress is settled: the numbers of the last read are stored (or
// change nothing), or the coordinator does not know the run. A write that
// conflicts fails the pass, and the next one reads again. While the breaker
// is open (finalReadBlockedUntil), or when the read fails or passes the short timeout, the pass
// asks to be run again, until finalReadBound after the run's end: then the
// run is released with the numbers it has, and one line is logged. The
// numbers are given up on only once that release is answered: while it
// fails, each pass reads again first, waiting for the breaker (for at most
// finalHoldMax in all), so that a coordinator that comes back is asked
// before it drops the run.
//
// It works from the run read straight from the API server: a terminal
// phase never changes, and the cache may not have this operator's own
// write of the release flag yet.
func windDownPass(ctx context.Context, w passWorld, now func() time.Time, lim limits) (ctrl.Result, error) {
	run, err := w.freshRun(ctx)
	if err != nil || run == nil || run.DeletionTimestamp != nil {
		return ctrl.Result{}, err
	}
	pods, err := w.listPods(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	var errs []error
	for _, p := range wrapUp(pods, lim) {
		if err := w.deletePod(ctx, p); err != nil {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	if run.Status.CoordinatorReleased {
		return ctrl.Result{}, nil
	}
	// The due time is decided once and stored before the first release
	// call, so that every later try, after a failed call or an operator
	// restart, names the same time (a failed status write makes no call);
	// the write of the final progress, when there is one, carries it. A
	// deleteAfter already in status, decided by an earlier try or written
	// by a person to postpone the deletion, is never replaced. A run whose
	// spec sets no afterEnd is kept: nothing is recorded.
	unrecorded := afterEndSet(run) && (run.Status.Retention == nil || run.Status.Retention.DeleteAfter == nil)
	if unrecorded {
		if run.Status.Retention == nil {
			run.Status.Retention = &v1alpha1.RetentionStatus{}
		}
		run.Status.Retention.DeleteAfter = &metav1.Time{Time: deleteAfterOf(run, now())}
	}
	givenUp := false
	if !w.finalProgressDone() {
		t := now()
		var unread error // why there is no reading
		if t.Before(w.finalReadBlockedUntil()) {
			unread = errProgressPaused
		} else {
			st, found, err := w.progressStatus(ctx)
			switch {
			case err != nil:
				unread = err
				w.blockProgress(t, lim.progressInterval)
			case found:
				if p := progress.Apply(run.Status, st, t); !equality.Semantic.DeepEqual(run.Status, p) {
					run.Status = p
					if err := w.updateStatus(ctx, run); err != nil {
						return ctrl.Result{}, err // not settled: read again
					}
					unrecorded = false
				}
			case !allSealed(run.Status):
				log.FromContext(ctx).Info("the coordinator does not know the ended run, whose ports are not all sealed in status: its last port numbers may be missing",
					"namespace", run.Namespace, "run", run.Name, "uid", string(run.UID))
			}
		}
		if unread != nil {
			bound, since := endOf(run).Add(finalReadBound), w.finalReadGivenUp()
			if !since.IsZero() && unread == errProgressPaused {
				// A release failed since: not tried again before a read.
				bound = since.Add(finalHoldMax)
			}
			if t.Before(bound) {
				next := bound
				if b := w.finalReadBlockedUntil(); b.Before(next) {
					next = b
				}
				return ctrl.Result{RequeueAfter: max(next.Sub(now()), time.Millisecond)}, nil
			}
			givenUp = true
			if since.IsZero() {
				w.markFinalReadGivenUp(t)
				log.FromContext(ctx).Info("releasing the run without its last port numbers, unless it can still be read before the release succeeds: the coordinator could not be asked for them",
					"namespace", run.Namespace, "run", run.Name, "ended", endOf(run).UTC().Format(time.RFC3339), "reason", unread.Error())
			}
		}
		if !givenUp {
			w.markFinalProgress()
		}
	}
	if unrecorded {
		if err := w.updateStatus(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}
	e := endedOf(run)
	if err := w.evict(ctx, e); err != nil {
		return ctrl.Result{}, fmt.Errorf("run %s/%s: releasing it in the coordinator: %w", run.Namespace, run.Name, err)
	}
	if givenUp {
		w.markFinalProgress()
	}
	run.Status.CoordinatorReleased = true
	return ctrl.Result{}, w.updateStatus(ctx, run)
}

// allSealed reports whether st shows every output port of every node that
// ran as sealed.
func allSealed(st v1alpha1.RunStatus) bool {
	for _, ns := range st.Nodes {
		rn := progress.ResolvedNode(st, ns.ID)
		if rn == nil || ns.Attempt == 0 {
			continue
		}
		for _, o := range rn.Outputs {
			if !slices.ContainsFunc(ns.Ports, func(p v1alpha1.PortStatus) bool { return p.Name == o.Name && p.Sealed }) {
				return false
			}
		}
	}
	return true
}

// errProgressPaused is why a final read is not made while the breaker is
// open.
var errProgressPaused = errors.New("progress reads are paused after a failed one")

// endOf is when the run ended: status.completionTime; a run without one
// (none is stored without one) counts from its start, else its creation.
func endOf(run *v1alpha1.Run) time.Time {
	switch st := run.Status; {
	case st.CompletionTime != nil:
		return st.CompletionTime.Time
	case st.StartTime != nil:
		return st.StartTime.Time
	}
	return run.CreationTimestamp.Time
}

// afterEndSet reports whether the run's frozen spec sets retention.afterEnd:
// only then is the run's data ever deleted (unset: kept until retention
// policies, which come later).
func afterEndSet(run *v1alpha1.Run) bool {
	ps := run.Status.PipelineSpec
	return ps != nil && ps.Retention != nil && ps.Retention.AfterEnd != nil
}

// deleteAfterOf is when the data of the terminal run, whose frozen spec
// sets afterEnd (afterEndSet), released for the first time at now, is due
// (ruling P27): max(the run's end, now) + afterEnd of the frozen spec's
// retention (0 is honoured and means now), rounded up to the second, which is
// all status keeps, so that the recorded deleteAfter is never before the
// coordinator's. Counting from the first release keeps a run released
// long after it ended (its namespace was not ready for days, say) for
// afterEnd, instead of filing it under a time already past; a run released
// at once is due afterEnd after its completion, give or take the seconds
// the release took.
func deleteAfterOf(run *v1alpha1.Run, now time.Time) time.Time {
	var after time.Duration
	if afterEndSet(run) {
		after = max(run.Status.PipelineSpec.Retention.AfterEnd.Duration, 0)
	}
	due := endOf(run)
	if now.After(due) {
		due = now
	}
	due = due.Add(after)
	if s := due.Truncate(time.Second); s.Before(due) {
		due = s.Add(time.Second)
	}
	return due.UTC()
}

// endedOf is what the release of the terminal run tells the coordinator:
// its end and, when the frozen spec sets afterEnd, Explicit with the
// deleteAfter recorded in its status (by deleteAfterOf before the first
// release, or by a person), so that a repeated release names the same
// time. Without afterEnd the run is kept: no deleteAfter, whatever an
// earlier version or a person recorded.
func endedOf(run *v1alpha1.Run) *coord.Ended {
	e := &coord.Ended{Run: run.Name, Phase: string(run.Status.Phase), EndedAt: endOf(run).UTC()}
	if afterEndSet(run) {
		e.Explicit, e.DeleteAfter = true, run.Status.Retention.DeleteAfter.Time.UTC()
	}
	return e
}
