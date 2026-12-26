package operator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/time/rate"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
)

// Reasons of a Queue's Ready condition. maxConcurrent 0 (paused) is Ready.
const (
	reasonQueueReady             = "Ready"
	reasonNotEnrolled            = "NotEnrolled"
	reasonNoAccess               = "NoAccess"
	reasonNoPipeline             = "NoPipeline"
	reasonPipelineInvalid        = "PipelineInvalid"
	reasonCoordinatorUnavailable = "CoordinatorUnavailable"
	reasonRunNameTaken           = "RunNameTaken"
)

// Reasons of the Events the dispatcher emits on a Queue.
const (
	eventNothingToReport = "NothingToReport"
	eventRunNotReported  = "RunNotReported"
	eventRunNameTaken    = "RunNameTaken"
	queueEventAction     = "Dispatch"
)

const (
	// defaultQueuePoll is QueueReconciler.Poll when zero.
	defaultQueuePoll = 2 * time.Second
	// notReadyRequeue is when a Queue that is not Ready for a reason no
	// event announces the end of is looked at again.
	notReadyRequeue = 30 * time.Second
	// syncingRequeue is when a Queue of a namespace whose cache is still
	// syncing is looked at again.
	syncingRequeue = time.Second
	// maxLeasePerPass is the most attempts one pass leases. The coordinator
	// starts leased items one at a time, about six store calls each, within
	// the lease call's bound (coordapi's leaseTimeout, 60 s): 10 keep a
	// lease well inside it on a slow bucket.
	maxLeasePerPass = 10
	// fullLeaseRequeue is when a pass that leased maxLeasePerPass and still
	// has a free slot is repeated: at once, not after the poll interval.
	fullLeaseRequeue = time.Millisecond
	// maxRunningPages is the most pages of attempts in flight one recovery
	// reads (100,000 attempts at 100 a page), lest a coordinator that never
	// ends the list spin a pass for ever.
	maxRunningPages = 1000
	// The bounds of the retry backoff of a failed pass.
	queueBackoffMin = 50 * time.Millisecond
	queueBackoffMax = time.Minute
)

// QueueReconciler is the dispatcher: for each Queue it leases due items
// from the coordinator, creates one Run per leased attempt, and reports
// each ended Run back with what follows from the queue's settings.
type QueueReconciler struct {
	client.Client
	Queues coordapi.QueueClient
	// Projects tells which namespaces are enrolled; SetupWithManager
	// requires it. Nil, for a reconciler driven by hand, counts every
	// namespace as ready.
	Projects *Projects
	// Poll is how often a Queue with a free slot is asked for work; zero
	// means 2 s.
	Poll time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Metrics records the operator's metrics; nil records none.
	Metrics *Metrics
	// Recorder emits Events on Queues; nil means the manager's.
	Recorder events.EventRecorder
	// StartCheck is how often, until the controller runs, SetupWithManager's
	// Runnable checks whether Queues are servable; zero means 10 s.
	StartCheck time.Duration

	// apiReader reads straight from the API server; set by
	// SetupWithManager, nil means the embedded client.
	apiReader client.Reader

	mu sync.Mutex
	// warned holds, by Run UID, the one-time Warnings emitted about a Run
	// in this process; an entry goes when the Run is released for good or
	// seen gone (runsNamed).
	warned map[types.UID]*warnedRun
	// finished holds, by Run UID, what a Finish that answered nil decided
	// (a final state, or "" for a retry) until the Run is released or seen
	// gone (runsNamed): a failed mark or release is repeated with that
	// decision. In memory: a new process asks Finish again.
	finished map[types.UID]finishedRun
	// holds holds, by Queue UID, until when a Queue whose last create of a
	// Run failed for a reason only a create can clear (NoAccess,
	// RunNameTaken) leases nothing and keeps its condition. In memory: a
	// restarted operator tries once more at once.
	holds map[types.UID]time.Time
	// memos holds, by Queue UID, what the passes over that Queue remember
	// (queueMemo); its size is the number of Queues the dispatcher knows.
	memos map[types.UID]*queueMemo
}

// SetupWithManager registers the dispatcher with mgr, reconciling up to
// concurrency Queues at once. The controller is not built here: a
// leader-elected Runnable (newQueueStarter, queue_start.go) builds and starts
// it once Queues are servable (the Queue kind is known and the operator
// may list Queues), so that an operator whose deploy/base is old still
// becomes ready and reconciles Runs. It watches Queues, the Runs they own,
// and Pipelines (a Queue waiting for its pipeline starts once it appears or
// is fixed).
func (r *QueueReconciler) SetupWithManager(mgr ctrl.Manager, concurrency int) error {
	if r.Projects == nil {
		return errors.New("operator: the Queue controller needs Projects")
	}
	if r.Queues == nil {
		return errors.New("operator: the Queue controller needs a queue client")
	}
	if r.Poll < 0 {
		return fmt.Errorf("operator: queue poll interval %s is negative", r.Poll)
	}
	if r.StartCheck < 0 {
		return fmt.Errorf("operator: queue start check interval %s is negative", r.StartCheck)
	}
	r.apiReader = mgr.GetAPIReader()
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(names.OperatorName)
	}
	return mgr.Add(newQueueStarter(mgr, r, concurrency))
}

// newController builds the dispatcher's controller, not registered with
// mgr: its gatedStarter starts it, and builds a new one should it fail to
// start. Its options follow mgr's controller defaults (the cache sync
// timeout among them); name validation is skipped, since a rebuilt
// controller has the same name.
func (r *QueueReconciler) newController(mgr ctrl.Manager, concurrency int) (controller.Controller, error) {
	limiter := workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](queueBackoffMin, queueBackoffMax),
		&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(rate.Limit(queueQPS), queueBurst)},
	)
	skip := true
	opts := controller.Options{Reconciler: r, MaxConcurrentReconciles: concurrency, RateLimiter: limiter, SkipNameValidation: &skip}
	opts.DefaultFromConfig(mgr.GetControllerOptions())
	logger := mgr.GetLogger().WithValues("controller", queueControllerName, "controllerGroup", v1alpha1.GroupVersion.Group, "controllerKind", queueKind)
	opts.LogConstructor = func(req *reconcile.Request) logr.Logger {
		if req == nil {
			return logger
		}
		return logger.WithValues(queueKind, req.String(), "namespace", req.Namespace, "name", req.Name)
	}
	c, err := controller.NewUnmanaged(queueControllerName, opts)
	if err != nil {
		return nil, err
	}
	ca := mgr.GetCache()
	for _, src := range []source.Source{
		source.Kind[client.Object](ca, &v1alpha1.Queue{}, &handler.EnqueueRequestForObject{}),
		source.Kind[client.Object](ca, &v1alpha1.Run{},
			handler.EnqueueRequestForOwner(mgr.GetScheme(), mgr.GetRESTMapper(), &v1alpha1.Queue{}, handler.OnlyControllerOwner()),
			runEndingChanged()),
		source.Kind[client.Object](ca, &v1alpha1.Pipeline{}, handler.EnqueueRequestsFromMapFunc(r.queuesOfPipeline)),
	} {
		if err := c.Watch(src); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// runEndingChanged passes the Run events a dispatcher acts on: creation,
// deletion, and a change of phase, deletion timestamp, finalizers or
// status.history.finalRecorded; not the progress writes of a Run in
// progress.
func runEndingChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		o, ok1 := e.ObjectOld.(*v1alpha1.Run)
		n, ok2 := e.ObjectNew.(*v1alpha1.Run)
		if !ok1 || !ok2 {
			return true
		}
		return o.Status.Phase != n.Status.Phase ||
			(o.DeletionTimestamp == nil) != (n.DeletionTimestamp == nil) ||
			len(o.Finalizers) != len(n.Finalizers) ||
			finalRecorded(o) != finalRecorded(n)
	}}
}

// queuesOfPipeline maps a Pipeline to the Queues of its namespace that
// name it. ctx descends from the run of the controller whose handler
// calls it: a handler left on the shared Pipeline informer by a start
// that failed (controller-runtime never removes it) sees ctx ended and
// reads nothing, since a cached List of Queues would create a Queue
// informer again, which without the rights never syncs and keeps
// readiness failing.
func (r *QueueReconciler) queuesOfPipeline(ctx context.Context, obj client.Object) []reconcile.Request {
	if ctx.Err() != nil {
		return nil
	}
	var list v1alpha1.QueueList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "listing the queues of a pipeline", "namespace", obj.GetNamespace(), "pipeline", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for _, q := range list.Items {
		if q.Spec.PipelineRef != nil && q.Spec.PipelineRef.Name == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: q.Namespace, Name: q.Name}})
		}
	}
	return out
}

// readyState is a value of the Ready condition; an empty reason leaves the
// condition as it is.
type readyState struct {
	status metav1.ConditionStatus
	reason string
	msg    string
}

func notReady(reason, format string, args ...any) readyState {
	return readyState{status: metav1.ConditionFalse, reason: reason, msg: conditionMessage(fmt.Sprintf(format, args...))}
}

var isReady = readyState{status: metav1.ConditionTrue, reason: reasonQueueReady}

// Reconcile is one pass of the dispatcher over a Queue:
//  1. a Queue being deleted: its Runs are deleted and their finalizers
//     removed, then the Queue's; nothing else;
//  2. the Queue gets the dispatcher's finalizer;
//  3. its Runs are listed from the cache;
//  4. each Run that carries the finalizer and has ended is reported, and
//     its finalizer removed once there is nothing (more) to report; one
//     that has not ended and is older than itemTimeout is cancelled as
//     timed out; a released Run whose completion is older than keepRuns
//     and whose final record is stored in the run history is deleted;
//  5. the queue's counts are read and Queue.status written, at most once
//     per ProgressInterval and only when they changed (queue_status.go);
//  6. the Queue's readiness is decided; one that is not Ready waits;
//  7. recovery, when due (recoveryDue): every attempt the store says is in
//     flight and that has no Run holding the finalizer gets its Run;
//  8. the free slots (maxConcurrent − Runs still carrying the finalizer)
//     are leased, at most 10 (maxLeasePerPass), and a Run created per
//     leased attempt;
//  9. the pass is repeated at once when it leased 10 and a slot is still
//     free, after the poll interval while a slot is free, and anyway when
//     the next Run times out or expires, the counts are due, or the
//     periodic recovery is due.
//
// No Run is created while a pod of an earlier attempt of its item is
// alive (podsOfItem): the attempt stays in flight in the store and
// recovery creates its Run on a later pass. Every step is safe to repeat.
// A leased attempt whose Run could not be created stays in flight in the
// store with no Run until recovery creates it; nothing here keeps it in
// memory.
func (r *QueueReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var q v1alpha1.Queue
	if err := r.Get(ctx, req.NamespacedName, &q); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		r.dropMemos(req.NamespacedName)
		runs, err := r.runsNamed(ctx, req.Namespace, req.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
		var held []*v1alpha1.Run
		for _, run := range runs {
			if controllerutil.ContainsFinalizer(run, names.QueueFinalizer) {
				held = append(held, run)
			}
		}
		return ctrl.Result{}, r.releaseStrays(ctx, nil, req.Namespace, req.Name, held)
	}

	// Step 1.
	if q.DeletionTimestamp != nil {
		return ctrl.Result{}, r.deleteQueue(ctx, &q)
	}

	// Step 2.
	if !controllerutil.ContainsFinalizer(&q, names.QueueFinalizer) {
		orig := q.DeepCopy()
		controllerutil.AddFinalizer(&q, names.QueueFinalizer)
		if err := r.Patch(ctx, &q, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, err
		}
	}
	m, queues := r.memoOf(&q)
	defer func() { r.saveMemo(q.UID, m) }()

	// Step 3.
	named, err := r.runsNamed(ctx, q.Namespace, q.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	var runs, others []*v1alpha1.Run
	for _, run := range named {
		if run.Labels[names.LabelQueueUID] == string(q.UID) {
			runs = append(runs, run)
		} else if controllerutil.ContainsFinalizer(run, names.QueueFinalizer) {
			others = append(others, run)
		}
	}
	if err := r.releaseStrays(ctx, &q, q.Namespace, q.Name, others); err != nil {
		return ctrl.Result{}, err
	}

	// Step 4.
	s := settingsOf(&q)
	now := r.now()
	// held: the Runs that carry the finalizer and still hold a slot, by
	// name, with the attempt each says it is.
	held := map[string]runAttempt{}
	var due time.Time // the next timeout or expiry of a Run
	var reportErrs []error
	for _, run := range runs {
		if !controllerutil.ContainsFinalizer(run, names.QueueFinalizer) {
			if _, err := attemptOf(run); err != nil {
				// Hand-made: remembered while it exists, lest it be
				// warned about at every pass. Never deleted.
				r.warnOnce(&q, run, eventRunNotReported, "run %s carries the labels of queue %s but %v: it is never reported", run.Name, q.Name, err)
				continue
			}
			// Released for good: never reported again.
			r.forget(run.UID)
			at, err := r.cleanUp(ctx, s, run, now)
			reportErrs = append(reportErrs, err)
			due = earliest(due, at)
			continue
		}
		still, err := r.settle(ctx, &q, s, run)
		reportErrs = append(reportErrs, err)
		if !still {
			continue
		}
		if a, aerr := attemptOf(run); aerr == nil {
			held[run.Name] = a
		}
		at, err := r.timeOut(ctx, &q, s, run, now)
		reportErrs = append(reportErrs, err)
		due = earliest(due, at)
	}

	// Step 5.
	statusWait, err := r.refreshStatus(ctx, &q, &m, now, queues)
	reportErrs = append(reportErrs, err)
	reportErr := errors.Join(reportErrs...)
	waits := []time.Duration{statusWait}
	if !due.IsZero() {
		waits = append(waits, max(due.Sub(now), time.Millisecond))
	}

	// Step 6.
	ready, err := r.readiness(ctx, &q)
	if err != nil {
		return ctrl.Result{}, errors.Join(reportErr, err)
	}
	if ready.reason == "" { // the namespace's cache is syncing
		return ctrl.Result{RequeueAfter: syncingRequeue}, reportErr
	}
	if ready.status != metav1.ConditionTrue {
		if err := r.setReady(ctx, &q, ready); err != nil {
			return ctrl.Result{}, errors.Join(reportErr, err)
		}
		return ctrl.Result{RequeueAfter: soonest(append(waits, notReadyRequeue)...)}, reportErr
	}
	if left := r.held(q.UID); left > 0 {
		return ctrl.Result{RequeueAfter: soonest(append(waits, left)...)}, reportErr
	}

	// Step 7.
	var wait time.Duration
	recovered := 0
	if r.recoveryDue(&m, len(held), now) {
		res := r.recover(ctx, &q, s, held)
		m.recovered, m.recoverNext, m.mismatch, m.lastRecovery = true, false, 0, now
		recovered = res.created
		reportErr = errors.Join(reportErr, res.err)
		if res.err != nil || res.retry || res.ready.status != metav1.ConditionTrue {
			m.recoverNext = true
		}
		if res.waitPods {
			wait = overlapRequeue
		}
		if res.ready.status != metav1.ConditionTrue {
			r.hold(q.UID, res.wait)
			if err := r.setReady(ctx, &q, res.ready); err != nil {
				return ctrl.Result{}, errors.Join(reportErr, err)
			}
			if reportErr != nil {
				return ctrl.Result{}, reportErr
			}
			return ctrl.Result{RequeueAfter: soonest(append(waits, res.wait)...)}, nil
		}
	}
	if len(held)+recovered > 0 {
		waits = append(waits, max(m.lastRecovery.Add(r.recoveryEvery()).Sub(now), time.Millisecond))
	}

	// Step 8.
	free := s.maxConcurrent - len(held) - recovered
	if free <= 0 {
		if err := r.setReady(ctx, &q, ready); err != nil {
			return ctrl.Result{}, errors.Join(reportErr, err)
		}
		if reportErr != nil {
			return ctrl.Result{}, reportErr
		}
		return ctrl.Result{RequeueAfter: soonest(append(waits, wait)...)}, nil
	}
	leased, running, ready, lwait := r.lease(ctx, &q, min(free, maxLeasePerPass))
	if ready.status == metav1.ConditionTrue {
		r.Metrics.queueLeased(q.Namespace, q.Name)
		// Before this lease the store had running − leased attempts in
		// flight; the cache shows held + recovered Runs for them.
		if running != len(held)+recovered+len(leased) {
			m.mismatch++
		} else {
			m.mismatch = 0
		}
		res := r.createRuns(ctx, &q, s, leased)
		reportErr = errors.Join(reportErr, res.err)
		if res.err != nil || res.retry || res.ready.status != metav1.ConditionTrue {
			m.recoverNext = true
		}
		if res.waitPods {
			wait = overlapRequeue
		}
		if res.ready.status != metav1.ConditionTrue {
			ready, wait = res.ready, res.wait
			r.hold(q.UID, wait)
		}
	} else {
		// The lease may have been served and its answer lost.
		m.recoverNext = true
		wait = lwait
	}
	if err := r.setReady(ctx, &q, ready); err != nil {
		return ctrl.Result{}, errors.Join(reportErr, err)
	}
	if reportErr != nil {
		return ctrl.Result{}, reportErr
	}

	// Step 9.
	if wait == 0 && free > len(leased) {
		wait = QueuePollInterval(r.poll(), queues)
		if len(leased) == maxLeasePerPass {
			// More may be due: a large maxConcurrent fills without waiting
			// a poll interval per 10 items.
			wait = fullLeaseRequeue
		}
	}
	return ctrl.Result{RequeueAfter: soonest(append(waits, wait)...)}, nil
}

// recoveryDue says whether this pass reads the attempts in flight: on the
// Queue's first pass in this process; after a pass whose lease or create
// failed, or left an attempt waiting for pods to go; when the lease's
// count of attempts in flight differed from the Runs holding the
// finalizer on two passes in a row; and, while the queue has such Runs,
// every recoveryEvery (a Run that vanished while no slot was free, when
// no lease is asked for).
func (r *QueueReconciler) recoveryDue(m *queueMemo, held int, now time.Time) bool {
	return !m.recovered || m.recoverNext || m.mismatch >= 2 ||
		(held > 0 && !now.Before(m.lastRecovery.Add(r.recoveryEvery())))
}

// recoveryEvery is the period of the recovery of a queue with Runs: ten
// poll intervals, at least a minute.
func (r *QueueReconciler) recoveryEvery() time.Duration {
	return max(10*r.poll(), minRecoveryEvery)
}

// recover reads every page of the attempts in flight and creates the Run
// of each that has no Run holding the finalizer for that item, life and
// attempt, as the lease path does (createRuns).
func (r *QueueReconciler) recover(ctx context.Context, q *v1alpha1.Queue, s queueSettings, held map[string]runAttempt) createResult {
	var missing []queue.Attempt
	after, pages := "", 0
	for {
		ans, err := r.Queues.Running(ctx, q.Namespace, q.Name, string(q.UID), after)
		if err != nil {
			if !errors.Is(err, coord.ErrUnavailable) {
				log.FromContext(ctx).Error(err, "reading the attempts in flight")
			}
			// Nothing is created from a partial list; the lease path says
			// what the coordinator answers.
			return createResult{ready: isReady, retry: true}
		}
		for _, a := range ans.Attempts {
			h, ok := held[queue.RunName(q.Name, a.ID, a.Attempt)]
			if ok && h.id == a.ID && h.life == a.Life && h.attempt == a.Attempt {
				continue
			}
			missing = append(missing, a)
		}
		if ans.Next == "" || ans.Next == after {
			break
		}
		if pages++; pages >= maxRunningPages {
			log.FromContext(ctx).Error(nil, "the attempts in flight do not end after the most pages a recovery reads: the rest wait for the next recovery",
				"pages", pages)
			break
		}
		after = ans.Next
	}
	if len(missing) > 0 {
		log.FromContext(ctx).Info("recovering attempts in flight without a run", "count", len(missing))
	}
	return r.createRuns(ctx, q, s, missing)
}

// settle reports run, which carries the dispatcher's finalizer, if it has
// ended, and removes the finalizer once there is nothing (more) to report.
// still says whether run still holds a slot (it carries the finalizer).
func (r *QueueReconciler) settle(ctx context.Context, q *v1alpha1.Queue, s queueSettings, run *v1alpha1.Run) (still bool, err error) {
	a, err := attemptOf(run)
	if err != nil {
		r.warnOnce(q, run, eventRunNotReported, "run %s carries the labels of queue %s but %v: it is never reported", run.Name, q.Name, err)
		return false, r.removeRunFinalizer(ctx, run)
	}
	o, msg, ended := queueEnding(run)
	if !ended {
		return true, nil
	}
	if final, ok := r.finishedAs(run.UID); ok {
		// Finish answered nil to an earlier pass of this process: its
		// decision stands, not one made again from today's settings, and
		// Finish is not asked again (a repeat may answer ErrNoItem once
		// the item is gone).
		return false, r.releaseRun(ctx, run, final)
	}
	f := finishOf(a, o, msg, s)
	err = r.Queues.Finish(ctx, q.Namespace, q.Name, string(q.UID), f)
	switch {
	case err == nil:
		// The item's end is recorded. A final one marks its Run, which the
		// delivery controller reports. The decision is kept until the Run
		// is released, so that a failed mark or release is repeated with
		// it.
		var final queue.State
		if f.Final {
			final = queue.StateFailed
			if o == queue.OutcomeSucceeded {
				final = queue.StateDone
			}
		}
		r.rememberFinished(types.NamespacedName{Namespace: run.Namespace, Name: run.Labels[names.LabelQueue]}, run.UID, final)
		return false, r.releaseRun(ctx, run, final)
	case errors.Is(err, queue.ErrConflict), errors.Is(err, queue.ErrNoItem):
		// The attempt is not the item's current one (another life
		// included), or the item is gone: there is nothing to report.
		r.warnOnce(q, run, eventNothingToReport,
			"run %s ended (%s), but attempt %d of item %s is not in flight any more: nothing was recorded", run.Name, o, a.attempt, a.id)
	case errors.Is(err, coordapi.ErrQueueChanged):
		replaced, rerr := r.queueReplaced(ctx, run)
		if rerr != nil {
			return true, rerr
		}
		if !replaced {
			// The coordinator has not seen this Queue yet: its cache lags.
			return true, fmt.Errorf("reporting run %s/%s: %w", run.Namespace, run.Name, err)
		}
		// The Run belongs to a Queue of this name that is gone; its
		// storage is swept by the coordinator. Deleted first, so that a
		// failed delete leaves the finalizer and the pass is repeated;
		// the finalizer is then removed from a fresh read.
		if err := r.deleteRun(ctx, run); err != nil {
			return true, err
		}
		var fresh v1alpha1.Run
		switch err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), &fresh); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return true, err
		case fresh.UID != run.UID:
		default:
			if err := r.removeRunFinalizer(ctx, &fresh); err != nil {
				return true, err
			}
		}
		r.forget(run.UID)
		return false, nil
	default:
		// Repeated until it is answered: a repeat is safe.
		return true, fmt.Errorf("reporting run %s/%s: %w", run.Namespace, run.Name, err)
	}
	// What was warned about it is forgotten once the cache shows it
	// released (step 4): a pass on a stale cache may report it again.
	return false, r.removeRunFinalizer(ctx, run)
}

// queueReplaced reports, from an uncached read, whether the Queue that
// run's UID label names is gone: no Queue of run's queue name exists, or
// one with another UID.
func (r *QueueReconciler) queueReplaced(ctx context.Context, run *v1alpha1.Run) (bool, error) {
	var live v1alpha1.Queue
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Labels[names.LabelQueue]}, &live)
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, err
	}
	return string(live.UID) != run.Labels[names.LabelQueueUID], nil
}

// readiness decides whether q may dispatch: its namespace enrolled, its
// pipeline present and valid. An empty reason: the namespace's cache is
// still syncing.
func (r *QueueReconciler) readiness(ctx context.Context, q *v1alpha1.Queue) (readyState, error) {
	switch r.projectState(q.Namespace) {
	case ProjectReady:
	case ProjectSyncing:
		return readyState{}, nil
	case ProjectNoAccess:
		return notReady(reasonNotEnrolled, "%s", noAccessMessage(r.Projects, q.Namespace)), nil
	default:
		return notReady(reasonNotEnrolled, "namespace %q is not enrolled: label it %s=%s and apply deploy/project"+consoleHint,
			q.Namespace, names.LabelEnvironment, names.EnvironmentEnabled), nil
	}
	if q.Spec.PipelineRef == nil || q.Spec.PipelineRef.Name == "" {
		return notReady(reasonNoPipeline, "the queue names no pipeline: items wait until spec.pipelineRef is set"), nil
	}
	name := q.Spec.PipelineRef.Name
	var p v1alpha1.Pipeline
	err := r.Get(ctx, types.NamespacedName{Namespace: q.Namespace, Name: name}, &p)
	switch {
	case apierrors.IsNotFound(err):
		return notReady(reasonNoPipeline, "pipeline %s not found: items wait until it exists", name), nil
	case err != nil:
		return readyState{}, err
	}
	// What can be checked of the pipeline without its images, as the
	// Pipeline controller and the start of a Run check it.
	if err := validatePipeline(p.Spec); err != nil {
		return notReady(reasonPipelineInvalid, "pipeline %s is invalid: %s", name, oneLine(err)), nil
	}
	return isReady, nil
}

// lease leases up to limit attempts of q. Its readyState is isReady, or
// CoordinatorUnavailable with wait, when to look again; nothing fails
// then. A coordinator without the dispatch routes (older than queues) is
// told apart in the message. running is how many attempts are in flight after the lease, by the
// coordinator's count.
func (r *QueueReconciler) lease(ctx context.Context, q *v1alpha1.Queue, limit int) (leased []queue.Attempt, running int, ready readyState, wait time.Duration) {
	s := settingsOf(q)
	ans, err := r.Queues.Lease(ctx, q.Namespace, q.Name, string(q.UID), s.maxConcurrent, limit)
	switch {
	case err == nil:
		return ans.Leased, ans.Running, isReady, 0
	case errors.Is(err, queueapi.ErrNoQueue):
		log.FromContext(ctx).Info("the coordinator has not seen the queue yet", "error", err.Error())
		return nil, 0, notReady(reasonCoordinatorUnavailable, "the coordinator does not know this queue yet"), min(r.poll(), time.Second)
	case errors.Is(err, coordapi.ErrQueueChanged):
		log.FromContext(ctx).Info("the coordinator sees another queue under this name", "error", err.Error())
		return nil, 0, notReady(reasonCoordinatorUnavailable,
			"the coordinator sees another Queue (another UID) under this name: waiting for its view to catch up"), r.poll()
	case errors.Is(err, coordapi.ErrNotServed):
		log.FromContext(ctx).Error(err, "leasing queue items: the coordinator does not serve the dispatch routes")
		return nil, 0, notReady(reasonCoordinatorUnavailable, "the coordinator does not serve queues: upgrade it"), r.poll()
	}
	if !errors.Is(err, coord.ErrUnavailable) {
		log.FromContext(ctx).Error(err, "leasing queue items")
	}
	return nil, 0, notReady(reasonCoordinatorUnavailable, "the coordinator cannot be reached: dispatch waits; nothing is counted as a failure"), r.poll()
}

// createResult is what createRuns did.
type createResult struct {
	// created counts the Runs created.
	created int
	// retry: an attempt is left in flight without a Run, for recovery to
	// create on a later pass; waitPods: because pods of its item live.
	retry, waitPods bool
	// ready is isReady, or why creating stopped (NoAccess, RunNameTaken),
	// with wait, when to look again.
	ready readyState
	wait  time.Duration
	err   error
}

// createRuns creates the Run of every attempt of attempts (leased, or in
// flight without a Run) whose item has no pod alive. A Run that exists
// already is resolved by resolveExisting. A Forbidden answer stops the
// creates (NoAccess); any other error is returned after the rest were
// tried. The attempts whose Runs were not created stay in flight in the
// store with no Run.
func (r *QueueReconciler) createRuns(ctx context.Context, q *v1alpha1.Queue, s queueSettings, attempts []queue.Attempt) createResult {
	res := createResult{ready: isReady}
	var errs []error
	for _, a := range attempts {
		created, waiting, err := r.startRun(ctx, q, a)
		switch {
		case created:
			res.created++
			continue
		case waiting:
			res.retry, res.waitPods = true, true
			continue
		case err == nil:
			continue
		case apierrors.IsAlreadyExists(err):
			taken, waiting, err := r.resolveExisting(ctx, q, s, a)
			if err != nil {
				errs = append(errs, err)
			}
			if waiting {
				res.retry, res.waitPods = true, true
			}
			if taken.reason != "" {
				res.ready, res.wait = taken, notReadyRequeue
			}
		case apierrors.IsForbidden(err):
			log.FromContext(ctx).Error(err, "creating the run of an attempt", "run", queue.RunName(q.Name, a.ID, a.Attempt))
			res.ready, res.wait = notReady(reasonNoAccess, "the operator may not create Runs in namespace %s: apply deploy/project again"+consoleHint, q.Namespace), notReadyRequeue
			res.err = errors.Join(errs...)
			return res
		default:
			errs = append(errs, err)
		}
	}
	res.err = errors.Join(errs...)
	return res
}

// startRun creates the Run of attempt a once no pod of a's item is alive
// (podsOfItem; pods of any earlier attempt or life count). waiting: pods
// are alive and nothing was created. The error of the create is returned
// as it is (AlreadyExists and Forbidden are told apart by the caller).
func (r *QueueReconciler) startRun(ctx context.Context, q *v1alpha1.Queue, a queue.Attempt) (created, waiting bool, err error) {
	alive, err := podsOfItem(ctx, r.pods(), q.Namespace, string(q.UID), a.ID, r.now())
	if err != nil {
		return false, false, fmt.Errorf("listing the pods of item %s: %w", a.ID, err)
	}
	if alive > 0 {
		log.FromContext(ctx).Info("the run of an attempt waits for pods of its item to go",
			"item", a.ID, "attempt", a.Attempt, "pods", alive)
		return false, true, nil
	}
	run := queueRun(q, a)
	if err := r.Create(ctx, run); err != nil {
		if apierrors.IsAlreadyExists(err) || apierrors.IsForbidden(err) {
			return false, false, err
		}
		return false, false, fmt.Errorf("creating run %s/%s: %w", run.Namespace, run.Name, err)
	}
	r.Metrics.queueRunCreated(q.Namespace, q.Name)
	return true, false, nil
}

// resolveExisting decides about the Run that holds the name of attempt a's
// Run. The same attempt (same Queue UID, item, life and attempt) is a
// repeat: success; should it have lost the dispatcher's finalizer (taken
// off by hand) while not being deleted, the finalizer is put back, since
// the attempt is in flight and its ending must be reported. A Run of the
// item's previous life that has ended is reported as usual (there is
// nothing to report: the coordinator answers so), released and deleted,
// and a's Run created in its place once no pod of the item is alive
// (waiting: not yet). Anything else holds the name: RunNameTaken.
func (r *QueueReconciler) resolveExisting(ctx context.Context, q *v1alpha1.Queue, s queueSettings, a queue.Attempt) (readyState, bool, error) {
	name := queue.RunName(q.Name, a.ID, a.Attempt)
	var old v1alpha1.Run
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: q.Namespace, Name: name}, &old); err != nil {
		// Gone meanwhile: the attempt is left without a Run.
		return readyState{}, false, fmt.Errorf("reading run %s/%s that holds the name of an attempt: %w", q.Namespace, name, err)
	}
	sameQueue := old.Labels[names.LabelQueueUID] == string(q.UID)
	oa, aerr := attemptOf(&old)
	if sameQueue && aerr == nil && oa.id == a.ID && oa.attempt == a.Attempt && oa.life == a.Life {
		if old.DeletionTimestamp == nil && !controllerutil.ContainsFinalizer(&old, names.QueueFinalizer) {
			orig := old.DeepCopy()
			controllerutil.AddFinalizer(&old, names.QueueFinalizer)
			if err := r.Patch(ctx, &old, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
				return readyState{}, false, fmt.Errorf("putting the finalizer back on run %s/%s: %w", q.Namespace, name, err)
			}
		}
		return readyState{}, false, nil
	}
	if sameQueue && aerr == nil && oa.id == a.ID && oa.life != a.Life {
		if _, _, ended := queueEnding(&old); ended {
			if controllerutil.ContainsFinalizer(&old, names.QueueFinalizer) {
				if still, err := r.settle(ctx, q, s, &old); err != nil || still {
					return readyState{}, false, errors.Join(err, fmt.Errorf("run %s/%s of a previous life of item %s is not released yet", q.Namespace, name, a.ID))
				}
			}
			if err := r.deleteRun(ctx, &old); err != nil {
				return readyState{}, false, err
			}
			// The Run carried no finalizer but ours, so it is gone now; its
			// pods may live on, and the new Run waits for them.
			_, waiting, err := r.startRun(ctx, q, a)
			if err != nil {
				return readyState{}, false, fmt.Errorf("creating run %s/%s after deleting the run of a previous life: %w", q.Namespace, name, err)
			}
			return readyState{}, waiting, nil
		}
	}
	why := "is not a run of this queue's attempt"
	switch {
	case !sameQueue:
		why = "belongs to another Queue of this name"
	case aerr != nil:
		why = "was not made by the dispatcher: " + aerr.Error()
	case oa.life != a.Life:
		why = "belongs to a previous life of the item and has not ended"
	}
	r.Recorder.Eventf(q, &old, corev1.EventTypeWarning, eventRunNameTaken, queueEventAction,
		"run %s for attempt %d of item %s cannot be created: a Run of that name %s", name, a.Attempt, a.ID, why)
	return notReady(reasonRunNameTaken, "run %s for attempt %d of item %s cannot be created: a Run of that name %s", name, a.Attempt, a.ID, why), false, nil
}

// deleteQueue deletes the Runs of a Queue being deleted, removes their
// finalizers without reporting them (the queue's storage is swept by the
// coordinator once the Queue is gone), then removes the Queue's
// finalizer. The Runs are listed straight from the API server, so that
// none created by an earlier pass is missed.
func (r *QueueReconciler) deleteQueue(ctx context.Context, q *v1alpha1.Queue) error {
	if !controllerutil.ContainsFinalizer(q, names.QueueFinalizer) {
		return nil
	}
	r.mu.Lock()
	delete(r.holds, q.UID)
	delete(r.memos, q.UID)
	r.mu.Unlock()
	var list v1alpha1.RunList
	if err := r.reader().List(ctx, &list, client.InNamespace(q.Namespace), client.MatchingLabels{names.LabelQueueUID: string(q.UID)}); err != nil {
		return err
	}
	for i := range list.Items {
		run := &list.Items[i]
		if err := r.removeRunFinalizer(ctx, run); err != nil {
			return err
		}
		if err := r.deleteRun(ctx, run); err != nil {
			return err
		}
	}
	orig := q.DeepCopy()
	controllerutil.RemoveFinalizer(q, names.QueueFinalizer)
	return client.IgnoreNotFound(r.Patch(ctx, q, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})))
}

// runsNamed lists, from the cache, the Runs of namespace labelled with the
// queue name, and forgets the warnings about Runs of that name that are
// gone.
func (r *QueueReconciler) runsNamed(ctx context.Context, namespace, name string) ([]*v1alpha1.Run, error) {
	var list v1alpha1.RunList
	if err := r.List(ctx, &list, client.InNamespace(namespace), client.MatchingLabels{names.LabelQueue: name}); err != nil {
		return nil, err
	}
	runs := make([]*v1alpha1.Run, len(list.Items))
	present := make(map[types.UID]bool, len(list.Items))
	for i := range list.Items {
		runs[i] = &list.Items[i]
		present[list.Items[i].UID] = true
	}
	r.prune(types.NamespacedName{Namespace: namespace, Name: name}, present)
	return runs, nil
}

// strayUID is the UID of the Queue run belongs to, when run says so
// consistently: a non-empty UID label and a controller owner reference to
// a Queue of that UID whose name is the run's queue label. ok false: run
// was not made by the dispatcher.
func strayUID(run *v1alpha1.Run) (string, bool) {
	uid := run.Labels[names.LabelQueueUID]
	ref := metav1.GetControllerOf(run)
	if uid == "" || ref == nil || ref.Kind != queueKind || string(ref.UID) != uid || ref.Name != run.Labels[names.LabelQueue] {
		return "", false
	}
	if gv, err := schema.ParseGroupVersion(ref.APIVersion); err != nil || gv.Group != v1alpha1.GroupVersion.Group {
		return "", false
	}
	return uid, true
}

// releaseStrays handles the Runs among others (labelled with the queue
// name and carrying the dispatcher's finalizer, but not of the Queue q,
// which is nil when none is cached). A Run of a Queue that is gone (its
// UID label and its controller owner reference name the same Queue, and an
// uncached read finds no Queue of that UID) is released and deleted,
// unreported: the gone Queue's storage is swept by the coordinator. A Run
// whose UID is the live Queue's is left alone: the cache is stale. Any
// other Run is handled as a hand-made one: one Warning, its finalizer
// removed, the Run kept.
func (r *QueueReconciler) releaseStrays(ctx context.Context, q *v1alpha1.Queue, namespace, name string, others []*v1alpha1.Run) error {
	liveUID, looked := "", false
	for _, run := range others {
		about := client.Object(run)
		if q != nil {
			about = q
		}
		uid, ok := strayUID(run)
		if !ok {
			r.warnOnce(about, run, eventRunNotReported,
				"run %s carries the labels of queue %s but no consistent UID label and controller reference to a Queue: it is never reported", run.Name, name)
			if err := r.removeRunFinalizer(ctx, run); err != nil {
				return err
			}
			continue
		}
		if !looked {
			var live v1alpha1.Queue
			switch err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &live); {
			case err == nil:
				liveUID = string(live.UID)
			case !apierrors.IsNotFound(err):
				return err
			}
			looked = true
		}
		if uid == liveUID {
			continue
		}
		if err := r.removeRunFinalizer(ctx, run); err != nil {
			return err
		}
		r.forget(run.UID)
		if err := r.deleteRun(ctx, run); err != nil {
			return err
		}
	}
	return nil
}

// releaseRun releases run after its end was recorded. When final is set
// (the item ended for good: done or failed) it first sets the annotation
// names.AnnotationQueueItemState to it, in a patch of its own without the
// optimistic lock (it touches that one annotation, so it cannot conflict),
// and only then removes the finalizer with the lock: a release that
// conflicts leaves the mark in place, and a queue item's Run is reported
// to its Notifiers only with that mark. Once released, the decision kept
// for it is dropped.
func (r *QueueReconciler) releaseRun(ctx context.Context, run *v1alpha1.Run, final queue.State) error {
	if final != "" && run.Annotations[names.AnnotationQueueItemState] != string(final) {
		orig := run.DeepCopy()
		if run.Annotations == nil {
			run.Annotations = map[string]string{}
		}
		run.Annotations[names.AnnotationQueueItemState] = string(final)
		if err := r.Patch(ctx, run, client.MergeFrom(orig)); err != nil {
			if apierrors.IsNotFound(err) {
				r.forgetFinished(run.UID)
				return nil
			}
			return err
		}
	}
	return r.removeRunFinalizer(ctx, run)
}

// finishedRun is what the Finish of one Run decided, and the Queue the
// Run is labelled with (for prune).
type finishedRun struct {
	queue types.NamespacedName
	final queue.State
}

// rememberFinished keeps what the Finish of run uid, labelled with the
// Queue q, decided (final, or "" for a retry) until run is released or
// gone.
func (r *QueueReconciler) rememberFinished(q types.NamespacedName, uid types.UID, final queue.State) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.finished == nil {
		r.finished = map[types.UID]finishedRun{}
	}
	r.finished[uid] = finishedRun{queue: q, final: final}
}

// finishedAs is what the Finish of run uid decided, if it answered nil to
// a pass of this process and the Run is not released yet.
func (r *QueueReconciler) finishedAs(uid types.UID) (queue.State, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f, ok := r.finished[uid]
	return f.final, ok
}

func (r *QueueReconciler) forgetFinished(uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.finished, uid)
}

// removeRunFinalizer removes the dispatcher's finalizer from run, if it
// carries it. The patch carries the resourceVersion, so it never drops a
// finalizer someone else added meanwhile.
func (r *QueueReconciler) removeRunFinalizer(ctx context.Context, run *v1alpha1.Run) error {
	if !controllerutil.ContainsFinalizer(run, names.QueueFinalizer) {
		return nil
	}
	orig := run.DeepCopy()
	controllerutil.RemoveFinalizer(run, names.QueueFinalizer)
	if err := client.IgnoreNotFound(r.Patch(ctx, run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))); err != nil {
		return err
	}
	r.forgetFinished(run.UID)
	return nil
}

// deleteRun deletes run unless it is being deleted already.
func (r *QueueReconciler) deleteRun(ctx context.Context, run *v1alpha1.Run) error {
	if run.DeletionTimestamp != nil {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, run, client.Preconditions{UID: &run.UID}))
}

// setReady writes the Ready condition of q when it changed.
func (r *QueueReconciler) setReady(ctx context.Context, q *v1alpha1.Queue, ready readyState) error {
	if ready.reason == "" {
		return nil
	}
	changed := meta.SetStatusCondition(&q.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: ready.status, Reason: ready.reason, Message: ready.msg,
		ObservedGeneration: q.Generation, LastTransitionTime: metav1.NewTime(r.now()),
	})
	if !changed {
		return nil
	}
	// An update, not a merge patch: the counts are required fields, and a
	// Queue whose status was never written has none to merge into.
	return client.IgnoreNotFound(r.Status().Update(ctx, q))
}

// warnedRun is what was warned about one Run: the queue it is labelled
// with and the reasons.
type warnedRun struct {
	queue   types.NamespacedName
	reasons map[string]bool
}

// warnOnce emits a Warning on about (its Queue, or the Run itself) about
// run, once per Run and reason while the Run is remembered: until it is
// released for good or seen gone.
func (r *QueueReconciler) warnOnce(about client.Object, run *v1alpha1.Run, reason, format string, args ...any) {
	r.mu.Lock()
	if r.warned == nil {
		r.warned = map[types.UID]*warnedRun{}
	}
	w := r.warned[run.UID]
	if w == nil {
		w = &warnedRun{queue: types.NamespacedName{Namespace: run.Namespace, Name: run.Labels[names.LabelQueue]}, reasons: map[string]bool{}}
		r.warned[run.UID] = w
	}
	seen := w.reasons[reason]
	w.reasons[reason] = true
	r.mu.Unlock()
	if !seen {
		r.Recorder.Eventf(about, run, corev1.EventTypeWarning, reason, queueEventAction, format, args...)
	}
}

// forget drops what was warned about the Run of uid.
func (r *QueueReconciler) forget(uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.warned, uid)
	delete(r.finished, uid)
}

// prune drops what was warned about, and what Finish decided for, the
// Runs labelled with queue that are not in present.
func (r *QueueReconciler) prune(queue types.NamespacedName, present map[types.UID]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for uid, w := range r.warned {
		if w.queue == queue && !present[uid] {
			delete(r.warned, uid)
		}
	}
	for uid, f := range r.finished {
		if f.queue == queue && !present[uid] {
			delete(r.finished, uid)
		}
	}
}

// warnedAbout reports whether anything is remembered about the Run of uid.
func (r *QueueReconciler) warnedAbout(uid types.UID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.warned[uid] != nil
}

// hold makes the Queue of uid lease nothing for d.
func (r *QueueReconciler) hold(uid types.UID, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.holds == nil {
		r.holds = map[types.UID]time.Time{}
	}
	r.holds[uid] = r.now().Add(d)
}

// held is how long the Queue of uid still leases nothing; 0: it may.
func (r *QueueReconciler) held(uid types.UID) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	until, ok := r.holds[uid]
	if !ok {
		return 0
	}
	if left := until.Sub(r.now()); left > 0 {
		return left
	}
	delete(r.holds, uid)
	return 0
}

func (r *QueueReconciler) projectState(namespace string) ProjectState {
	if r.Projects == nil {
		return ProjectReady
	}
	return r.Projects.State(namespace)
}

// pods is the reader of node pods: the enrolled namespaces' pod caches
// (Projects), or, for a reconciler driven by hand, the client.
func (r *QueueReconciler) pods() client.Reader {
	if r.Projects != nil {
		return r.Projects.Pods()
	}
	return r.reader()
}

func (r *QueueReconciler) reader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

func (r *QueueReconciler) poll() time.Duration {
	if r.Poll > 0 {
		return r.Poll
	}
	return defaultQueuePoll
}

func (r *QueueReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
