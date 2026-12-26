package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/internal/queue"
)

const (
	// deliveryConcurrency is how many passes run at once. A pass only reads
	// and writes the API (entries, outcomes are written by the tries it
	// starts): it never waits on a receiver.
	deliveryConcurrency = 4
	// sendsPerNamespace is how many tries of one namespace's Runs are in
	// flight at once. A pass that finds too few of its namespace's slots
	// free parks the Run, with no requeue: a slot that frees wakes one
	// parked Run, in the order parked. Notifiers whose receivers never
	// answer slow only their own namespace, and their Runs do not poll.
	sendsPerNamespace = 4
	// unfinishedRetry is the longest requeue of a Run whose kept counts
	// could not be written in a pass.
	unfinishedRetry = 5 * time.Second
	// deliveryControllerName names the delivery controller in logs.
	deliveryControllerName = "delivery"
	// maxNotifications is the most entries a Run's status.notifications
	// holds (its CRD MaxItems).
	maxNotifications = 32
	// eventTooManyNotifiers is the Warning on a Run that more Notifiers
	// serve than it has entries for.
	eventTooManyNotifiers = "TooManyNotifiers"
	// eventNotReportedLate is the Warning on a Run first seen more than
	// deliveryWindow after its end, whose entries are written Skipped.
	eventNotReportedLate = "NotReportedLate"
	// msgNotifierSuspended, msgNotifierDeleted and msgNotReportedLate are
	// the messages of a Skipped entry.
	msgNotifierSuspended = "notifier suspended"
	msgNotifierDeleted   = "notifier deleted"
	msgNotReportedLate   = "the run ended more than 1h before the operator saw it: not reported"
	// deliveryWindow is how long after its end a Run may still get its
	// entries tried: an operator down for less still reports the Runs
	// that ended meanwhile; older ones get Skipped entries, never a try.
	deliveryWindow = time.Hour
	// msgNotifierNoLongerServes: the Notifier was edited so that it no
	// longer serves the Run (its events or pipelines).
	msgNotifierNoLongerServes = "notifier no longer serves this run"
	// dueAgain is the least requeue of a pass that left an entry Pending.
	dueAgain = 100 * time.Millisecond
)

// DeliveryReconciler reports ended Runs to the Notifiers of their
// namespace: a top-level Run that failed (or succeeded, when asked), and a
// queue item's Run once the dispatcher has marked the item ended for good.
// The Notifiers that serve a Run are written into its
// status.notifications, Pending, before the first try, by the pass
// itself, which never waits on a receiver; it then starts at most one try
// per due entry, each in a goroutine of its own, within its namespace's
// sendsPerNamespace (send first, record after: a crash between the two
// repeats that try, with the same X-Runnel-Delivery). A try that ends
// asks for another pass; a pass requeues at the earliest next try time
// instead of sleeping. It never changes a
// Run's outcome: it writes only status.notifications. It puts no
// finalizer on a Run: a Run deleted with entries pending is not reported
// further.
type DeliveryReconciler struct {
	client.Client
	// Projects tells which namespaces are enrolled; SetupWithManager
	// requires it. Nil, for a reconciler driven by hand, counts every
	// namespace as ready.
	Projects *Projects
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Recorder emits Events on Notifiers and Runs; nil means the
	// manager's.
	Recorder events.EventRecorder
	// StartCheck is how often, until the controller runs, SetupWithManager's
	// Runnable checks whether Notifiers are servable; zero means 10 s.
	StartCheck time.Duration
	// AllowAny is --notify-allow-any-address-for-tests, for target's URL
	// check; Notify's own options decide what a send may reach.
	AllowAny bool
	// Notify sends the deliveries: the command's one client, shared with
	// the Notifier controller. SetupWithManager requires it; a reconciler
	// driven by hand without one makes its own (client).
	Notify *notify.Client
	// Waits replaces notify.Waits (tests: milliseconds); it must have
	// notify.MaxTries-1 entries. Nil means notify.Waits.
	Waits []time.Duration
	// MaxWait caps every RequeueAfter (tests that move the clock); zero
	// means no cap.
	MaxWait time.Duration

	// apiReader reads straight from the API server: the Run before a try
	// and before its outcome is written, the Notifier, its Secret. Set by
	// SetupWithManager; nil means the embedded client.
	apiReader client.Reader
	own       *notify.Client
	ownOnce   sync.Once

	// slots bounds the tries in flight per namespace.
	slots nsSlots
	// sends counts the tries in flight; the controller's Start waits for
	// them after its context ends.
	sends sync.WaitGroup
	// mu guards flying, unfinished, runCtx and queue.
	mu sync.Mutex
	// flying are the entries whose try is in flight, by Run UID and
	// Notifier name: a pass never starts a second one.
	flying map[flightKey]bool
	// unfinished are the final outcomes recorded on a Run whose count on
	// the Notifier could not be written yet, by Run key: a later pass
	// writes them. In memory: a restart loses these counts (never the
	// Warning, emitted at once).
	unfinished map[types.NamespacedName][]notifierCount
	// runCtx and queue are the running controller's context and work
	// queue, bound when it starts: tries run under runCtx and wake their
	// Run through queue. Nil for a reconciler driven by hand.
	runCtx context.Context
	queue  workqueue.TypedRateLimitingInterface[reconcile.Request]
}

// flightKey names one entry of one Run.
type flightKey struct {
	run      types.UID
	notifier string
}

// notifierCount is one final outcome to count on a Notifier.
type notifierCount struct {
	notifier types.NamespacedName
	uid      types.UID
	last     v1alpha1.NotifierDelivery
}

// SetupWithManager registers the controller with mgr. It is started, like
// the Notifier controller, by a leader-elected gatedStarter once Notifiers
// are servable. It watches Runs: a change into a reportable end (a
// terminal phase, or the queue's final mark added). Notifiers are read from
// the cache, never watched: a Notifier serves only Runs that end after it
// is made.
func (r *DeliveryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Projects == nil {
		return errors.New("operator: the delivery controller needs Projects")
	}
	if r.StartCheck < 0 {
		return fmt.Errorf("operator: delivery start check interval %s is negative", r.StartCheck)
	}
	if r.MaxWait < 0 {
		return fmt.Errorf("operator: delivery max wait %s is negative", r.MaxWait)
	}
	if r.Waits != nil && len(r.Waits) != notify.MaxTries-1 {
		return fmt.Errorf("operator: delivery waits: %d given, want %d", len(r.Waits), notify.MaxTries-1)
	}
	r.apiReader = mgr.GetAPIReader()
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(names.OperatorName)
	}
	if r.Notify == nil {
		return errors.New("operator: the delivery controller needs the shared notify client")
	}
	return mgr.Add(r.starter(mgr))
}

// starter is the gatedStarter of the controller. It removes no informer
// after a failed start: the Run informer is the Run controller's, and the
// Notifier informer (read by addEntries' List) the Notifier controller's,
// whose own starter removes it when that controller fails to start.
func (r *DeliveryReconciler) starter(mgr ctrl.Manager) *gatedStarter {
	return &gatedStarter{
		mgr:        mgr,
		name:       notifierControllerName,
		logName:    deliveryControllerName,
		controller: "the delivery controller",
		list:       func() client.ObjectList { return &v1alpha1.NotifierList{} },
		build:      r.newController,
		every:      r.StartCheck,
	}
}

// newController builds the controller, not registered with mgr. Panics in
// a pass are recovered, so a delivery can never stop the operator.
func (r *DeliveryReconciler) newController(mgr ctrl.Manager) (controller.Controller, error) {
	skip, recoverPanic := true, true
	opts := controller.Options{Reconciler: r, MaxConcurrentReconciles: deliveryConcurrency,
		SkipNameValidation: &skip, RecoverPanic: &recoverPanic}
	opts.DefaultFromConfig(mgr.GetControllerOptions())
	logger := mgr.GetLogger().WithValues("controller", deliveryControllerName, "controllerGroup", v1alpha1.GroupVersion.Group, "controllerKind", "Run")
	opts.LogConstructor = func(req *reconcile.Request) logr.Logger {
		if req == nil {
			return logger
		}
		return logger.WithValues("Run", req.String(), "namespace", req.Namespace, "name", req.Name)
	}
	c, err := controller.NewUnmanaged(deliveryControllerName, opts)
	if err != nil {
		return nil, err
	}
	src := source.Kind[client.Object](mgr.GetCache(), &v1alpha1.Run{}, &handler.EnqueueRequestForObject{}, endedRuns())
	if err := c.Watch(src); err != nil {
		return nil, err
	}
	bind := source.Func(func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.runCtx, r.queue = ctx, q
		return nil
	})
	if err := c.Watch(bind); err != nil {
		return nil, err
	}
	return &sendingController{Controller: c, sends: &r.sends}, nil
}

// sendingController is the delivery controller: once its workers have
// stopped, Start waits for the tries in flight (they end with its
// context).
type sendingController struct {
	controller.Controller
	sends *sync.WaitGroup
}

func (c *sendingController) Start(ctx context.Context) error {
	err := c.Controller.Start(ctx)
	c.sends.Wait()
	return err
}

// endedRuns passes a Run that is reportable when first seen (the start of
// the operator included: entries pending continue), and a change that
// makes one reportable: into a terminal phase, or the queue's final mark
// set. The controller's own status writes pass nothing: it requeues
// itself.
func endedRuns() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			run, ok := e.Object.(*v1alpha1.Run)
			return ok && reportable(run) != ""
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			old, ok1 := e.ObjectOld.(*v1alpha1.Run)
			run, ok2 := e.ObjectNew.(*v1alpha1.Run)
			if !ok1 || !ok2 || reportable(run) == "" {
				return false
			}
			return !old.Status.Phase.Terminal() ||
				old.Annotations[names.AnnotationQueueItemState] != run.Annotations[names.AnnotationQueueItemState]
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// reportable says which event, if any, run ends with for Notifiers: ""
// for a Run not ended, with a parentRun, or Cancelled. A queue item's Run
// (names.LabelQueue set) is reported only with the dispatcher's final mark
// names.AnnotationQueueItemState: done with phase Succeeded reports
// succeeded; failed reports failed when the phase is Failed, or Cancelled
// with names.AnnotationQueueTimeout (the engine cancelled the last
// attempt for its timeout). A Cancelled queue Run without it was
// cancelled by a person: never reported, as a top-level one.
func reportable(run *v1alpha1.Run) notify.Event {
	if !run.Status.Phase.Terminal() || run.Spec.ParentRun != "" {
		return ""
	}
	if run.Labels[names.LabelQueue] != "" {
		switch mark := queue.State(run.Annotations[names.AnnotationQueueItemState]); {
		case mark == queue.StateDone && run.Status.Phase == v1alpha1.RunSucceeded:
			return notify.EventSucceeded
		case mark == queue.StateFailed && run.Status.Phase == v1alpha1.RunFailed:
			return notify.EventFailed
		case mark == queue.StateFailed && run.Status.Phase == v1alpha1.RunCancelled:
			if _, timedOut := run.Annotations[names.AnnotationQueueTimeout]; timedOut {
				return notify.EventFailed
			}
		}
		return ""
	}
	switch run.Status.Phase {
	case v1alpha1.RunFailed:
		return notify.EventFailed
	case v1alpha1.RunSucceeded:
		return notify.EventSucceeded
	}
	return ""
}

// serves says whether n serves run that ended at ended with event ev: the
// same namespace, n made no later than the end (a Notifier made after a
// Run ended never reports it), ev among its events (failed when none is
// listed), and the Run's pipeline among its pipelines, or none listed.
// Suspension is not looked at: a suspended Notifier that serves a Run gets
// a Skipped entry.
func serves(n *v1alpha1.Notifier, run *v1alpha1.Run, ev notify.Event, ended time.Time) bool {
	if n.Namespace != run.Namespace || n.CreationTimestamp.Time.After(ended) {
		return false
	}
	return wants(n, run, ev)
}

// wants says whether n, as it is now, asks for ev of run: ev among its
// events (failed when none is listed), and the Run's pipeline among its
// pipelines, or none listed.
func wants(n *v1alpha1.Notifier, run *v1alpha1.Run, ev notify.Event) bool {
	if ev == "" {
		return false
	}
	evs := n.Spec.Events
	if len(evs) == 0 {
		evs = []v1alpha1.NotifierEvent{v1alpha1.NotifierEventFailed}
	}
	if !slices.Contains(evs, v1alpha1.NotifierEvent(ev)) {
		return false
	}
	return len(n.Spec.Pipelines) == 0 || slices.Contains(n.Spec.Pipelines, run.Spec.PipelineRef.Name)
}

// recordBackoff is how often an outcome is written again after a
// conflict: up to sendsPerNamespace tries of one Run record at once.
var recordBackoff = wait.Backoff{Steps: 12, Duration: 10 * time.Millisecond, Factor: 1.5, Jitter: 0.5, Cap: time.Second}

// errRunGone: the Run was deleted, or replaced by another of its name.
var errRunGone = errors.New("the run is gone")

// Reconcile is one pass over a Run. It waits on no receiver: tries run
// in goroutines of their own.
//  0. the counts of this Run's final outcomes not yet written to their
//     Notifiers, one short attempt; a failure never stops the steps below
//     and asks for another pass within unfinishedRetry;
//  1. the Run from the cache; nothing unless reportable;
//  2. its namespace: syncing, again in 1 s; not enrolled, nothing;
//  3. an entry for every Notifier that serves it and has none (sorted by
//     name, up to maxNotifications; more: one TooManyNotifiers Warning),
//     Pending, or Skipped for a suspended one, or Skipped for all with
//     one NotReportedLate Warning when the Run ended more than
//     deliveryWindow ago, written in one optimistic-lock status patch
//     before any try (a conflict: again in 100 ms);
//  4. a try started for each Pending entry that is due and not in
//     flight, within the namespace's free slots (deliver); with too few
//     free, the Run is parked until a slot frees;
//  5. a requeue at the earliest next try time of the Pending entries
//     neither in flight nor waiting for a slot.
//
// Last, a parked Run of the namespace is woken if a slot is free: the
// wake of a pass that used fewer slots than were free (its Run gone, or
// fewer entries due) goes on to the next.
func (r *DeliveryReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	defer r.wakeNext(req.Namespace)
	countErr := r.countUnfinished(ctx, req.NamespacedName)
	res, err := r.pass(ctx, req)
	switch {
	case countErr == nil:
	case err != nil:
		err = errors.Join(err, countErr)
	case res.RequeueAfter == 0:
		err = countErr
	default: // an error would replace the next try's requeue
		log.FromContext(ctx).Error(countErr, "counting deliveries on notifiers: tried again later")
		res.RequeueAfter = min(res.RequeueAfter, unfinishedRetry)
	}
	return res, err
}

// pass is steps 1 to 5 of Reconcile.
func (r *DeliveryReconciler) pass(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Step 1.
	var run v1alpha1.Run
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ev := reportable(&run)
	if ev == "" {
		return ctrl.Result{}, nil
	}

	// Step 2.
	switch r.projectState(run.Namespace) {
	case ProjectReady:
	case ProjectSyncing:
		return ctrl.Result{RequeueAfter: syncingRequeue}, nil
	default:
		return ctrl.Result{}, nil
	}
	// endOf: completionTime, else the start or creation time: fixed, and
	// no later than the end, so neither the window nor the Notifiers that
	// serve the Run move from pass to pass (every terminal path sets
	// completionTime).
	now := r.now()
	ended := endOf(&run)

	// Step 3.
	if err := r.addEntries(ctx, &run, ev, ended, now); err != nil {
		switch {
		case apierrors.IsConflict(err):
			log.FromContext(ctx).V(1).Info("status write conflicted: trying again")
			return ctrl.Result{RequeueAfter: statusConflictRequeue}, nil
		case apierrors.IsNotFound(err):
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Step 4.
	due := r.notFlying(&run, dueEntries(&run, now))
	n := r.slots.acquireOrPark(run.Namespace, len(due), sendsPerNamespace, req.NamespacedName)
	if n > 0 {
		project, env := namespaceOwner(ctx, r.Client, run.Namespace)
		for _, name := range due[:n] {
			r.start(ctx, run.DeepCopy(), name, ended, project, env)
		}
	}

	// Step 5.
	return ctrl.Result{RequeueAfter: r.requeue(&run, due[n:]...)}, nil
}

// wakeNext requeues the first parked Run of namespace while one of its
// slots is free.
func (r *DeliveryReconciler) wakeNext(namespace string) {
	if w, ok := r.slots.next(namespace, sendsPerNamespace); ok {
		r.enqueue(w)
	}
}

// enqueue adds key to the running controller's queue (nothing when driven
// by hand).
func (r *DeliveryReconciler) enqueue(key types.NamespacedName) {
	r.mu.Lock()
	q := r.queue
	r.mu.Unlock()
	if q != nil {
		q.Add(reconcile.Request{NamespacedName: key})
	}
}

// start runs one try of run's entry name in a goroutine of its own, which
// holds one of the namespace's slots (taken by the caller) until it ends,
// then wakes the first parked Run of the namespace, and asks for another
// pass over its own Run: at once, or with the queue's backoff after an
// error.
func (r *DeliveryReconciler) start(ctx context.Context, run *v1alpha1.Run, name string, ended time.Time, project, env string) {
	key := flightKey{run: run.UID, notifier: name}
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	logger := log.FromContext(ctx)
	r.mu.Lock()
	if r.flying == nil {
		r.flying = map[flightKey]bool{}
	}
	r.flying[key] = true
	tryCtx, q := r.runCtx, r.queue
	r.mu.Unlock()
	if tryCtx == nil { // driven by hand
		tryCtx = context.WithoutCancel(ctx)
	}
	tryCtx = log.IntoContext(tryCtx, logger)
	r.sends.Add(1)
	go func() {
		defer r.sends.Done()
		var err error
		func() {
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("delivery to notifier %s panicked: %v", name, p)
				}
			}()
			err = r.deliver(tryCtx, run, name, ended, project, env)
		}()
		r.mu.Lock()
		delete(r.flying, key)
		r.mu.Unlock()
		if w, ok := r.slots.release(run.Namespace, 1); ok && q != nil {
			q.Add(reconcile.Request{NamespacedName: w})
		}
		switch {
		case errors.Is(err, errRunGone):
			if !r.hasUnfinished(req.NamespacedName) {
				return
			}
			err = nil
		case err != nil:
			logger.Error(err, "delivery try", "notifier", name)
		}
		if q == nil {
			return
		}
		if err != nil {
			q.AddRateLimited(req)
		} else {
			q.Add(req)
		}
	}()
}

// notFlying is names without the entries of run whose try is in flight.
func (r *DeliveryReconciler) notFlying(run *v1alpha1.Run, names []string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(names, func(n string) bool { return r.flying[flightKey{run: run.UID, notifier: n}] })
}

// addEntries writes, once, an entry for every Notifier, from the cache,
// that serves run, up to maxNotifications; the Warning for those left out
// is emitted after the write. A Run that has entries gets no more. One
// that ended more than deliveryWindow ago gets them all Skipped
// (msgNotReportedLate), with one line logged and one NotReportedLate
// Warning on the Run after the write: each start of the operator sees
// every Run again, and a Notifier as it is now (its filter widened since)
// must not report old Runs; the Skipped entries keep the Warning from
// being repeated. The entries are written by the pass at once, so a busy
// operator does not let a Run pass the window.
func (r *DeliveryReconciler) addEntries(ctx context.Context, run *v1alpha1.Run, ev notify.Event, ended, now time.Time) error {
	if len(run.Status.Notifications) > 0 {
		return nil
	}
	late := now.Sub(ended) > deliveryWindow
	room := maxNotifications
	var list v1alpha1.NotifierList
	if err := r.List(ctx, &list, client.InNamespace(run.Namespace)); err != nil {
		return err
	}
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	var add []v1alpha1.RunNotification
	left := 0
	for i := range list.Items {
		n := &list.Items[i]
		if !serves(n, run, ev, ended) || entry(run, n.Name) != nil {
			continue
		}
		if len(add) == room {
			left++
			continue
		}
		e := v1alpha1.RunNotification{Notifier: n.Name, NotifierUID: n.UID, Event: string(ev), State: v1alpha1.NotificationPending}
		switch {
		case late:
			e.State, e.Message = v1alpha1.NotificationSkipped, msgNotReportedLate
		case n.Spec.Suspend:
			e.State, e.Message = v1alpha1.NotificationSkipped, msgNotifierSuspended
		default:
			t := metav1.NewTime(now)
			e.NextTryTime = &t
		}
		add = append(add, e)
	}
	if len(add) == 0 {
		return nil
	}
	orig := run.DeepCopy()
	run.Status.Notifications = append(run.Status.Notifications, add...)
	if err := r.Status().Patch(ctx, run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	if late {
		// The controller's logger carries the Run's namespace and name.
		log.FromContext(ctx).Info("run not reported: it ended more than 1h before the operator saw it",
			"ended", ended.UTC().Format(time.RFC3339), "notifiers", len(add)+left)
		r.Recorder.Eventf(run, nil, corev1.EventTypeWarning, eventNotReportedLate, notifyEventAction,
			"run %s ended at %s, more than 1h before the operator saw it: its %d Notifiers are not sent to",
			run.Name, ended.UTC().Format(time.RFC3339), len(add)+left)
		return nil
	}
	if left > 0 {
		r.Recorder.Eventf(run, nil, corev1.EventTypeWarning, eventTooManyNotifiers, notifyEventAction,
			"%d more Notifiers serve run %s than it has room for: only %d are served, the first by name",
			left, run.Name, maxNotifications)
	}
	return nil
}

// entry is run's entry of the Notifier notifier, nil when it has none.
func entry(run *v1alpha1.Run, notifier string) *v1alpha1.RunNotification {
	for i := range run.Status.Notifications {
		if run.Status.Notifications[i].Notifier == notifier {
			return &run.Status.Notifications[i]
		}
	}
	return nil
}

// dueEntries are the names of run's Pending entries due at now.
func dueEntries(run *v1alpha1.Run, now time.Time) []string {
	var out []string
	for _, e := range run.Status.Notifications {
		if e.State == v1alpha1.NotificationPending && (e.NextTryTime == nil || !e.NextTryTime.Time.After(now)) {
			out = append(out, e.Notifier)
		}
	}
	return out
}

// deliver makes one try of run's entry name, if the Run read again from
// the API server still has it Pending and due, and records its outcome;
// errRunGone when the Run is gone or another.
func (r *DeliveryReconciler) deliver(ctx context.Context, cached *v1alpha1.Run, name string, ended time.Time, project, env string) error {
	fresh, err := r.readRun(ctx, cached)
	if err != nil {
		return err
	}
	e := entry(fresh, name)
	if e == nil || e.State != v1alpha1.NotificationPending || (e.NextTryTime != nil && e.NextTryTime.Time.After(r.now())) {
		return nil
	}
	base := *e

	// The Notifier, uncached: one deleted or made again under its name
	// is not sent to.
	var n v1alpha1.Notifier
	var skip string
	switch err := r.reader().Get(ctx, types.NamespacedName{Namespace: fresh.Namespace, Name: name}, &n); {
	case apierrors.IsNotFound(err):
		skip = msgNotifierDeleted
	case err != nil:
		return fmt.Errorf("reading notifier %s/%s: %w", fresh.Namespace, name, err)
	case n.UID != base.NotifierUID:
		skip = msgNotifierDeleted
	case n.Spec.Suspend:
		skip = msgNotifierSuspended
	case !wants(&n, fresh, notify.Event(base.Event)):
		skip = msgNotifierNoLongerServes
	}

	next := base
	var res notify.Result
	if skip != "" {
		next.State, next.Message, next.NextTryTime = v1alpha1.NotificationSkipped, skip, nil
	} else {
		t, ready, err := target(ctx, r.reader(), &n, r.AllowAny)
		if err != nil {
			return err
		}
		if ready.status == metav1.ConditionTrue {
			p := notify.PayloadOf(fresh, project, env, notify.Event(base.Event), ended)
			res = sendOnce(ctx, r.client(), t, notify.Format(n.Spec.Format), p, notify.DeliveryID(fresh.UID, n.UID))
		} else {
			// Not ready: a failed try. A person may fix the Secret
			// within the waits; a URL that is not acceptable is not
			// fixed by waiting.
			res = notify.Result{Outcome: notify.Retry, Message: ready.msg}
			if ready.reason == reasonBadURL {
				res.Outcome = notify.GiveUp
			}
		}
		next = r.outcome(base, res)
	}

	_, recorded, err := r.record(ctx, cached, fresh, base, next)
	if err != nil || !recorded {
		return err
	}
	logger := log.FromContext(ctx)
	if skip != "" {
		logger.V(1).Info("delivery skipped", "notifier", name, "reason", skip)
		return nil
	}
	final := next.State != v1alpha1.NotificationPending
	logger.V(1).Info("delivery try", "notifier", name, "tries", next.Tries, "outcome", res.Outcome.String(), "httpStatus", res.HTTPStatus)
	if final {
		logger.Info("delivery ended", "notifier", name, "state", string(next.State), "tries", next.Tries, "httpStatus", res.HTTPStatus)
		// Recorded on the Run first: a crash before finish loses this
		// count and lastDelivery (accepted), never repeats the try. A stop
		// of the controller does not cut it short: the try was made.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
		defer cancel()
		return r.finish(fctx, &n, client.ObjectKeyFromObject(fresh), next)
	}
	return nil
}

// outcome is entry base after one more try that ended with res: Delivered;
// Failed when given up on or out of tries; else Pending until the next
// try time, which is rounded up to the second the API keeps, so that no
// later pass finds it due early.
func (r *DeliveryReconciler) outcome(base v1alpha1.RunNotification, res notify.Result) v1alpha1.RunNotification {
	next := base
	next.Tries++
	next.HTTPStatus = int32(res.HTTPStatus)
	next.Message = notify.Cut(res.Message, maxDeliveryMessage)
	next.NextTryTime = nil
	wait, more := r.nextWait(int(next.Tries))
	switch {
	case res.Outcome == notify.Delivered:
		next.State, next.Message = v1alpha1.NotificationDelivered, ""
	case res.Outcome == notify.GiveUp, !more:
		next.State = v1alpha1.NotificationFailed
	default:
		next.State = v1alpha1.NotificationPending
		at := r.now().Add(wait)
		if t := at.Truncate(time.Second); !t.Equal(at) {
			at = t.Add(time.Second)
		}
		mt := metav1.NewTime(at)
		next.NextTryTime = &mt
	}
	return next
}

// record writes next in place of the entry base into the Run, first on
// fresh, then on a fresh read after each conflict, so that a conflict
// never repeats the try. Nothing is written when the entry has moved on
// meanwhile (recorded false). errRunGone when the Run is gone.
func (r *DeliveryReconciler) record(ctx context.Context, cached, fresh *v1alpha1.Run, base, next v1alpha1.RunNotification) (*v1alpha1.Run, bool, error) {
	cur, recorded := fresh, false
	first := true
	err := retry.RetryOnConflict(recordBackoff, func() error {
		if !first {
			run, err := r.readRun(ctx, cached)
			if err != nil {
				return err
			}
			cur = run
		}
		first = false
		e := entry(cur, base.Notifier)
		if e == nil || e.State != base.State || e.Tries != base.Tries {
			return nil
		}
		orig := cur.DeepCopy()
		*e = next
		if err := r.Status().Patch(ctx, cur, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			if apierrors.IsNotFound(err) {
				return errRunGone
			}
			return err
		}
		recorded = true
		return nil
	})
	return cur, recorded, err
}

// readRun reads cached's Run from the API server; errRunGone when it is
// gone or another of its name.
func (r *DeliveryReconciler) readRun(ctx context.Context, cached *v1alpha1.Run) (*v1alpha1.Run, error) {
	var run v1alpha1.Run
	switch err := r.reader().Get(ctx, client.ObjectKeyFromObject(cached), &run); {
	case apierrors.IsNotFound(err):
		return nil, errRunGone
	case err != nil:
		return nil, fmt.Errorf("reading run %s/%s: %w", cached.Namespace, cached.Name, err)
	}
	if run.UID != cached.UID {
		return nil, errRunGone
	}
	return &run, nil
}

// finishTimeout bounds finish, which outlives the controller's context.
const finishTimeout = 15 * time.Second

// finishBackoff is how often a Notifier's count is written again after a
// failed write: longer than recordBackoff, as many Runs may end for one
// Notifier at once.
var finishBackoff = wait.Backoff{Steps: 12, Duration: 20 * time.Millisecond, Factor: 1.5, Jitter: 0.5, Cap: 2 * time.Second}

// finish follows a final outcome recorded on the Run (once per entry): a
// Failed entry gets its DeliveryFailed Warning at once, whatever happens
// to the count; then lastDelivery and one more delivered or failed are
// written on the Notifier (count). A count that cannot be written is kept
// for a later pass over the Run, and the error returned asks for one.
func (r *DeliveryReconciler) finish(ctx context.Context, read *v1alpha1.Notifier, run types.NamespacedName, e v1alpha1.RunNotification) error {
	delivered := e.State == v1alpha1.NotificationDelivered
	if !delivered {
		r.Recorder.Eventf(read, nil, corev1.EventTypeWarning, eventDeliveryFailed, notifyEventAction,
			"run %s: not delivered after %d tries: %s", run.Name, e.Tries, e.Message)
	}
	c := notifierCount{notifier: client.ObjectKeyFromObject(read), uid: read.UID,
		last: v1alpha1.NotifierDelivery{Time: metav1.NewTime(r.now()), Run: run.Name, Event: e.Event, Delivered: delivered,
			HTTPStatus: e.HTTPStatus, Message: e.Message}}
	if err := r.count(ctx, c, finishBackoff); err != nil {
		r.mu.Lock()
		if r.unfinished == nil {
			r.unfinished = map[types.NamespacedName][]notifierCount{}
		}
		r.unfinished[run] = append(r.unfinished[run], c)
		r.mu.Unlock()
		return fmt.Errorf("counting the delivery on notifier %s/%s (written again later): %w", read.Namespace, read.Name, err)
	}
	return nil
}

// count writes c on its Notifier: one more delivered or failed, and
// lastDelivery unless the Notifier holds a later one. Each try reads the
// Notifier afresh and writes with its resourceVersion, so concurrent
// counts never lose one; an error is tried again with backoff, except a
// refusal (Forbidden, Invalid): that count is dropped with one log line,
// since trying again cannot help. A Notifier gone or made again meanwhile
// is left alone.
func (r *DeliveryReconciler) count(ctx context.Context, c notifierCount, backoff wait.Backoff) error {
	err := retry.OnError(backoff, func(err error) bool { return !refusedCount(err) && ctx.Err() == nil }, func() error {
		var n v1alpha1.Notifier
		if err := r.reader().Get(ctx, c.notifier, &n); err != nil {
			return err
		}
		if n.UID != c.uid {
			return nil
		}
		if l := n.Status.LastDelivery; l == nil || !l.Time.After(c.last.Time.Time) {
			last := c.last
			n.Status.LastDelivery = &last
		}
		if c.last.Delivered {
			n.Status.Delivered++
		} else {
			n.Status.Failed++
		}
		return r.Status().Update(ctx, &n)
	})
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case refusedCount(err):
		log.FromContext(ctx).Error(err, "the delivery is not counted on its notifier: the write was refused",
			"notifier", c.notifier.Name, "run", c.last.Run)
		return nil
	}
	return err
}

// refusedCount: err ends a count for good (NotFound, Forbidden, Invalid).
func refusedCount(err error) bool {
	return apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err)
}

// countPassBackoff is the short attempt of a pass at a kept count: the
// long backoff belongs to the try's goroutine, not to a worker.
var countPassBackoff = wait.Backoff{Steps: 2, Duration: 50 * time.Millisecond, Factor: 1, Jitter: 0.5}

// countUnfinished writes the counts kept for the Run key, one short
// attempt each; those still failing stay kept, and the error asks for
// another pass.
func (r *DeliveryReconciler) countUnfinished(ctx context.Context, key types.NamespacedName) error {
	r.mu.Lock()
	list := r.unfinished[key]
	delete(r.unfinished, key)
	r.mu.Unlock()
	var errs []error
	var left []notifierCount
	for _, c := range list {
		if err := r.count(ctx, c, countPassBackoff); err != nil {
			errs = append(errs, err)
			left = append(left, c)
		}
	}
	if len(left) > 0 {
		r.mu.Lock()
		if r.unfinished == nil {
			r.unfinished = map[types.NamespacedName][]notifierCount{}
		}
		r.unfinished[key] = append(r.unfinished[key], left...)
		r.mu.Unlock()
	}
	return errors.Join(errs...)
}

// hasUnfinished says whether counts are kept for the Run key.
func (r *DeliveryReconciler) hasUnfinished(key types.NamespacedName) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.unfinished[key]) > 0
}

// requeue is how long until the earliest next try of run's Pending
// entries not in flight (a try in flight asks for a pass when it ends)
// and not waiting for a slot (the caller requeues those); zero (no
// requeue) when there is none. MaxWait caps it.
func (r *DeliveryReconciler) requeue(run *v1alpha1.Run, waiting ...string) time.Duration {
	var d time.Duration
	found := false
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range run.Status.Notifications {
		if e.State != v1alpha1.NotificationPending || r.flying[flightKey{run: run.UID, notifier: e.Notifier}] ||
			slices.Contains(waiting, e.Notifier) {
			continue
		}
		wait := dueAgain
		if e.NextTryTime != nil {
			wait = max(e.NextTryTime.Time.Sub(now), dueAgain)
		}
		if !found || wait < d {
			d, found = wait, true
		}
	}
	if found && r.MaxWait > 0 {
		d = min(d, r.MaxWait)
	}
	return d
}

// nextWait is the wait before the next try after tries failed tries, and
// false once notify.MaxTries have failed.
func (r *DeliveryReconciler) nextWait(tries int) (time.Duration, bool) {
	if r.Waits == nil {
		return notify.NextWait(tries)
	}
	switch {
	case tries < 1:
		return 0, true
	case tries >= notify.MaxTries:
		return 0, false
	}
	return r.Waits[tries-1], true
}

// client is Notify, or for a reconciler driven by hand without one, a
// client of its own made once.
func (r *DeliveryReconciler) client() *notify.Client {
	if r.Notify != nil {
		return r.Notify
	}
	r.ownOnce.Do(func() { r.own = notify.NewClient(notify.Options{AllowAnyAddress: r.AllowAny}) })
	return r.own
}

func (r *DeliveryReconciler) projectState(namespace string) ProjectState {
	if r.Projects == nil {
		return ProjectReady
	}
	return r.Projects.State(namespace)
}

func (r *DeliveryReconciler) reader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

func (r *DeliveryReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
