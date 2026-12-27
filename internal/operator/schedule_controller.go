package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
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
	"runnel.stream/runnel/internal/schedule"
)

// Reasons of a Schedule's Ready condition besides those it shares with a
// Queue (reasonNotEnrolled, reasonNoAccess, reasonNoPipeline,
// reasonRunNameTaken). A suspended, valid Schedule is Ready.
const (
	reasonScheduleReady   = "Ready"
	reasonInvalidCron     = "InvalidCron"
	reasonUnknownTimeZone = "UnknownTimeZone"
)

// Reasons of the Events the Schedule controller emits on a Schedule.
const (
	eventScheduleFired   = "Fired"
	eventMissedDeadline  = "MissedDeadline"
	eventPreviousRunning = "PreviousRunning"
	scheduleEventAction  = "Schedule"
	// eventRunNameTaken is shared with the dispatcher.
)

const (
	// scheduleControllerName names the Schedule controller in logs.
	scheduleControllerName = "schedule"
	scheduleKind           = "Schedule"
	// defaultScheduleMaxWait is ScheduleReconciler.MaxWait when zero.
	defaultScheduleMaxWait = time.Hour
	// scheduleConcurrency is how many Schedules are reconciled at once.
	scheduleConcurrency = 4
	// statusConflictRequeue is when a pass whose status write conflicted
	// (it read a Schedule the cache had not yet updated) runs again.
	statusConflictRequeue = 100 * time.Millisecond
)

// ScheduleReconciler starts the Runs of each Schedule at its fire times
// (internal/schedule holds the rules) and records the outcome in the
// Schedule's status. It puts no finalizer on a Schedule and no owner
// reference on its Runs: a Schedule deleted leaves its Runs alone.
type ScheduleReconciler struct {
	client.Client
	// Projects tells which namespaces are enrolled; SetupWithManager
	// requires it. Nil, for a reconciler driven by hand, counts every
	// namespace as ready.
	Projects *Projects
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// MaxWait caps every RequeueAfter; zero means 1 h.
	MaxWait time.Duration
	// Recorder emits Events on Schedules; nil means the manager's.
	Recorder events.EventRecorder
	// StartCheck is how often, until the controller runs, SetupWithManager's
	// Runnable checks whether Schedules are servable; zero means 10 s.
	StartCheck time.Duration

	// apiReader reads straight from the API server; set by
	// SetupWithManager, nil means the embedded client.
	apiReader client.Reader
}

// SetupWithManager registers the controller with mgr. As the queue
// dispatcher's, it is not built here: a leader-elected gatedStarter
// (gated_start.go) builds and starts it once Schedules are servable, so
// that an operator whose deploy/base is old still becomes ready. It
// watches Schedules (generation changes), the Runs that carry a
// Schedule's label (creation, deletion, phase), and Pipelines (a Schedule
// waiting for its pipeline is Ready once it appears).
func (r *ScheduleReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Projects == nil {
		return errors.New("operator: the Schedule controller needs Projects")
	}
	if r.StartCheck < 0 {
		return fmt.Errorf("operator: schedule start check interval %s is negative", r.StartCheck)
	}
	if r.MaxWait < 0 {
		return fmt.Errorf("operator: schedule max wait %s is negative", r.MaxWait)
	}
	r.apiReader = mgr.GetAPIReader()
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder(names.OperatorName)
	}
	return mgr.Add(&gatedStarter{
		mgr:   mgr,
		name:  scheduleControllerName,
		list:  func() client.ObjectList { return &v1alpha1.ScheduleList{} },
		obj:   &v1alpha1.Schedule{},
		build: r.newController,
		every: r.StartCheck,
	})
}

// newController builds the controller, not registered with mgr; its
// options follow mgr's controller defaults, and name validation is
// skipped, since a rebuilt controller has the same name.
func (r *ScheduleReconciler) newController(mgr ctrl.Manager) (controller.Controller, error) {
	skip := true
	opts := controller.Options{Reconciler: r, MaxConcurrentReconciles: scheduleConcurrency, SkipNameValidation: &skip}
	opts.DefaultFromConfig(mgr.GetControllerOptions())
	logger := mgr.GetLogger().WithValues("controller", scheduleControllerName, "controllerGroup", v1alpha1.GroupVersion.Group, "controllerKind", scheduleKind)
	opts.LogConstructor = func(req *reconcile.Request) logr.Logger {
		if req == nil {
			return logger
		}
		return logger.WithValues(scheduleKind, req.String(), "namespace", req.Namespace, "name", req.Name)
	}
	c, err := controller.NewUnmanaged(scheduleControllerName, opts)
	if err != nil {
		return nil, err
	}
	ca := mgr.GetCache()
	for _, src := range []source.Source{
		source.Kind[client.Object](ca, &v1alpha1.Schedule{}, &handler.EnqueueRequestForObject{}, predicate.GenerationChangedPredicate{}),
		source.Kind[client.Object](ca, &v1alpha1.Run{}, handler.EnqueueRequestsFromMapFunc(scheduleOfRun), runPhaseChanged()),
		source.Kind[client.Object](ca, &v1alpha1.Pipeline{}, handler.EnqueueRequestsFromMapFunc(r.schedulesOfPipeline)),
	} {
		if err := c.Watch(src); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// runPhaseChanged passes the creation and deletion of a Run and a change
// of its phase.
func runPhaseChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		o, ok1 := e.ObjectOld.(*v1alpha1.Run)
		n, ok2 := e.ObjectNew.(*v1alpha1.Run)
		if !ok1 || !ok2 {
			return true
		}
		return o.Status.Phase != n.Status.Phase
	}}
}

// scheduleOfRun maps a Run to the Schedule its label names.
func scheduleOfRun(_ context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[names.LabelSchedule]
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
}

// schedulesOfPipeline maps a Pipeline to the Schedules of its namespace
// that name it. As queuesOfPipeline: a handler left on the shared Pipeline
// informer by a start that failed sees ctx ended and reads nothing, lest a
// cached List bring back a Schedule informer that never syncs.
func (r *ScheduleReconciler) schedulesOfPipeline(ctx context.Context, obj client.Object) []reconcile.Request {
	if ctx.Err() != nil {
		return nil
	}
	var list v1alpha1.ScheduleList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "listing the schedules of a pipeline", "namespace", obj.GetNamespace(), "pipeline", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for _, s := range list.Items {
		if s.Spec.PipelineRef.Name == obj.GetName() {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: s.Namespace, Name: s.Name}})
		}
	}
	return out
}

var scheduleIsReady = readyState{status: metav1.ConditionTrue, reason: reasonScheduleReady}

// Reconcile is one pass over a Schedule:
//  1. a Schedule that is gone: nothing (its Runs stay);
//  2. its readiness: the namespace enrolled, the cron and time zone
//     parsed, the pipeline present;
//  3. its anchor (the base's creation, last edit of cron or timeZone, last
//     resume) brought up to date, and written in a status update of its
//     own before anything fires;
//  4. lastRun's phase refreshed from the cache;
//  5. suspended or not Ready: no next fire time, the condition written;
//  6. the latest due fire time decided on (schedule.Decide): waited for,
//     skipped as missed, skipped as overlapping, or fired, by creating the
//     Run named for it; the outcome written in one status update, with
//     the optimistic lock, so that a pass on a stale Schedule repeats.
//
// A conflict on a status write (the pass started on a cached Schedule
// older than the last write, as a fire's own Run event does) is a quiet
// requeue, not an error. The Events of an outcome are emitted only after
// the write that records it.
//
// The Run's name is fixed by the fire time, so a fire repeated after a
// lost status write finds its Run and records it: never two Runs. A pass
// on a cached Schedule that predates the write recording a fire, whose Run
// was deleted since, checks the stored Schedule before it creates: no
// second Run either.
func (r *ScheduleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Step 1.
	var s v1alpha1.Schedule
	if err := r.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	now := r.now()

	// Step 2.
	ready, spec, err := r.readiness(ctx, &s, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	if ready.reason == "" { // the namespace's cache is syncing
		return r.after(syncingRequeue), nil
	}

	// Step 3.
	a, changed := schedule.NextAnchor(anchorOf(s.Status.Anchor), s.CreationTimestamp.Time,
		s.Spec.Cron, s.Spec.TimeZone, s.Spec.Suspend, now)
	if changed {
		s.Status.Anchor = &v1alpha1.ScheduleAnchor{Time: metav1.NewTime(a.Time), Cron: a.Cron, TimeZone: a.TimeZone, Suspended: a.Suspended}
		s.Status.ObservedGeneration = s.Generation
		if err := r.Status().Update(ctx, &s); err != nil {
			return r.statusFailed(ctx, client.IgnoreNotFound(err))
		}
		// As stored: the API keeps whole seconds.
		a = *anchorOf(s.Status.Anchor)
	}
	orig := s.DeepCopy()

	// Step 4.
	if err := r.refreshLastRun(ctx, &s); err != nil {
		return ctrl.Result{}, err
	}

	// Step 5.
	if s.Spec.Suspend || ready.status != metav1.ConditionTrue {
		s.Status.NextScheduleTime = nil
		r.setCondition(&s, ready, now)
		if err := r.writeStatus(ctx, orig, &s); err != nil {
			return r.statusFailed(ctx, err)
		}
		if ready.status != metav1.ConditionTrue {
			return r.after(notReadyRequeue), nil
		}
		return ctrl.Result{}, nil
	}

	// Step 6.
	var last *time.Time
	if s.Status.LastScheduleTime != nil {
		t := s.Status.LastScheduleTime.Time
		last = &t
	}
	var d *time.Duration
	if s.Spec.StartingDeadline != nil {
		v := s.Spec.StartingDeadline.Duration
		d = &v
	}
	deadline := schedule.Deadline(d)
	dec := schedule.Decide(spec, schedule.Base(last, a), now, deadline)
	var emit func()
	switch dec.Action {
	case schedule.Wait:
	case schedule.SkipMissed:
		msg := fmt.Sprintf("missed by %s (startingDeadline %s)", now.Sub(dec.Time).Round(time.Second), deadline)
		s.Status.LastSkipped = &v1alpha1.ScheduleSkip{Time: metav1.NewTime(dec.Time), Reason: v1alpha1.SkipMissedDeadline, Message: msg}
		s.Status.LastScheduleTime = &metav1.Time{Time: dec.Time}
		emit = func() {
			r.Recorder.Eventf(&s, nil, corev1.EventTypeWarning, eventMissedDeadline, scheduleEventAction,
				"fire time %s skipped: %s", dec.Time.UTC().Format(time.RFC3339), msg)
		}
	case schedule.Fire:
		out, err := r.fire(ctx, &s, dec.Time)
		if err != nil {
			return ctrl.Result{}, err
		}
		switch {
		case out.blocked.reason != "":
			// Nothing is recorded of the fire: it is tried again until its
			// deadline passes, then skipped as missed.
			// Its Warning is emitted when the condition becomes this one,
			// not on every retry of the same fire.
			was := meta.FindStatusCondition(orig.Status.Conditions, v1alpha1.ConditionReady)
			again := was != nil && was.Status == out.blocked.status && was.Reason == out.blocked.reason && was.Message == out.blocked.msg
			s.Status.NextScheduleTime = nil
			r.setCondition(&s, out.blocked, now)
			if err := r.writeStatus(ctx, orig, &s); err != nil {
				return r.statusFailed(ctx, err)
			}
			if out.emit != nil && !again {
				out.emit()
			}
			return r.after(notReadyRequeue), nil
		case out.stale:
			// The pass read a Schedule older than the one stored: it
			// repeats on the Schedule as it is now.
			return r.after(statusConflictRequeue), nil
		case out.busy != "":
			msg := "run " + out.busy + " has not ended"
			s.Status.LastSkipped = &v1alpha1.ScheduleSkip{Time: metav1.NewTime(dec.Time), Reason: v1alpha1.SkipPreviousRunning, Message: msg}
			s.Status.LastScheduleTime = &metav1.Time{Time: dec.Time}
			emit = func() {
				r.Recorder.Eventf(&s, nil, corev1.EventTypeNormal, eventPreviousRunning, scheduleEventAction,
					"fire time %s skipped: %s", dec.Time.UTC().Format(time.RFC3339), msg)
			}
		default:
			run := out.run
			s.Status.LastScheduleTime = &metav1.Time{Time: dec.Time}
			s.Status.LastRun = &v1alpha1.ScheduleRun{Name: run.Name, Phase: run.Status.Phase}
			emit = func() {
				r.Recorder.Eventf(&s, run, corev1.EventTypeNormal, eventScheduleFired, scheduleEventAction, "started run %s", run.Name)
			}
		}
	}
	r.setCondition(&s, scheduleIsReady, now)
	s.Status.NextScheduleTime = nil
	if !dec.Next.IsZero() {
		s.Status.NextScheduleTime = &metav1.Time{Time: dec.Next}
	}
	if err := r.writeStatus(ctx, orig, &s); err != nil {
		return r.statusFailed(ctx, err)
	}
	if emit != nil {
		emit()
	}
	return r.after(r.untilNext(dec.Next, now)), nil
}

// readiness decides whether s can fire, and parses its cron. An empty
// reason: the namespace's cache is syncing.
func (r *ScheduleReconciler) readiness(ctx context.Context, s *v1alpha1.Schedule, now time.Time) (readyState, schedule.Spec, error) {
	switch r.projectState(s.Namespace) {
	case ProjectReady:
	case ProjectSyncing:
		return readyState{}, schedule.Spec{}, nil
	case ProjectNoAccess:
		return notReady(reasonNotEnrolled, "%s", noAccessMessage(r.Projects, s.Namespace)), schedule.Spec{}, nil
	default:
		return notReady(reasonNotEnrolled, "namespace %q is not enrolled: label it %s=%s and apply deploy/project"+consoleHint,
			s.Namespace, names.LabelEnvironment, names.EnvironmentEnabled), schedule.Spec{}, nil
	}
	spec, err := schedule.Parse(s.Spec.Cron, s.Spec.TimeZone, now)
	if err != nil {
		reason := reasonInvalidCron
		var se *schedule.Error
		if errors.As(err, &se) && se.Field == "timeZone" {
			reason = reasonUnknownTimeZone
		}
		return notReady(reason, "%s", err.Error()), schedule.Spec{}, nil
	}
	name := s.Spec.PipelineRef.Name
	if name == "" {
		return notReady(reasonNoPipeline, "the schedule names no pipeline: nothing fires until spec.pipelineRef is set"), spec, nil
	}
	var p v1alpha1.Pipeline
	switch err := r.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &p); {
	case apierrors.IsNotFound(err):
		return notReady(reasonNoPipeline, "pipeline %s not found: nothing fires until it exists", name), spec, nil
	case err != nil:
		return readyState{}, spec, err
	}
	return scheduleIsReady, spec, nil
}

// fireOutcome is what a fire did: one of run (the Run of the fire time,
// made now or before), busy (the Run of the Schedule that has not ended:
// skipped), blocked (RunNameTaken or NoAccess: nothing recorded) or stale
// (the stored Schedule has the fire recorded, or is another or gone: the
// pass read an old one, and nothing is done). emit, when set, emits
// blocked's Event; called only after the status write, and only when the
// condition changes to blocked.
type fireOutcome struct {
	run     *v1alpha1.Run
	busy    string
	blocked readyState
	stale   bool
	emit    func()
}

// fire starts the Run of fire time t. A Run of that name made by this
// Schedule (its UID label) means the fire happened: it is recorded, and
// not counted as a previous Run. With no such Run, the Schedule is read
// again, uncached: one whose stored lastScheduleTime is at or after t
// (the fire was recorded and its Run deleted since, while this pass read
// a cached Schedule from before the write), or that is gone or another,
// makes nothing (stale). With overlap Skip, a Run of the Schedule that has
// not ended and is not being deleted skips the fire. The Run of t is read
// uncached, so that a Run made by a pass before is never missed; the
// Schedule's other Runs are listed from the cache, where the previous
// fire's Run, as a rule made a minute or more before, already is; a Run
// that ended a moment ago may still read as running there, which skips
// this fire.
func (r *ScheduleReconciler) fire(ctx context.Context, s *v1alpha1.Schedule, t time.Time) (fireOutcome, error) {
	name := schedule.RunName(s.Name, t)
	if out, found, err := r.existing(ctx, s, name, t); err != nil || found {
		return out, err
	}
	if stale, err := r.recorded(ctx, s, t); err != nil || stale {
		return fireOutcome{stale: stale}, err
	}
	if s.Spec.Overlap != v1alpha1.OverlapAllow {
		busy, err := r.previousRunning(ctx, s)
		if err != nil || busy != "" {
			return fireOutcome{busy: busy}, err
		}
	}
	run := scheduleRun(s, t)
	err := r.Create(ctx, run)
	switch {
	case err == nil:
		log.FromContext(ctx).Info("fired", "run", run.Name, "time", t.UTC().Format(time.RFC3339))
		return fireOutcome{run: run}, nil
	case apierrors.IsAlreadyExists(err):
		out, found, err := r.existing(ctx, s, name, t)
		if err == nil && !found {
			err = fmt.Errorf("run %s/%s exists but was not found: trying again", s.Namespace, name)
		}
		return out, err
	case apierrors.IsForbidden(err):
		log.FromContext(ctx).Error(err, "creating the run of a fire time", "run", name)
		return fireOutcome{blocked: notReady(reasonNoAccess,
			"the operator may not create Runs in namespace %s: apply deploy/project again"+consoleHint, s.Namespace)}, nil
	}
	return fireOutcome{}, fmt.Errorf("creating run %s/%s: %w", s.Namespace, name, err)
}

// recorded reads s again from the API server and reports whether a fire
// at t must not be made: the stored Schedule is gone, is another (its UID
// differs), or has lastScheduleTime at or after t.
func (r *ScheduleReconciler) recorded(ctx context.Context, s *v1alpha1.Schedule, t time.Time) (bool, error) {
	var now v1alpha1.Schedule
	switch err := r.reader().Get(ctx, client.ObjectKeyFromObject(s), &now); {
	case apierrors.IsNotFound(err):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("reading schedule %s/%s: %w", s.Namespace, s.Name, err)
	}
	if now.UID != s.UID {
		return true, nil
	}
	last := now.Status.LastScheduleTime
	return last != nil && !last.Time.Before(t), nil
}

// existing reads the Run named name, uncached. found false: there is
// none. One of this Schedule is the fire's run; any other holds the name
// (RunNameTaken, with a Warning emitted by the caller after its status
// write) and is never touched.
func (r *ScheduleReconciler) existing(ctx context.Context, s *v1alpha1.Schedule, name string, t time.Time) (fireOutcome, bool, error) {
	var run v1alpha1.Run
	switch err := r.reader().Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &run); {
	case apierrors.IsNotFound(err):
		return fireOutcome{}, false, nil
	case err != nil:
		return fireOutcome{}, false, fmt.Errorf("reading run %s/%s: %w", s.Namespace, name, err)
	}
	if run.Labels[names.LabelScheduleUID] == string(s.UID) {
		return fireOutcome{run: &run}, true, nil
	}
	why := "belongs to another Schedule of this name"
	if run.Labels[names.LabelScheduleUID] == "" {
		why = "was not made by a Schedule"
	}
	at := t.UTC().Format(time.RFC3339)
	return fireOutcome{
		blocked: notReady(reasonRunNameTaken,
			"run %s for fire time %s cannot be created: a Run of that name %s", name, at, why),
		emit: func() {
			r.Recorder.Eventf(s, &run, corev1.EventTypeWarning, eventRunNameTaken, scheduleEventAction,
				"run %s for fire time %s cannot be created: a Run of that name %s", name, at, why)
		},
	}, true, nil
}

// previousRunning is the name of a Run of s that has not ended and is not
// being deleted, "" when there is none; listed from the cache (the Run
// watch keeps every Run of the namespace there; the label selector is
// matched in memory, no index needed).
func (r *ScheduleReconciler) previousRunning(ctx context.Context, s *v1alpha1.Schedule) (string, error) {
	var list v1alpha1.RunList
	if err := r.List(ctx, &list, client.InNamespace(s.Namespace),
		client.MatchingLabels{names.LabelScheduleUID: string(s.UID)}); err != nil {
		return "", fmt.Errorf("listing the runs of schedule %s/%s: %w", s.Namespace, s.Name, err)
	}
	var busy []string
	for _, run := range list.Items {
		if !run.Status.Phase.Terminal() && run.DeletionTimestamp == nil {
			busy = append(busy, run.Name)
		}
	}
	if len(busy) == 0 {
		return "", nil
	}
	sort.Strings(busy)
	return busy[len(busy)-1], nil
}

// refreshLastRun copies the phase of s's last Run, read from the cache,
// into lastRun when it changed. A Run gone, or not this Schedule's, leaves
// lastRun as it is.
func (r *ScheduleReconciler) refreshLastRun(ctx context.Context, s *v1alpha1.Schedule) error {
	if s.Status.LastRun == nil || s.Status.LastRun.Name == "" {
		return nil
	}
	var run v1alpha1.Run
	switch err := r.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: s.Status.LastRun.Name}, &run); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return err
	}
	if run.Labels[names.LabelScheduleUID] == string(s.UID) {
		s.Status.LastRun.Phase = run.Status.Phase
	}
	return nil
}

// setCondition sets the Ready condition of s to ready, as of the pass's
// now.
func (r *ScheduleReconciler) setCondition(s *v1alpha1.Schedule, ready readyState, now time.Time) {
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: ready.status, Reason: ready.reason, Message: ready.msg,
		ObservedGeneration: s.Generation, LastTransitionTime: metav1.NewTime(now),
	})
}

// statusFailed is the result of a pass whose status write returned err: a
// conflict (the pass read a Schedule older than the last write) is a quiet
// requeue, so that the pass repeats on the Schedule as it is now; any
// other error is returned.
func (r *ScheduleReconciler) statusFailed(ctx context.Context, err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		log.FromContext(ctx).V(1).Info("status write conflicted: trying again")
		return r.after(statusConflictRequeue), nil
	}
	return ctrl.Result{}, err
}

// writeStatus writes s's status when it differs from orig's, with the
// optimistic lock: a conflict is returned (statusFailed requeues it), and
// the pass repeats on the Schedule as it is now.
func (r *ScheduleReconciler) writeStatus(ctx context.Context, orig, s *v1alpha1.Schedule) error {
	s.Status.ObservedGeneration = s.Generation
	if equality.Semantic.DeepEqual(orig.Status, s.Status) {
		return nil
	}
	return client.IgnoreNotFound(r.Status().Update(ctx, s))
}

// scheduleRun is the Run of s for fire time t: named for t, labelled with
// s's name and UID and started-via=cron, annotated with t in RFC 3339, UTC;
// s's pipeline, a copy of its params, and its maxRestarts when set. No
// owner reference, no finalizer.
func scheduleRun(s *v1alpha1.Schedule, t time.Time) *v1alpha1.Run {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      schedule.RunName(s.Name, t),
			Namespace: s.Namespace,
			Labels: map[string]string{
				names.LabelSchedule:    s.Name,
				names.LabelScheduleUID: string(s.UID),
				names.StartedViaLabel:  names.StartedViaCron,
			},
			Annotations: map[string]string{names.AnnotationScheduledTime: t.UTC().Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: s.Spec.PipelineRef.Name}},
	}
	if s.Spec.Params != nil && len(s.Spec.Params.Raw) > 0 {
		run.Spec.Params = &apiextensionsv1.JSON{Raw: append([]byte(nil), s.Spec.Params.Raw...)}
	}
	if raw, ok := withFireParams(s, t); ok {
		run.Spec.Params = &apiextensionsv1.JSON{Raw: raw}
	}
	if s.Spec.MaxRestarts != nil {
		v := *s.Spec.MaxRestarts
		run.Spec.MaxRestarts = &v
	}
	return run
}

// withFireParams is s's params with its fireParams set for fire time t; ok
// is false when s has none. Dates are read in s's time zone, UTC when it
// has none or one that cannot be loaded (such a Schedule does not fire).
func withFireParams(s *v1alpha1.Schedule, t time.Time) (raw []byte, ok bool) {
	if len(s.Spec.FireParams) == 0 {
		return nil, false
	}
	loc := time.UTC
	if tz := s.Spec.TimeZone; tz != "" {
		if l, err := time.LoadLocation(tz); err == nil {
			loc = l
		}
	}
	all := map[string]json.RawMessage{}
	if s.Spec.Params != nil && len(s.Spec.Params.Raw) > 0 {
		// The CRD admits an object only; anything else gives the fire's
		// params alone, and the Run's own check says what is missing.
		_ = json.Unmarshal(s.Spec.Params.Raw, &all)
	}
	local := t.In(loc)
	for name, what := range s.Spec.FireParams {
		var v string
		switch what {
		case v1alpha1.FireTime:
			v = t.UTC().Format(time.RFC3339)
		case v1alpha1.FireDate:
			v = local.Format(time.DateOnly)
		case v1alpha1.FirePreviousDate:
			v = local.AddDate(0, 0, -1).Format(time.DateOnly)
		default:
			continue
		}
		b, _ := json.Marshal(v)
		all[name] = b
	}
	raw, err := json.Marshal(all)
	if err != nil {
		return nil, false
	}
	return raw, true
}

// anchorOf is a's value for internal/schedule; nil for none.
func anchorOf(a *v1alpha1.ScheduleAnchor) *schedule.Anchor {
	if a == nil {
		return nil
	}
	return &schedule.Anchor{Time: a.Time.Time, Cron: a.Cron, TimeZone: a.TimeZone, Suspended: a.Suspended}
}

// untilNext is how long until next; MaxWait when there is none.
func (r *ScheduleReconciler) untilNext(next, now time.Time) time.Duration {
	if next.IsZero() {
		return r.maxWait()
	}
	return max(next.Sub(now), time.Millisecond)
}

// after requeues after d, capped by MaxWait; d 0: no requeue.
func (r *ScheduleReconciler) after(d time.Duration) ctrl.Result {
	if d <= 0 {
		return ctrl.Result{}
	}
	return ctrl.Result{RequeueAfter: min(d, r.maxWait())}
}

func (r *ScheduleReconciler) maxWait() time.Duration {
	if r.MaxWait > 0 {
		return r.MaxWait
	}
	return defaultScheduleMaxWait
}

func (r *ScheduleReconciler) projectState(namespace string) ProjectState {
	if r.Projects == nil {
		return ProjectReady
	}
	return r.Projects.State(namespace)
}

func (r *ScheduleReconciler) reader() client.Reader {
	if r.apiReader != nil {
		return r.apiReader
	}
	return r.Client
}

func (r *ScheduleReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
