package operator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
)

// The defaults of a QueueSpec, for a field the API server has not
// defaulted (a Queue stored before the CRD had the default).
const (
	defaultMaxConcurrent = 1
	defaultMaxAttempts   = 3
	defaultBackoffMin    = 10 * time.Second
	defaultBackoffMax    = 10 * time.Minute
	defaultMaxRestarts   = 3
	defaultKeepFinished  = 720 * time.Hour
	defaultKeepRuns      = 24 * time.Hour
)

// queueKind is the kind of a Queue, as owner references name it.
const queueKind = "Queue"

// The messages of an ending a Run's status does not describe.
const (
	msgRunCancelled = "the run was cancelled"
	msgRunDeleted   = "the run was deleted"
	msgRunTimedOut  = "the run exceeded the queue's itemTimeout"
)

// queueSettings is a QueueSpec with every default applied.
type queueSettings struct {
	maxConcurrent, maxAttempts int
	backoffMin, backoffMax     time.Duration
	maxRestarts                int32
	keepFinished               time.Duration
	// itemTimeout 0: no limit.
	itemTimeout, keepRuns time.Duration
}

func settingsOf(q *v1alpha1.Queue) queueSettings {
	s := queueSettings{maxConcurrent: defaultMaxConcurrent, maxAttempts: defaultMaxAttempts,
		backoffMin: defaultBackoffMin, backoffMax: defaultBackoffMax,
		maxRestarts: defaultMaxRestarts, keepFinished: defaultKeepFinished, keepRuns: defaultKeepRuns}
	sp := q.Spec
	if sp.MaxConcurrent != nil {
		s.maxConcurrent = int(max(*sp.MaxConcurrent, 0))
	}
	if sp.MaxAttempts != nil {
		s.maxAttempts = int(max(*sp.MaxAttempts, 1))
	}
	if b := sp.RetryBackoff; b != nil {
		if b.Min != nil {
			s.backoffMin = b.Min.Duration
		}
		if b.Max != nil {
			s.backoffMax = b.Max.Duration
		}
	}
	if sp.MaxRestarts != nil {
		s.maxRestarts = *sp.MaxRestarts
	}
	if sp.KeepFinished != nil {
		s.keepFinished = max(sp.KeepFinished.Duration, 0)
	}
	if sp.ItemTimeout != nil {
		s.itemTimeout = max(sp.ItemTimeout.Duration, 0)
	}
	if sp.KeepRuns != nil {
		s.keepRuns = max(sp.KeepRuns.Duration, 0)
	}
	return s
}

// queueRun is the Run of attempt a of q: named from the queue, the item
// and the attempt; labelled with the queue, its UID and the item;
// annotated with the attempt, the try and the item's life; owned by q;
// carrying the dispatcher's finalizer. Its spec is q's pipeline, a's params
// unchanged (the Run controller validates them at start; params that do
// not validate fail the Run at start, which sets the item aside) and q's
// maxRestarts.
func queueRun(q *v1alpha1.Queue, a queue.Attempt) *v1alpha1.Run {
	s := settingsOf(q)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      queue.RunName(q.Name, a.ID, a.Attempt),
			Namespace: q.Namespace,
			Labels: map[string]string{
				names.LabelQueue:      q.Name,
				names.LabelQueueUID:   string(q.UID),
				names.LabelQueueItem:  a.ID,
				names.StartedViaLabel: names.StartedViaQueue,
			},
			Annotations: map[string]string{
				names.AnnotationQueueAttempt: strconv.Itoa(a.Attempt),
				names.AnnotationQueueTry:     strconv.Itoa(a.Try),
				names.AnnotationQueueLife:    a.Life,
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(q, v1alpha1.GroupVersion.WithKind(queueKind))},
			Finalizers:      []string{names.QueueFinalizer},
		},
		Spec: v1alpha1.RunSpec{MaxRestarts: &s.maxRestarts},
	}
	if q.Spec.PipelineRef != nil {
		run.Spec.PipelineRef = corev1.LocalObjectReference{Name: q.Spec.PipelineRef.Name}
	}
	if len(a.Params) > 0 {
		run.Spec.Params = &apiextensionsv1.JSON{Raw: append([]byte(nil), a.Params...)}
	}
	return run
}

// runAttempt is what a queue's Run says of the attempt it is: read back
// from its labels and annotations, never from memory.
type runAttempt struct {
	id, life     string
	attempt, try int
}

// errNoLife is the error of attemptOf for a Run without a valid life.
var errNoLife = errors.New("no valid life annotation")

// attemptOf reads the attempt of a queue's Run. An error means the Run
// was not made by the dispatcher (or was changed by hand): it is never
// reported.
func attemptOf(run *v1alpha1.Run) (runAttempt, error) {
	var a runAttempt
	a.life = run.Annotations[names.AnnotationQueueLife]
	if !queue.ValidLife(a.life) {
		return a, fmt.Errorf("%w (%s=%q)", errNoLife, names.AnnotationQueueLife, a.life)
	}
	a.id = run.Labels[names.LabelQueueItem]
	if !queue.ValidID(a.id) {
		return a, fmt.Errorf("no valid item label (%s=%q)", names.LabelQueueItem, a.id)
	}
	var err error
	if a.attempt, err = positive(run.Annotations[names.AnnotationQueueAttempt]); err != nil {
		return a, fmt.Errorf("annotation %s: %v", names.AnnotationQueueAttempt, err)
	}
	if a.try, err = positive(run.Annotations[names.AnnotationQueueTry]); err != nil {
		return a, fmt.Errorf("annotation %s: %v", names.AnnotationQueueTry, err)
	}
	if want := queue.RunName(run.Labels[names.LabelQueue], a.id, a.attempt); run.Name != want {
		return a, fmt.Errorf("its name is not %s, the name of attempt %d of item %s", want, a.attempt, a.id)
	}
	return a, nil
}

func positive(s string) (int, error) {
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%q is not a positive number", s)
	}
	return n, nil
}

// queueEnding says how a queue's Run ended, with the message to record;
// false: it has not ended. A final phase decides, before a deletion
// timestamp: a Run that ended and was then deleted ended as its phase says.
func queueEnding(run *v1alpha1.Run) (queue.Outcome, string, bool) {
	msg := queue.Truncate(run.Status.Message)
	switch run.Status.Phase {
	case v1alpha1.RunSucceeded:
		return queue.OutcomeSucceeded, msg, true
	case v1alpha1.RunFailed:
		if run.Status.FailedAtStart {
			return queue.OutcomeStartFailed, msg, true
		}
		return queue.OutcomeFailed, msg, true
	case v1alpha1.RunCancelled:
		if _, ok := run.Annotations[names.AnnotationQueueTimeout]; ok {
			if msg == "" {
				msg = msgRunTimedOut
			}
			return queue.OutcomeTimeout, msg, true
		}
		return queue.OutcomeCancelled, msgRunCancelled, true
	}
	if run.DeletionTimestamp != nil {
		return queue.OutcomeDeleted, msgRunDeleted, true
	}
	return "", "", false
}

// finishOf is what the dispatcher reports for attempt a that ended with
// outcome o and message msg, under the queue's settings s at the time of
// reporting.
func finishOf(a runAttempt, o queue.Outcome, msg string, s queueSettings) queue.Finish {
	f := queue.Finish{ID: a.id, Life: a.life, Attempt: a.attempt, Outcome: o, Message: queue.Truncate(msg)}
	final, _ := queue.Follows(o, a.try, s.maxAttempts)
	if final {
		f.Final, f.Keep = true, s.keepFinished
	} else {
		f.RetryAfter = queue.Backoff(s.backoffMin, s.backoffMax, a.try)
	}
	return f
}

// podsOfItem counts the pods of item of the Queue of queueUID in namespace
// ns that are alive: neither Succeeded nor Failed, and not past their
// deletion timestamp by more than stuckTerminating (such a pod is taken to
// be on a lost node, as every restart in Runnel takes it). Pods are found
// by the queue UID and item labels every pod of a queue's Run carries, so
// the pods of every attempt and every life of the item count.
func podsOfItem(ctx context.Context, pods client.Reader, ns, queueUID, item string, now time.Time) (alive int, err error) {
	var list corev1.PodList
	if err := pods.List(ctx, &list, client.InNamespace(ns),
		client.MatchingLabels{names.LabelQueueUID: queueUID, names.LabelQueueItem: item}); err != nil {
		return 0, err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if dt := p.DeletionTimestamp; dt != nil && now.Sub(dt.Time) > stuckTerminating {
			continue
		}
		alive++
	}
	return alive, nil
}

// eventItemTimedOut is the Event of a Run cancelled for itemTimeout.
const eventItemTimedOut = "ItemTimedOut"

// timeOut cancels run, which holds a slot and has not ended, once it is
// older than the queue's itemTimeout: spec.cancel and the timeout
// annotation in one patch, so that its ending counts as a timeout (a
// failed attempt). A Run already cancelled (by a person, or timed out
// before) is left alone: a person's cancel stays a cancel. It returns when
// run times out (or, after a conflict, when to try again), zero when it
// does not or did now.
func (r *QueueReconciler) timeOut(ctx context.Context, q *v1alpha1.Queue, s queueSettings, run *v1alpha1.Run, now time.Time) (time.Time, error) {
	if s.itemTimeout <= 0 || run.Spec.Cancel || run.DeletionTimestamp != nil {
		return time.Time{}, nil
	}
	if _, _, ended := queueEnding(run); ended {
		return time.Time{}, nil
	}
	at := run.CreationTimestamp.Add(s.itemTimeout)
	if !now.After(at) {
		return at.Add(time.Millisecond), nil
	}
	orig := run.DeepCopy()
	run.Spec.Cancel = true
	if run.Annotations == nil {
		run.Annotations = map[string]string{}
	}
	run.Annotations[names.AnnotationQueueTimeout] = now.UTC().Format(time.RFC3339)
	if err := r.Patch(ctx, run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			// The cache is behind (or a person changed the Run): looked at
			// again shortly, with a fresh copy.
			return now.Add(time.Second), nil
		}
		return time.Time{}, client.IgnoreNotFound(err)
	}
	r.Recorder.Eventf(q, run, corev1.EventTypeNormal, eventItemTimedOut, queueEventAction,
		"run %s is older than the queue's itemTimeout %s: cancelled", run.Name, s.itemTimeout)
	return time.Time{}, nil
}

// cleanUp deletes run, a Run of the queue that the dispatcher released
// (it carries no dispatcher's finalizer), once it is in a final phase, its
// final record is stored in the run history (status.history.finalRecorded,
// whose change brings the queue back) and its completion (its creation, if
// it has none) is older than keepRuns; its pods go with it. The delete is conditional on the resourceVersion read,
// so a Run that got the finalizer back since is never deleted. It returns
// when run expires, zero when it does not or was deleted now.
func (r *QueueReconciler) cleanUp(ctx context.Context, s queueSettings, run *v1alpha1.Run, now time.Time) (time.Time, error) {
	if run.DeletionTimestamp != nil || controllerutil.ContainsFinalizer(run, names.QueueFinalizer) {
		return time.Time{}, nil
	}
	switch run.Status.Phase {
	case v1alpha1.RunSucceeded, v1alpha1.RunFailed, v1alpha1.RunCancelled:
	default:
		return time.Time{}, nil
	}
	if !finalRecorded(run) {
		return time.Time{}, nil
	}
	end := run.CreationTimestamp.Time
	if ct := run.Status.CompletionTime; ct != nil {
		end = ct.Time
	}
	at := end.Add(s.keepRuns)
	if now.Before(at) {
		return at, nil
	}
	uid, rv := run.UID, run.ResourceVersion
	err := r.Delete(ctx, run, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	switch {
	case err == nil, apierrors.IsNotFound(err):
		return time.Time{}, nil
	case apierrors.IsConflict(err):
		// The cache is behind: looked at again shortly.
		return now.Add(time.Second), nil
	}
	return time.Time{}, fmt.Errorf("deleting run %s/%s after keepRuns: %w", run.Namespace, run.Name, err)
}

// finalRecorded reports whether run's final record is stored in the run
// history.
func finalRecorded(run *v1alpha1.Run) bool {
	return run.Status.History != nil && run.Status.History.FinalRecorded
}

// earliest is the earlier of a and b, a zero time standing for none.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// soonest is the shortest positive duration of ds; 0 when none is.
func soonest(ds ...time.Duration) time.Duration {
	var out time.Duration
	for _, d := range ds {
		if d > 0 && (out == 0 || d < out) {
			out = d
		}
	}
	return out
}
