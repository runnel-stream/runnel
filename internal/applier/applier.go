// Package applier makes one environment namespace match its Bundle: it
// applies the Bundle's Pipelines, Queues, Schedules and Notifiers by
// server-side apply, as field manager names.ApplierManager, labelled
// names.LabelBundle, and prunes the labelled ones the Bundle no longer
// holds. Objects without that label are never changed or deleted.
//
// The Bundle is the only gate on what reaches the namespace (its CRD checks
// nothing inside spec.objects): an object of another kind, of another
// namespace, without a name or with a name used before in the Bundle is
// refused and reported in status.objects; the others still apply.
package applier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// The condition of the Bundle's status.
const (
	// ConditionApplied is true when every object of the spec was applied.
	ConditionApplied = "Applied"
	ReasonAllApplied = "AllApplied"
	ReasonSomeFailed = "SomeFailed"
	// ReasonPruneFailed: every object applied, but a pruning failed.
	ReasonPruneFailed = "PruneFailed"
)

// unknownKind is the status kind of an object that could not be decoded.
const unknownKind = "<unknown>"

// allowed are the kinds a Bundle may hold, all of v1alpha1.
var allowed = []string{"Pipeline", "Queue", "Schedule", "Notifier"}

// Reconciler applies the Bundle names.BundleName of Namespace; it ignores
// every other request.
type Reconciler struct {
	Client    client.Client
	Namespace string
}

// Setup registers a Reconciler for namespace with mgr. It watches the
// Bundle, and the labelled Pipelines, Queues, Schedules and Notifiers, so
// one changed or deleted by hand is applied again; and the deletion of any
// of them in the namespace, so an object the Bundle names but that was
// refused as made by someone else is applied once that one is gone.
func Setup(mgr ctrl.Manager, namespace string) error {
	r := &Reconciler{Client: mgr.GetClient(), Namespace: namespace}
	ours := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == namespace && o.GetName() == names.BundleName
	})
	labelled := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetNamespace() == namespace && o.GetLabels()[names.LabelBundle] == names.BundleName
	})
	// Generation changes only: status writes (the applier's own on the
	// Bundle, the operator's on Pipelines, Queues, Schedules and
	// Notifiers) start no pass.
	changed := predicate.And(labelled, predicate.GenerationChangedPredicate{})
	deleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc:  func(e event.DeleteEvent) bool { return e.Object.GetNamespace() == namespace },
	}
	objects := builder.WithPredicates(predicate.Or[client.Object](changed, deleted))
	toBundle := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: namespace, Name: names.BundleName}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(names.ApplierName).
		For(&v1alpha1.Bundle{}, builder.WithPredicates(ours, predicate.GenerationChangedPredicate{})).
		Watches(&v1alpha1.Pipeline{}, toBundle, objects).
		Watches(&v1alpha1.Queue{}, toBundle, objects).
		Watches(&v1alpha1.Schedule{}, toBundle, objects).
		Watches(&v1alpha1.Notifier{}, toBundle, objects).
		Complete(r)
}

// Reconcile is one pass: apply the accepted objects, prune the labelled
// objects the Bundle no longer names, write the status if it changed.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != r.Namespace || req.Name != names.BundleName {
		return ctrl.Result{}, nil
	}
	var b v1alpha1.Bundle
	if err := r.Client.Get(ctx, req.NamespacedName, &b); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	objects, keep, notOurs, retry := r.applyAll(ctx, b.Spec.Objects)
	pruneErr := r.prune(ctx, keep)

	failed := 0
	for _, o := range objects {
		if !o.Applied {
			failed++
		}
	}
	cond := metav1.Condition{Type: ConditionApplied, ObservedGeneration: b.Generation}
	switch {
	case failed > 0:
		cond.Status, cond.Reason = metav1.ConditionFalse, ReasonSomeFailed
		cond.Message = fmt.Sprintf("%d of %d objects not applied", failed, len(objects))
	case pruneErr != nil:
		cond.Status, cond.Reason = metav1.ConditionFalse, ReasonPruneFailed
		cond.Message = fmt.Sprintf("%d objects applied", len(objects))
	default:
		cond.Status, cond.Reason = metav1.ConditionTrue, ReasonAllApplied
		cond.Message = fmt.Sprintf("%d objects applied", len(objects))
	}
	if pruneErr != nil {
		cond.Message += "; prune: " + pruneErr.Error()
	}

	status := *b.Status.DeepCopy()
	status.AppliedRevision = b.Spec.Revision
	status.Objects = objects
	meta.SetStatusCondition(&status.Conditions, cond)
	if !equality.Semantic.DeepEqual(status, b.Status) {
		b.Status = status
		if err := r.Client.Status().Update(ctx, &b); err != nil {
			return ctrl.Result{}, fmt.Errorf("bundle status: %w", err)
		}
	}
	if err := errors.Join(retry, pruneErr); err != nil {
		return ctrl.Result{}, err
	}
	if notOurs {
		// The deletion of the object in the way starts a pass; this is
		// the fallback should that event be missed (it is also handed
		// over by labelling it, which no watch here sees).
		return ctrl.Result{RequeueAfter: notOursRecheck}, nil
	}
	return ctrl.Result{}, nil
}

// notOursRecheck is how often a pass is made while an object of the
// Bundle is refused because someone else's object holds its name.
const notOursRecheck = time.Minute

// keptSuffix ends the message of an object that failed while an earlier
// version, applied by the applier, is still in the namespace.
const keptSuffix = "; previous version kept"

// objectKey names an object of the Bundle.
type objectKey struct{ kind, name string }

// applyAll applies every acceptable object of raw. It returns the status
// of each, in order; the objects prune keeps: those accepted, whether or
// not their apply succeeded, and those of an allowed kind with a name that
// the rules refused, so a mistake in an entry never deletes the object it
// meant to change; whether an object was refused as someone else's; and
// the errors worth a retry (not the API server's refusals of an object,
// which only a new Bundle mends).
func (r *Reconciler) applyAll(ctx context.Context, raw []runtime.RawExtension) (
	statuses []v1alpha1.BundleObjectStatus, keep map[objectKey]bool, notOurs bool, _ error) {
	statuses = make([]v1alpha1.BundleObjectStatus, 0, len(raw))
	keep = map[objectKey]bool{}
	accepted := map[objectKey]bool{}
	var retry []error
	for _, ext := range raw {
		u, st, ok, dup := r.check(ext, accepted)
		k := objectKey{st.Kind, st.Name}
		failed, theirs := !ok, false
		if ok {
			accepted[k] = true
			if err := r.apply(ctx, u); err != nil {
				failed = true
				st.Message = err.Error()
				var no errNotOurs
				if errors.As(err, &no) {
					theirs, notOurs = true, true
				} else if !permanent(err) {
					retry = append(retry, fmt.Errorf("%s %s: %w", u.GetKind(), u.GetName(), err))
				}
			} else {
				st.Applied = true
			}
		}
		if slices.Contains(allowed, st.Kind) && st.Name != "" {
			keep[k] = true
			// A duplicate's object is the earlier entry's, and one refused
			// as someone else's is not the applier's.
			if failed && !dup && !theirs {
				kept, err := r.labelledExists(ctx, st.Kind, st.Name)
				if err != nil {
					retry = append(retry, err)
				} else if kept {
					st.Message += keptSuffix
				}
			}
		}
		statuses = append(statuses, st)
	}
	return statuses, keep, notOurs, errors.Join(retry...)
}

// labelledExists tells whether an object of kind and name, labelled as
// applied by the applier, is in the namespace.
func (r *Reconciler) labelledExists(ctx context.Context, kind, name string) (bool, error) {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind(kind))
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: r.Namespace, Name: name}, cur)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("%s %s: %w", kind, name, err)
	}
	return cur.GetLabels()[names.LabelBundle] == names.BundleName, nil
}

// check decodes ext and applies the Bundle's rules to it; seen holds the
// objects accepted before it. When ok, u is ready to apply: in the
// applier's namespace, labelled, without server-set fields. dup tells a
// refusal as a duplicate of an accepted object.
func (r *Reconciler) check(ext runtime.RawExtension, seen map[objectKey]bool) (u *unstructured.Unstructured, st v1alpha1.BundleObjectStatus, ok, dup bool) {
	st = v1alpha1.BundleObjectStatus{Kind: unknownKind}
	content, err := decode(ext)
	if err != nil {
		st.Message = "undecodable object: " + err.Error()
		return nil, st, false, false
	}
	u = &unstructured.Unstructured{Object: content}
	if kind := u.GetKind(); kind != "" {
		st.Kind = kind
	}
	st.Name = u.GetName()
	gv := v1alpha1.GroupVersion.String()
	only := fmt.Sprintf("(only %s and %s of %s)",
		strings.Join(allowed[:len(allowed)-1], ", "), allowed[len(allowed)-1], gv)
	switch {
	case !slices.Contains(allowed, u.GetKind()):
		st.Message = fmt.Sprintf("kind %s is not allowed %s", st.Kind, only)
	case u.GetAPIVersion() != gv:
		st.Message = fmt.Sprintf("apiVersion %q of kind %s is not allowed %s", u.GetAPIVersion(), u.GetKind(), only)
	case u.GetName() == "":
		st.Message = "missing metadata.name"
	case len(validation.IsDNS1123Subdomain(u.GetName())) > 0:
		st.Message = "invalid metadata.name " + u.GetName()
	case u.GetNamespace() != "" && u.GetNamespace() != r.Namespace:
		st.Message = fmt.Sprintf("metadata.namespace %s is not this environment's namespace %s", u.GetNamespace(), r.Namespace)
	case seen[objectKey{u.GetKind(), u.GetName()}]:
		st.Message = fmt.Sprintf("duplicate name %s for kind %s", u.GetName(), u.GetKind())
		return nil, st, false, true
	case u.GetKind() == "Notifier" && notifierURL(content) != "":
		st.Message = notifierURL(content)
	default:
		prepare(u, r.Namespace)
		if u.GetKind() == "Notifier" {
			dropTestMark(u)
		}
		return u, st, true, false
	}
	return nil, st, false, false
}

// notifierURL is the refusal of a Notifier holding a URL anywhere, or
// nested deeper than names.MaxScanDepth (names.URLRefusal: a path and why,
// never the URL), "" otherwise: the console refuses one before it writes
// the Bundle, and a Bundle written around the console gets the same rule
// here.
func notifierURL(content map[string]any) string {
	return names.URLRefusal(content)
}

// dropTestMark takes the test-delivery annotation out of a Notifier to
// apply: only the console's send test sets it, on the live object.
func dropTestMark(u *unstructured.Unstructured) {
	ann := u.GetAnnotations()
	if _, ok := ann[names.AnnotationTestDelivery]; !ok {
		return
	}
	delete(ann, names.AnnotationTestDelivery)
	u.SetAnnotations(ann)
}

// apply server-side applies u, unless an object of its name exists that
// the applier did not make: that one is never touched.
func (r *Reconciler) apply(ctx context.Context, u *unstructured.Unstructured) error {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(u.GroupVersionKind())
	err := r.Client.Get(ctx, client.ObjectKeyFromObject(u), cur)
	switch {
	case err == nil:
		if cur.GetLabels()[names.LabelBundle] != names.BundleName {
			return errNotOurs{kind: u.GetKind(), name: u.GetName()}
		}
	case !apierrors.IsNotFound(err):
		return err
	}
	return r.Client.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(names.ApplierManager), client.ForceOwnership)
}

// errNotOurs refuses an object that exists without the bundle label.
type errNotOurs struct{ kind, name string }

func (e errNotOurs) Error() string {
	return fmt.Sprintf("%s %s exists and was not applied by %s (no label %s=%s); it is left alone: "+notOursHint,
		e.kind, e.name, names.ApplierManager, names.LabelBundle, names.BundleName)
}

// notOursHint ends the message of errNotOurs.
const notOursHint = "delete it or add the label to hand it over"

// permanent tells the errors that a retry of the same Bundle cannot mend.
func permanent(err error) bool {
	var notOurs errNotOurs
	return errors.As(err, &notOurs) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) ||
		apierrors.IsUnsupportedMediaType(err)
}

// prune deletes the labelled objects of the allowed kinds in the namespace
// that keep does not hold.
func (r *Reconciler) prune(ctx context.Context, keep map[objectKey]bool) error {
	sel := client.MatchingLabels{names.LabelBundle: names.BundleName}
	var errs []error
	for _, kind := range allowed {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind(kind + "List"))
		if err := r.Client.List(ctx, list, client.InNamespace(r.Namespace), sel); err != nil {
			errs = append(errs, fmt.Errorf("list %ss: %w", strings.ToLower(kind), err))
			continue
		}
		for i := range list.Items {
			o := &list.Items[i]
			if keep[objectKey{kind, o.GetName()}] || o.GetDeletionTimestamp() != nil {
				continue
			}
			// The precondition guards against deleting an object that was
			// replaced since the list.
			uid := o.GetUID()
			if err := r.Client.Delete(ctx, o, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
				errs = append(errs, fmt.Errorf("delete %s %s: %w", kind, o.GetName(), err))
			}
		}
	}
	return errors.Join(errs...)
}

// decode returns the JSON object of ext.
func decode(ext runtime.RawExtension) (map[string]any, error) {
	if len(ext.Raw) == 0 && ext.Object != nil {
		return runtime.DefaultUnstructuredConverter.ToUnstructured(ext.Object)
	}
	var content map[string]any
	if err := json.Unmarshal(ext.Raw, &content); err != nil {
		return nil, err
	}
	if content == nil {
		return nil, errors.New("not a JSON object")
	}
	return content, nil
}

// prepare puts u in namespace with the bundle label and removes what the
// server sets or what would hand the object's lifetime to someone else:
// owner references (garbage collection) and finalizers (they would hold up
// a prune; the operator's own finalizers are kept, being its fields).
func prepare(u *unstructured.Unstructured, namespace string) {
	u.SetGroupVersionKind(schema.FromAPIVersionAndKind(u.GetAPIVersion(), u.GetKind()))
	u.SetNamespace(namespace)
	labels := u.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[names.LabelBundle] = names.BundleName
	u.SetLabels(labels)
	for _, f := range names.BundleStrippedMetadata {
		unstructured.RemoveNestedField(u.Object, "metadata", f)
	}
	unstructured.RemoveNestedField(u.Object, "status")
}
