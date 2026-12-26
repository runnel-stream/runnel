package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

// Reasons of the Pipeline condition v1alpha1.ConditionValid.
const (
	reasonValid   = "Valid"
	reasonInvalid = "Invalid"
)

// PipelineReconciler marks Pipelines valid or invalid. It reads the
// Pipeline, the Rills its rill nodes name and the Credentials its nodes'
// needs choose: what needs an image (or a registry, or a secret) is
// checked when a Run starts, so an image node's credentials are checked
// here for its inline needs only. A rill installed or removed, or its
// registry changed, brings back the Pipelines naming it; a Credential
// changed brings back every Pipeline that may need one.
type PipelineReconciler struct {
	client.Client
	// DeniedNamespaces are namespaces where Runs are refused (see
	// Config.DeniedNamespaces); a Pipeline there is invalid.
	DeniedNamespaces []string
	// AllowHosts is Config.RegistryAllowHosts: a rill whose registry host
	// is not on it makes the Pipeline invalid.
	AllowHosts []string
}

// SetupWithManager registers the reconciler with mgr. Only spec changes
// (generation) are looked at.
func (r *PipelineReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Pipeline{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// A registry's scan writes its status only: spec changes (and
		// creation and deletion) of Rills and RillRegistries matter.
		Watches(&v1alpha1.Rill{}, handler.EnqueueRequestsFromMapFunc(r.pipelinesNaming),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&v1alpha1.RillRegistry{}, handler.EnqueueRequestsFromMapFunc(r.pipelinesNaming),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		// A Credential's status is the broker's: its spec matters.
		Watches(&v1alpha1.Credential{}, handler.EnqueueRequestsFromMapFunc(r.pipelinesNeedingCredentials),
			builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

// pipelinesNaming maps a Rill to the Pipelines with a node naming one of
// its versions, and a RillRegistry to every Pipeline with a rill node.
func (r *PipelineReconciler) pipelinesNaming(ctx context.Context, obj client.Object) []reconcile.Request {
	_, isRill := obj.(*v1alpha1.Rill)
	var list v1alpha1.PipelineList
	if err := r.List(ctx, &list); err != nil {
		log.FromContext(ctx).Error(err, "listing pipelines for a rill change", "object", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for _, p := range list.Items {
		if slices.ContainsFunc(p.Spec.Nodes, func(n v1alpha1.Node) bool {
			if n.Rill == "" {
				return false
			}
			name, _, _ := strings.Cut(n.Rill, "@")
			return !isRill || name == obj.GetName()
		}) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&p)})
		}
	}
	return out
}

// pipelinesNeedingCredentials maps a Credential to every Pipeline with a
// node that may need one (hasCredentialNeeds).
func (r *PipelineReconciler) pipelinesNeedingCredentials(ctx context.Context, obj client.Object) []reconcile.Request {
	var list v1alpha1.PipelineList
	if err := r.List(ctx, &list); err != nil {
		log.FromContext(ctx).Error(err, "listing pipelines for a credential change", "credential", obj.GetName())
		return nil
	}
	var out []reconcile.Request
	for _, p := range list.Items {
		if hasCredentialNeeds(p.Spec) {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&p)})
		}
	}
	return out
}

// Reconcile sets the Valid condition and observedGeneration of one Pipeline.
func (r *PipelineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p v1alpha1.Pipeline
	if err := r.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	before := p.Status.DeepCopy()
	cond := metav1.Condition{Type: v1alpha1.ConditionValid, Status: metav1.ConditionTrue,
		Reason: reasonValid, ObservedGeneration: p.Generation}
	err := deniedNamespace(r.DeniedNamespaces, p.Namespace)
	if err == nil {
		err = validatePipeline(p.Spec)
	}
	if err == nil {
		serr := r.checkRills(ctx, p.Spec)
		if serr == nil {
			serr = r.checkCredentials(ctx, p.Namespace, p.Spec)
		}
		if serr != nil {
			if !serr.permanent {
				return ctrl.Result{}, serr
			}
			err = errors.New(serr.msg)
		}
	}
	if err != nil {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, reasonInvalid, conditionMessage(oneLine(err))
	}
	meta.SetStatusCondition(&p.Status.Conditions, cond)
	p.Status.ObservedGeneration = p.Generation
	if equality.Semantic.DeepEqual(before, &p.Status) {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, r.Status().Update(ctx, &p)
}

// maxSpecJSON is the largest Pipeline spec, as JSON, a Run can start
// with: the start sequence freezes the spec in Run.status, which must stay
// well inside the API server's object size limit next to the rest of the
// status.
const maxSpecJSON = 512 << 10

// checkSpecSize refuses a spec whose JSON exceeds maxSpecJSON.
func checkSpecSize(spec v1alpha1.PipelineSpec) error {
	b, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("pipeline spec: %v", err)
	}
	if len(b) > maxSpecJSON {
		return fmt.Errorf("the pipeline spec is %d bytes of JSON, over the limit of %d bytes (512 KiB) that a run can freeze in its status", len(b), maxSpecJSON)
	}
	return nil
}

// validatePipeline is what can be checked of spec without its images. A
// params schema over a schema limit or outside the subset
// (params.CheckSchema) is reported as run start reports it
// (params.Effective).
func validatePipeline(spec v1alpha1.PipelineSpec) error {
	if err := checkSpecSize(spec); err != nil {
		return err
	}
	if spec.Params != nil {
		err := params.CheckSchema(spec.Params.Raw)
		if params.IsSubsetError(err) {
			return fmt.Errorf("the pipeline's params schema is invalid: %w", err)
		}
		if err != nil {
			return fmt.Errorf("the pipeline's params schema is over a limit: %w", err)
		}
	}
	if err := pipeline.ValidateStructure(spec); err != nil {
		return err
	}
	return params.CheckPlaceholders(spec)
}

// checkRills checks that each rill node names an installed version, as
// run start resolves it (rillImage). A permanent stepError is the verdict;
// a transient one is retried.
func (r *PipelineReconciler) checkRills(ctx context.Context, spec v1alpha1.PipelineSpec) *stepError {
	for _, n := range spec.Nodes {
		if n.Rill == "" {
			continue
		}
		if _, _, serr := rillImage(ctx, r.Client, n.Rill, r.AllowHosts); serr != nil {
			return nodeStep(n.ID, serr)
		}
	}
	return nil
}

// checkCredentials checks each node's credential choices as run start
// makes them (resolveCredentials), after checkRills, in the project of
// namespace. A rill node's needs are its rill's and its own; a node whose
// image is looked up at start has only its inline needs here, and a
// credential it names for a kind only its image may declare is left to
// the start.
func (r *PipelineReconciler) checkCredentials(ctx context.Context, namespace string, spec v1alpha1.PipelineSpec) *stepError {
	if !hasCredentialNeeds(spec) {
		return nil
	}
	var ns corev1.Namespace
	err := r.Get(ctx, types.NamespacedName{Name: namespace}, &ns)
	if err != nil && !apierrors.IsNotFound(err) {
		return waiting(err, "waiting to read namespace %s", namespace)
	}
	project := namespaceProject(&ns) // a namespace not found has none
	for _, n := range spec.Nodes {
		var desc *pipeline.Descriptor
		switch {
		case n.Rill != "":
			info, _, serr := rillImage(ctx, r.Client, n.Rill, r.AllowHosts)
			if serr != nil {
				return nodeStep(n.ID, serr)
			}
			desc = info.Descriptor
		case pipeline.NeedsImage(n) && len(n.Credentials) > 0:
			n.Credentials = maps.Clone(n.Credentials)
			maps.DeleteFunc(n.Credentials, func(kind string, _ v1alpha1.CredentialName) bool {
				return !slices.ContainsFunc(n.Needs, func(need v1alpha1.NodeNeed) bool { return need.Kind == kind })
			})
		}
		if _, err := resolveCredentials(ctx, r.Client, project, n, desc); err != nil {
			var serr *stepError
			if errors.As(err, &serr) {
				return serr
			}
			return waiting(err, "waiting to check the credentials of node %q", n.ID)
		}
	}
	return nil
}

// deniedNamespace refuses namespace when it is in denied.
func deniedNamespace(denied []string, namespace string) error {
	if slices.Contains(denied, namespace) {
		return fmt.Errorf("runs are not allowed in namespace %s", namespace)
	}
	return nil
}

// maxConditionMessage is the API's limit on a condition message.
const maxConditionMessage = 32768

// conditionMessage cuts msg to what a condition message may hold.
func conditionMessage(msg string) string {
	if len(msg) <= maxConditionMessage {
		return msg
	}
	const more = "..."
	return strings.ToValidUTF8(msg[:maxConditionMessage-len(more)], "") + more
}
