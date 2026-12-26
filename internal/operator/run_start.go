package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
)

const msgCancelledBeforeStart = "cancelled before start"

// emptyConfig is what a node without a config is checked as against its
// image's config schema.
var emptyConfig = []byte("{}")

// stepError is why the start sequence stopped short of Running. A permanent
// one fails the run; a transient one leaves it Pending, retried with backoff.
// msg goes into status.message and is the same for the same inputs.
type stepError struct {
	msg       string
	permanent bool
	cause     error // transient only: what the retry is logged with
}

func (e *stepError) Error() string { return e.msg }
func (e *stepError) Unwrap() error { return e.cause }

func failed(format string, args ...any) *stepError {
	return &stepError{msg: fmt.Sprintf(format, args...), permanent: true}
}

// waiting builds a transient stepError. The message must come from stable
// inputs only (step, node, object names): error texts change between
// retries, and a changed message means a status write whose watch event
// requeues the run at once, bypassing the backoff. The cause is logged.
func waiting(cause error, format string, args ...any) *stepError {
	return &stepError{msg: fmt.Sprintf(format, args...), cause: cause}
}

// startPlan is everything the start sequence works out before it writes.
type startPlan struct {
	paramsJSON []byte
	resolved   []v1alpha1.ResolvedNode
	configMap  *corev1.ConfigMap
	// pullRegistries are the registries, by name, whose pull secrets the
	// run's rill nodes need copied into its namespace.
	pullRegistries map[string]*v1alpha1.RillRegistry
}

// start takes a Run without a phase, or Pending, to Running with its plan
// frozen in status (see the start sequence in the plan, Task 9). Each step
// is idempotent: a reconcile that stops anywhere is picked up by the next.
func (r *RunReconciler) start(ctx context.Context, run *v1alpha1.Run) (ctrl.Result, error) {
	if err := deniedNamespace(r.Cfg.DeniedNamespaces, run.Namespace); err != nil {
		return ctrl.Result{}, r.finish(ctx, run, v1alpha1.RunFailed, err.Error(), true)
	}
	if run.Spec.Cancel {
		return ctrl.Result{}, r.finish(ctx, run, v1alpha1.RunCancelled, msgCancelledBeforeStart, false)
	}

	// Step 1.
	if run.Status.Phase == "" {
		now := metav1.NewTime(r.now())
		run.Status.Phase = v1alpha1.RunPending
		run.Status.StartTime = &now
		if err := r.Status().Update(ctx, run); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Nothing is read from the namespace or frozen before it is enrolled.
	// No Event either: the operator has no rights there. The change of the
	// namespace's state brings the run back.
	if msg, ready := r.enrolment(run.Namespace); !ready {
		// While the namespace's cache syncs the message is left as it is:
		// at startup that is most namespaces, and they become Ready soon.
		if msg == "" || run.Status.Message == msg {
			return ctrl.Result{}, nil
		}
		run.Status.Message = msg
		return ctrl.Result{}, r.Status().Update(ctx, run)
	}

	// Steps 2 to 6.
	before := run.Status.DeepCopy()
	plan, serr := r.plan(ctx, run)
	if serr == nil {
		serr = r.ensurePullSecrets(ctx, run, plan.pullRegistries)
	}
	if serr == nil {
		serr = r.createConfigMap(ctx, run, plan.configMap)
	}
	if serr == nil {
		serr = r.ensureBundle(ctx, run)
	}
	if serr != nil {
		if serr.permanent {
			return ctrl.Result{}, r.finish(ctx, run, v1alpha1.RunFailed, serr.msg, true)
		}
		if r.settled(run.Namespace, serr) == nil {
			// The namespace lost its enrolment during this pass; its
			// state change brings the run back with the message.
			return ctrl.Result{}, nil
		}
		run.Status.Message = serr.msg
		if !equality.Semantic.DeepEqual(before, &run.Status) {
			if err := r.Status().Update(ctx, run); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, fmt.Errorf("run %s/%s: %w", run.Namespace, run.Name, serr)
	}

	// Step 7: one status update. Pods are created by the supervision pass
	// only once this is stored.
	run.Status.Phase = v1alpha1.RunRunning
	run.Status.Message = ""
	run.Status.Params = &apiextensionsv1.JSON{Raw: plan.paramsJSON}
	run.Status.Resolved = plan.resolved
	run.Status.Nodes = make([]v1alpha1.NodeStatus, len(plan.resolved))
	for i, n := range plan.resolved {
		run.Status.Nodes[i] = v1alpha1.NodeStatus{ID: n.ID, Phase: v1alpha1.NodePending}
	}
	return ctrl.Result{}, r.Status().Update(ctx, run)
}

// consoleHint ends every message that says to apply deploy/project: in a
// Runnel project environment the console makes the label and the bindings
// and restores them, so the fix there is in the console.
const consoleHint = " (in a Runnel project environment runnel-console manages the label and these bindings" +
	" and restores them: check the console instead)"

// noAccessMessage is the message of a Run or Queue in a ProjectNoAccess
// namespace: within the early window its enrolment is likely under way.
func noAccessMessage(p *Projects, namespace string) string {
	if p != nil && p.Enrolling(namespace) {
		return fmt.Sprintf("namespace %q is being enrolled: the operator is waiting for access (usually seconds)", namespace)
	}
	return fmt.Sprintf("namespace %q is labelled but the operator has no access there: apply deploy/project"+consoleHint, namespace)
}

// enrolment reports whether namespace is ProjectReady and, if not, the
// message a Pending run there carries (empty while its cache syncs: the
// message is then left alone).
func (r *RunReconciler) enrolment(namespace string) (msg string, ready bool) {
	switch r.projectState(namespace) {
	case ProjectReady:
		return "", true
	case ProjectNoAccess:
		return noAccessMessage(r.Projects, namespace), false
	case ProjectSyncing:
		return "", false
	}
	return fmt.Sprintf("namespace %q is not enrolled: label it %s=%s and apply deploy/project"+consoleHint,
		namespace, names.LabelEnvironment, names.EnvironmentEnabled), false
}

// ensureMeta puts on run, not being deleted, the history finalizer
// (history.go) and, while it has not started, the label
// names.LabelParentRun when it has a parent: one patch, and none when both
// are there. The merge patch touches only those fields and carries the
// resourceVersion, so it neither drops fields these types do not know nor
// overwrites a newer object; run gets the stored result, so the pass goes
// on with it. A parent name that cannot be a label value is lineage only
// and gets no label.
func (r *RunReconciler) ensureMeta(ctx context.Context, run *v1alpha1.Run) error {
	orig := run.DeepCopy()
	changed := controllerutil.AddFinalizer(run, names.HistoryFinalizer)
	if run.Spec.ParentRun != "" && (run.Status.Phase == "" || run.Status.Phase == v1alpha1.RunPending) {
		value := names.RunLabel(run.Spec.ParentRun)
		if run.Labels[names.LabelParentRun] != value && len(validation.IsValidLabelValue(value)) == 0 {
			if run.Labels == nil {
				run.Labels = map[string]string{}
			}
			run.Labels[names.LabelParentRun] = value
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return r.Patch(ctx, run, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// finish puts the run into a terminal phase. atStart sets
// status.failedAtStart: the start sequence failed the run before it was
// Running.
func (r *RunReconciler) finish(ctx context.Context, run *v1alpha1.Run, phase v1alpha1.RunPhase, msg string, atStart bool) error {
	now := metav1.NewTime(r.now())
	run.Status.Phase = phase
	run.Status.Message = msg
	run.Status.FailedAtStart = atStart
	run.Status.CompletionTime = &now
	return r.Status().Update(ctx, run)
}

// plan runs steps 2 to 5 and builds the ConfigMap of step 6. It sets
// status.pipelineSpec on run (in memory) the first time it reads the
// Pipeline; the caller's next status write stores it.
func (r *RunReconciler) plan(ctx context.Context, run *v1alpha1.Run) (*startPlan, *stepError) {
	// Step 2.
	if run.Status.PipelineSpec == nil {
		var p v1alpha1.Pipeline
		name := run.Spec.PipelineRef.Name
		err := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: name}, &p)
		switch {
		case apierrors.IsNotFound(err):
			return nil, failed("pipeline %s not found", name)
		case err != nil:
			return nil, waiting(err, "waiting to read pipeline %s", name)
		}
		if err := checkSpecSize(p.Spec); err != nil {
			return nil, failed("%s", err)
		}
		run.Status.PipelineSpec = p.Spec.DeepCopy()
		run.Status.PipelineGeneration = p.Generation
	}
	spec := *run.Status.PipelineSpec

	// Step 3.
	if err := pipeline.ValidateStructure(spec); err != nil {
		return nil, failed("invalid pipeline: %s", oneLine(err))
	}
	if err := params.CheckPlaceholders(spec); err != nil {
		return nil, failed("invalid pipeline: %s", oneLine(err))
	}
	effective, err := params.Effective(rawJSON(spec.Params), rawJSON(run.Spec.Params))
	if err != nil {
		return nil, failed("%s", oneLine(err))
	}
	paramsJSON, err := json.Marshal(effective)
	if err != nil {
		return nil, failed("params: %v", err)
	}
	// Render from the stored form, as every later attempt does.
	p, err := decodeParams(paramsJSON)
	if err != nil {
		return nil, failed("params: %v", err)
	}

	// Each node's class, read now and frozen with the rest.
	var ns corev1.Namespace
	if err := r.reader().Get(ctx, types.NamespacedName{Name: run.Namespace}, &ns); err != nil {
		return nil, waiting(err, "waiting to read namespace %s", run.Namespace)
	}
	placements := make(map[string]*v1alpha1.NodeClassPlacement, len(spec.Nodes))
	for _, n := range spec.Nodes {
		pl, serr := resolveClass(ctx, r.reader(), &ns, n)
		if serr == nil {
			serr = checkPlacedResources(n, pl)
		}
		if serr != nil {
			return nil, serr
		}
		placements[n.ID] = pl
	}

	// Step 4. A rill node takes its installed version, no registry call;
	// the registries of its pull secrets are copied from before the run
	// starts.
	images := map[string]*pipeline.ImageInfo{}
	pullRegistries := map[string]*v1alpha1.RillRegistry{}
	pullSecrets := map[string]string{} // node id → copy of its registry's pull secret
	for _, n := range spec.Nodes {
		if n.Rill != "" {
			info, reg, serr := resolveRill(ctx, r.reader(), n.Rill, r.Cfg.RegistryAllowHosts)
			if serr != nil {
				return nil, nodeStep(n.ID, serr)
			}
			images[n.ID] = info
			if reg.Spec.PullSecretName != "" {
				pullRegistries[reg.Name] = reg
				pullSecrets[n.ID] = pullSecretName(reg.Name)
			}
			continue
		}
		if !pipeline.NeedsImage(n) {
			continue
		}
		secrets, serr := r.pullSecrets(ctx, run.Namespace, n)
		if serr != nil {
			return nil, serr
		}
		info, err := r.resolveImage(ctx, n.Image, secrets)
		switch {
		case errors.Is(err, registry.ErrNotFound), errors.Is(err, registry.ErrUnauthorized):
			return nil, failed("node %q: image %s: %v", n.ID, n.Image, err)
		case err != nil:
			return nil, waiting(err, "waiting for the image registry: node %q: image %s", n.ID, n.Image)
		}
		images[n.ID] = info
	}

	// Step 5.
	resolved, err := pipeline.Resolve(spec, images)
	if err != nil {
		return nil, failed("invalid pipeline: %s", oneLine(err))
	}
	// Each node's credential choices, read now and frozen with the rest:
	// a grant or default changed later does not change this run.
	creds := make(map[string][]v1alpha1.ResolvedCredential, len(spec.Nodes))
	for _, n := range spec.Nodes {
		var desc *pipeline.Descriptor
		if info := images[n.ID]; info != nil {
			desc = info.Descriptor
		}
		rc, err := resolveCredentials(ctx, r.reader(), namespaceProject(&ns), n, desc)
		if err != nil {
			var serr *stepError
			if errors.As(err, &serr) {
				return nil, serr
			}
			return nil, waiting(err, "waiting to resolve the credentials of node %q", n.ID)
		}
		creds[n.ID] = rc
	}
	for i := range resolved {
		resolved[i].Placement = placements[resolved[i].ID]
		resolved[i].PullSecret = pullSecrets[resolved[i].ID]
		resolved[i].Credentials = creds[resolved[i].ID]
		// The locations its config schema marks sensitive, frozen so that
		// history masks the run's config by them alone.
		if info := images[resolved[i].ID]; info != nil && info.Descriptor != nil {
			resolved[i].SensitiveConfig = params.SensitivePaths(info.Descriptor.ConfigSchema).Pointers()
		}
	}
	cm, err := BuildConfigMap(run, spec, p)
	if err != nil {
		return nil, failed("%s", oneLine(err))
	}
	for _, n := range spec.Nodes {
		info := images[n.ID]
		if info == nil || info.Descriptor == nil || len(bytes.TrimSpace(info.Descriptor.ConfigSchema)) == 0 {
			continue
		}
		config := emptyConfig
		if rendered, ok := cm.Data[configKey(n.ID)]; ok {
			config = []byte(rendered)
		}
		// The rendered config holds the params' values, sensitive ones too:
		// the message stored on the Run is made from the schema alone.
		if err := params.CheckRenderedConfig(info.Descriptor.ConfigSchema, rawJSON(n.Config), config); err != nil {
			return nil, failed("node %q: config does not match the image's config schema: %s", n.ID, oneLine(err))
		}
	}
	return &startPlan{paramsJSON: paramsJSON, resolved: resolved, configMap: cm, pullRegistries: pullRegistries}, nil
}

// resolveClass is the placement of node n's pods: the NodeClass the node
// names, else the one ns names by its annotation (an empty value names
// none), as it is now; nil without a class.
func resolveClass(ctx context.Context, rd client.Reader, ns *corev1.Namespace, n v1alpha1.Node) (*v1alpha1.NodeClassPlacement, *stepError) {
	name := n.NodeClass
	if name == "" {
		name = ns.Annotations[names.AnnotationNodeClass]
	}
	if name == "" {
		return nil, nil
	}
	var nc v1alpha1.NodeClass
	err := rd.Get(ctx, types.NamespacedName{Name: name}, &nc)
	switch {
	case apierrors.IsNotFound(err):
		return nil, failed("node %q: node class %q does not exist", n.ID, name)
	case err != nil:
		return nil, waiting(err, "waiting to read node class %q of node %q", name, n.ID)
	}
	return &v1alpha1.NodeClassPlacement{
		Class:        name,
		NodeSelector: nc.Spec.NodeSelector,
		Tolerations:  nc.Spec.Tolerations,
		Resources:    nc.Spec.Resources,
	}, nil
}

// checkPlacedResources fails a node whose main container, with its class's
// resources merged in as BuildPod merges them, the API server would refuse
// in every pod: a request above its limit, or an extended resource or
// hugepages with a request but no equal limit.
func checkPlacedResources(n v1alpha1.Node, pl *v1alpha1.NodeClassPlacement) *stepError {
	if pl == nil {
		return nil
	}
	res := placedResources(n.Resources, pl)
	for _, name := range slices.Sorted(maps.Keys(res.Requests)) {
		req := res.Requests[name]
		limit, ok := res.Limits[name]
		if needsEqualLimit(name) && (!ok || req.Cmp(limit) != 0) {
			has := "none"
			if ok {
				has = limit.String()
			}
			return failed("node %q: %s needs equal request and limit, has request %s and limit %s (class %q merged)",
				n.ID, name, req.String(), has, pl.Class)
		}
		if ok && req.Cmp(limit) > 0 {
			return failed("node %q: requests %s of %s, above its limit %s (class %q merged)",
				n.ID, req.String(), name, limit.String(), pl.Class)
		}
	}
	return nil
}

// needsEqualLimit reports a resource the API server accepts a request of
// only with an equal limit: an extended resource (a domain-prefixed name
// outside kubernetes.io/) or hugepages.
func needsEqualLimit(name corev1.ResourceName) bool {
	s := string(name)
	if strings.HasPrefix(s, corev1.ResourceHugePagesPrefix) {
		return true
	}
	return strings.Contains(s, "/") && !strings.HasPrefix(s, "kubernetes.io/")
}

// resolveImage looks ref up, bounded by Config.ResolveTimeout: the
// reconcile context has no deadline, and a registry that never answers
// would otherwise hold a reconcile worker. Expiry is a transient error.
func (r *RunReconciler) resolveImage(ctx context.Context, ref string, secrets [][]byte) (*pipeline.ImageInfo, error) {
	timeout := r.Cfg.ResolveTimeout
	if timeout <= 0 {
		timeout = DefaultResolveTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.Cfg.Images.Resolve(ctx, ref, secrets)
}

// pullSecrets reads the .dockerconfigjson of each of the node's pull
// secrets from the run's namespace.
func (r *RunReconciler) pullSecrets(ctx context.Context, namespace string, n v1alpha1.Node) ([][]byte, *stepError) {
	var out [][]byte
	for _, ref := range n.ImagePullSecrets {
		var s corev1.Secret
		err := r.reader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, &s)
		switch {
		case apierrors.IsNotFound(err):
			return nil, failed("node %q: image pull secret %q not found", n.ID, ref.Name)
		case apierrors.IsForbidden(err):
			return nil, failed("node %q: image pull secret %q: the operator has no access to secrets in namespace %s", n.ID, ref.Name, namespace)
		case err != nil:
			return nil, waiting(err, "waiting to read image pull secret %q of node %q", ref.Name, n.ID)
		}
		if s.Type != corev1.SecretTypeDockerConfigJson {
			return nil, failed("node %q: image pull secret %q has type %q, not %q", n.ID, ref.Name, s.Type, corev1.SecretTypeDockerConfigJson)
		}
		out = append(out, s.Data[corev1.DockerConfigJsonKey])
	}
	return out, nil
}

// createConfigMap creates the run's ConfigMap unless no node has a config.
// An existing one is accepted only when this run controls it and its data
// is what the plan renders; one the run controls with other data is
// deleted and created again (never updated), and one it does not control
// is waited on.
func (r *RunReconciler) createConfigMap(ctx context.Context, run *v1alpha1.Run, cm *corev1.ConfigMap) *stepError {
	if len(cm.Data) == 0 {
		return nil
	}
	err := r.Create(ctx, cm)
	r.refused(run.Namespace, err)
	switch {
	case err == nil:
		return nil
	case apierrors.IsInvalid(err):
		return failed("ConfigMap %s was refused: %s", cm.Name, oneLine(err))
	case !apierrors.IsAlreadyExists(err):
		return waiting(err, "waiting to create ConfigMap %s", cm.Name)
	}
	var existing corev1.ConfigMap
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: cm.Namespace, Name: cm.Name}, &existing); err != nil {
		r.refused(run.Namespace, err)
		return waiting(err, "waiting to read ConfigMap %s", cm.Name)
	}
	if owner := metav1.GetControllerOf(&existing); owner == nil || owner.UID != run.UID {
		msg := fmt.Sprintf("waiting for ConfigMap %s to go: it exists and is not controlled by this run", cm.Name)
		return waiting(errors.New(msg), "%s", msg)
	}
	if existing.DeletionTimestamp == nil && equality.Semantic.DeepEqual(existing.Data, cm.Data) &&
		len(existing.BinaryData) == 0 {
		return nil
	}
	// Ours but rendered from another plan: a start whose final status
	// write conflicted, with the Pipeline edited before the retry. No pod
	// exists before Running, so it is replaced; the run waits for it to go.
	if existing.DeletionTimestamp == nil {
		// The start sequence runs on the cached Run, which can be stale: the
		// Run may already be Running with pods that need this ConfigMap.
		// Delete only once the stored Run proves this pass current and
		// not started.
		if serr := r.provenNotStarted(ctx, run); serr != nil {
			return serr
		}
		err := r.Delete(ctx, &existing, client.Preconditions{UID: &existing.UID, ResourceVersion: &existing.ResourceVersion})
		r.refused(run.Namespace, err)
		if err != nil && !apierrors.IsNotFound(err) {
			return waiting(err, "waiting to delete the outdated ConfigMap %s", cm.Name)
		}
	}
	msg := fmt.Sprintf("waiting for the outdated ConfigMap %s to go", cm.Name)
	return waiting(errors.New(msg), "%s", msg)
}

// ensureBundle publishes the CA bundle in the run's namespace, which its
// node pods mount, before the run goes Running: until the certificate
// authority's first pass there is none, and the run waits.
func (r *RunReconciler) ensureBundle(ctx context.Context, run *v1alpha1.Run) *stepError {
	if r.Cfg.PKI == nil {
		return nil
	}
	if err := r.Cfg.PKI.EnsureBundle(ctx, run.Namespace); err != nil {
		return waiting(err, "waiting to publish the CA bundle %s", names.CABundleConfigMap)
	}
	return nil
}

// provenNotStarted reads run straight from the API server and returns nil
// only when its resourceVersion is the one this pass was computed from and
// it has not started (phase empty or Pending, nothing resolved); otherwise
// a transient error, so the next pass decides on fresh state.
func (r *RunReconciler) provenNotStarted(ctx context.Context, run *v1alpha1.Run) *stepError {
	var fresh v1alpha1.Run
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(run), &fresh); err != nil {
		return waiting(err, "waiting to read run %s", run.Name)
	}
	if fresh.ResourceVersion != run.ResourceVersion ||
		(fresh.Status.Phase != "" && fresh.Status.Phase != v1alpha1.RunPending) || len(fresh.Status.Resolved) > 0 {
		msg := "the run changed since this pass read it"
		return waiting(errors.New(msg), "%s", msg)
	}
	return nil
}

// decodeParams decodes effective parameters as stored in status.params,
// keeping numbers in their textual form.
func decodeParams(raw []byte) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var p map[string]any
	if err := d.Decode(&p); err != nil {
		return nil, err
	}
	if p == nil {
		p = map[string]any{}
	}
	return p, nil
}

func rawJSON(j *apiextensionsv1.JSON) []byte {
	if j == nil {
		return nil
	}
	return j.Raw
}

// oneLine joins the lines of a multi-error for status.message.
func oneLine(err error) string {
	return strings.ReplaceAll(err.Error(), "\n", "; ")
}
