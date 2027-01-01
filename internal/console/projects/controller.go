// Package projects is the console's project controller: it makes each
// environment of a cluster-scoped Project an enrolled namespace with its own
// applier, and removes environments safely.
//
// Per environment, each step idempotent, it makes the namespace (labelled
// with the project and the environment as owners and enforcing the
// baseline Pod Security Standard), the RoleBindings there to the
// ClusterRoles deploy/base ships, the applier's ServiceAccount and
// Deployment, then enrols the namespace (the label the operator watches),
// and makes an empty Bundle when there is none. The enrolment label comes
// after the RoleBindings, so the operator, told of the label, finds its
// access already there. A
// namespace that exists without this project's and environment's owner
// labels is never adopted, changed or deleted: the environment is Failed.
//
// An environment removed from the spec, or every environment of a Project
// being deleted, goes in order: its Bundle is emptied at the next revision
// (the applier prunes its Pipelines, Queues and Schedules), the controller
// waits while the applier's Queues or Schedules remain and while Runs have
// not ended, and only then
// deletes the namespace. The Project's finalizer is removed once no
// environment namespace is left.
//
// Everything the controller makes carries the owner labels, by which events
// map back to the Project; there are no owner references.
package projects

import (
	"context"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

const (
	// recheck is how often an environment is looked at again while it
	// waits: for Runs to end, for Queues and Schedules to be pruned, for a
	// namespace to be deleted.
	recheck = 15 * time.Second
	// failedRecheck is how often a Failed environment is looked at again:
	// the namespace in its way is not ours, so no event of it reaches us.
	failedRecheck = time.Minute
)

// The applier's container.
const (
	applierContainer = "applier"
	applierPortName  = "http"
	applierPort      = names.ApplierPort // its --bind-address default: metrics and probes
	healthzPath      = names.ApplierHealthzPath
	readyzPath       = names.ApplierReadyzPath
)

// removingValue is the value of names.AnnotationRemoving on a Bundle the
// controller emptied to remove its environment.
const removingValue = "true"

// Reconciler reconciles Projects.
type Reconciler struct {
	Client client.Client
	// ApplierImage is the image of each environment's applier.
	ApplierImage string
	// ApplierNodeSelector and ApplierTolerations, when set, place each
	// environment's applier (on the nodes of Runnel's own pods).
	ApplierNodeSelector map[string]string
	ApplierTolerations  []corev1.Toleration
	// SystemNamespace is where the operator, the coordinator and the
	// console run (their service accounts are bound in each environment).
	SystemNamespace string
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Guard tells whether the namespace guard is installed, without which
	// leftover namespaces are not found by their labels. Setup makes one
	// when it is nil.
	Guard *Guard
}

// CacheOptions are the cache options the controller expects of its
// manager: Deployments are cached only when they carry an owner label.
func CacheOptions() cache.Options {
	owned, err := labels.NewRequirement(names.LabelOwnerProject, selection.Exists, nil)
	if err != nil {
		panic(err) // a constant key
	}
	return cache.Options{ByObject: map[client.Object]cache.ByObject{
		&appsv1.Deployment{}: {Label: labels.NewSelector().Add(*owned)},
	}}
}

// ClientOptions are the client options the controller expects of its
// manager: Runs, Queues and Schedules are read from the API server, never
// from a cache that could miss one just made, before a namespace is
// deleted; and
// RoleBindings, which are only read when one is in the way or to find one
// an older console made under the ClusterRole's name, are not watched.
func ClientOptions() client.Options {
	return client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{
		&v1alpha1.Run{}, &v1alpha1.Queue{}, &v1alpha1.Schedule{}, &rbacv1.RoleBinding{},
	}}}
}

// Setup registers r with mgr. It watches Projects; Namespaces, Deployments
// and Bundles map back to their Project by the owner label. It makes
// r.Guard if nil, runs it with mgr, and looks at every Project again when
// the guard turns up.
func Setup(mgr ctrl.Manager, r *Reconciler) error {
	if r.Now == nil {
		r.Now = time.Now
	}
	if r.Guard == nil {
		r.Guard = &Guard{Reader: mgr.GetAPIReader(), Log: mgr.GetLogger().WithName("namespace-guard")}
	}
	again := make(chan event.GenericEvent)
	if r.Guard.OnInstalled == nil {
		r.Guard.OnInstalled = func(ctx context.Context) {
			var list v1alpha1.ProjectList
			if err := r.Client.List(ctx, &list); err != nil {
				r.Guard.Log.Error(err, "list projects")
				return
			}
			for i := range list.Items {
				select {
				case again <- event.GenericEvent{Object: &list.Items[i]}:
				case <-ctx.Done():
					return
				}
			}
		}
	}
	if err := mgr.Add(r.Guard); err != nil {
		return err
	}
	toProject := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		p := o.GetLabels()[names.LabelOwnerProject]
		if p == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: p}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("projects").
		For(&v1alpha1.Project{}).
		Watches(&corev1.Namespace{}, toProject).
		Watches(&appsv1.Deployment{}, toProject).
		Watches(&v1alpha1.Bundle{}, toProject).
		WatchesRawSource(source.Channel(again, &handler.EnqueueRequestForObject{})).
		Complete(r)
}

// outcome is the result of one environment's pass.
type outcome struct {
	status  v1alpha1.EnvironmentStatus
	requeue time.Duration // 0: none
	gone    bool          // a removal finished: drop the environment
}

// Reconcile is one pass over a Project: every environment of the spec made
// or completed, every other environment removed, the status written if it
// changed, and, for a deleting Project, the finalizer removed when no
// environment is left.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p v1alpha1.Project
	if err := r.Client.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	deleting := p.DeletionTimestamp != nil
	if deleting && !controllerutil.ContainsFinalizer(&p, names.EnvironmentsFinalizer) {
		return ctrl.Result{}, nil
	}
	if !deleting && controllerutil.AddFinalizer(&p, names.EnvironmentsFinalizer) {
		if err := r.Client.Update(ctx, &p); err != nil {
			return ctrl.Result{}, fmt.Errorf("add finalizer: %w", err)
		}
	}

	var (
		statuses []v1alpha1.EnvironmentStatus
		errs     []error
		requeue  time.Duration
	)
	record := func(o outcome, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("environment %s: %w", o.status.Name, err))
		}
		if o.requeue > 0 && (requeue == 0 || o.requeue < requeue) {
			requeue = o.requeue
		}
		if !o.gone {
			statuses = append(statuses, o.status)
		}
	}

	// The namespace each environment of the spec should have; none for a
	// deleting Project.
	desired := map[string]string{}
	if !deleting {
		for _, e := range p.Spec.Environments {
			desired[e.Name] = namespaceOf(p.Name, e)
		}
	}
	old, err := r.leftovers(ctx, &p, desired, deleting)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !deleting {
		for _, e := range p.Spec.Environments {
			if stale := old.of[e.Name]; len(stale) > 0 {
				// The environment's namespace changed: the old one goes
				// first, as any removed environment does.
				o, err := r.removeAll(ctx, p.Name, stale)
				if err != nil || !o.gone {
					record(o, err)
					continue
				}
			}
			record(r.ensure(ctx, p.Name, e, desired[e.Name]))
		}
	}
	for _, name := range old.order {
		if _, ok := desired[name]; !ok {
			record(r.removeAll(ctx, p.Name, old.of[name]))
		}
	}

	status := v1alpha1.ProjectStatus{Environments: statuses, ObservedGeneration: p.Status.ObservedGeneration}
	if len(errs) == 0 {
		status.ObservedGeneration = p.Generation
	}
	if !equality.Semantic.DeepEqual(status, p.Status) {
		p.Status = status
		if err := r.Client.Status().Update(ctx, &p); err != nil {
			errs = append(errs, fmt.Errorf("project status: %w", err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	if deleting && len(statuses) == 0 {
		controllerutil.RemoveFinalizer(&p, names.EnvironmentsFinalizer)
		if err := r.Client.Update(ctx, &p); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

// namespaceOf is the namespace of environment e of project.
func namespaceOf(project string, e v1alpha1.Environment) string {
	if e.Namespace != "" {
		return e.Namespace
	}
	return project + "-" + e.Name
}

// leftoverSet holds, by environment name, the namespaces to remove, in
// the order the names were first seen.
type leftoverSet struct {
	of    map[string][]v1alpha1.EnvironmentStatus
	order []string
}

func (l *leftoverSet) add(s v1alpha1.EnvironmentStatus, desired map[string]string) {
	if s.Name == "" || s.Namespace == "" || desired[s.Name] == s.Namespace {
		return
	}
	for _, x := range l.of[s.Name] {
		if x.Namespace == s.Namespace {
			return
		}
	}
	if _, ok := l.of[s.Name]; !ok {
		l.order = append(l.order, s.Name)
	}
	l.of[s.Name] = append(l.of[s.Name], s)
}

// leftovers are the namespaces of p that are not where an environment of
// desired should be: those its status records, for a deleting Project the
// namespaces of its spec, which the cache may not hold yet, and, only while
// the namespace guard is installed, the Namespaces labelled as p's (a
// namespace whose status write was lost is found this way). Without the
// guard the labels prove nothing, so no namespace is found by them. remove
// leaves alone any that turns out not to be ours.
func (r *Reconciler) leftovers(ctx context.Context, p *v1alpha1.Project, desired map[string]string, deleting bool) (leftoverSet, error) {
	l := leftoverSet{of: map[string][]v1alpha1.EnvironmentStatus{}}
	for _, s := range p.Status.Environments {
		l.add(s, desired)
	}
	if deleting {
		for _, e := range p.Spec.Environments {
			l.add(v1alpha1.EnvironmentStatus{Name: e.Name, Namespace: namespaceOf(p.Name, e)}, desired)
		}
	}
	if r.Guard == nil || !r.Guard.installedOrCheck(ctx) {
		return l, nil
	}
	var list corev1.NamespaceList
	if err := r.Client.List(ctx, &list, client.MatchingLabels{names.LabelOwnerProject: p.Name}); err != nil {
		return l, fmt.Errorf("list namespaces: %w", err)
	}
	for _, n := range list.Items {
		l.add(v1alpha1.EnvironmentStatus{Name: n.Labels[names.LabelOwnerEnvironment], Namespace: n.Name}, desired)
	}
	return l, nil
}

// removeAll removes the namespaces of one environment name. It is gone
// when all are; its status is the first one still going.
func (r *Reconciler) removeAll(ctx context.Context, project string, list []v1alpha1.EnvironmentStatus) (outcome, error) {
	all := outcome{gone: true}
	var errs []error
	for _, s := range list {
		o, err := r.remove(ctx, project, s)
		if err != nil {
			errs = append(errs, err)
		}
		if o.requeue > 0 && (all.requeue == 0 || o.requeue < all.requeue) {
			all.requeue = o.requeue
		}
		if !o.gone && all.gone {
			all.gone, all.status = false, o.status
		}
	}
	if all.gone {
		all.status = list[0]
	}
	return all, errors.Join(errs...)
}

// ownerLabels are the labels on an environment's namespace and on
// everything the controller makes in it.
func ownerLabels(project, env string) map[string]string {
	return map[string]string{names.LabelOwnerProject: project, names.LabelOwnerEnvironment: env}
}

// owned tells whether n is the namespace of project's environment env.
// Ownership rests on the owner labels alone. They are trustworthy only
// where the admission policy names.ConsoleNamespaceGuard (deploy/base) is
// installed, which enforces two rules: every principal but the console's
// service account is refused creating a Namespace that carries
// LabelOwnerProject or LabelOwnerEnvironment and any update that adds,
// changes or removes either; and the console's service account is refused
// updating or deleting a Namespace whose old object lacks
// LabelOwnerProject. Without the policy anyone who may create namespaces
// can forge the labels: the controller then still adopts or removes a
// namespace by them when its status or spec names it, but no longer finds
// namespaces by the labels (see leftovers and Guard).
func owned(n *corev1.Namespace, project, env string) bool {
	return n.Labels[names.LabelOwnerProject] == project && n.Labels[names.LabelOwnerEnvironment] == env
}

// podSecure tells whether n enforces the baseline Pod Security Standard or
// the stricter restricted one, at the latest version (an enforce-version
// that is absent means latest; an older one can be weaker). A namespace
// that does not is set back: enforce to baseline unless it is restricted,
// and enforce-version to latest.
func podSecure(n *corev1.Namespace) bool {
	switch n.Labels[names.LabelPodSecurityEnforce] {
	case names.PodSecurityBaseline, names.PodSecurityRestricted:
	default:
		return false
	}
	v, ok := n.Labels[names.LabelPodSecurityEnforceVersion]
	return !ok || v == names.PodSecurityLatest
}

// ensure makes or completes environment e of project in namespace ns.
func (r *Reconciler) ensure(ctx context.Context, project string, e v1alpha1.Environment, ns string) (outcome, error) {
	env := e.Name
	o := outcome{status: v1alpha1.EnvironmentStatus{Name: env, Namespace: ns, Phase: v1alpha1.EnvironmentCreating}}
	fail := func(step string, err error) (outcome, error) {
		o.status.Message = step + ": " + err.Error()
		return o, fmt.Errorf("%s: %w", step, err)
	}

	// 1. The namespace.
	var n corev1.Namespace
	err := r.Client.Get(ctx, client.ObjectKey{Name: ns}, &n)
	switch {
	case apierrors.IsNotFound(err):
		// Not enrolled yet: the label comes once the RoleBindings exist.
		l := ownerLabels(project, env)
		l[names.LabelPodSecurityEnforce] = names.PodSecurityBaseline
		l[names.LabelPodSecurityEnforceVersion] = names.PodSecurityLatest
		// Create, never apply: should someone make the namespace meanwhile,
		// this fails rather than adopt it.
		n = corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: l}}
		if e.NodeClass != "" {
			n.Annotations = map[string]string{names.AnnotationNodeClass: e.NodeClass}
		}
		if err := r.Client.Create(ctx, &n); err != nil {
			return fail("create namespace", err)
		}
	case err != nil:
		return fail("get namespace", err)
	case !owned(&n, project, env):
		o.status.Phase = v1alpha1.EnvironmentFailed
		o.status.Message = fmt.Sprintf("namespace %s exists and does not belong to project %s environment %s", ns, project, env)
		o.requeue = failedRecheck
		return o, nil
	case n.DeletionTimestamp != nil:
		o.status.Message = fmt.Sprintf("waiting for namespace %s to finish deleting", ns)
		o.requeue = recheck
		return o, nil
	case !podSecure(&n) || n.Annotations[names.AnnotationNodeClass] != e.NodeClass:
		// Pod Security set back, and the environment's node class stamped
		// (absent when it has none), in one patch. The namespace guard
		// restricts labels only; the annotation is free to change.
		patch := client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if !podSecure(&n) {
			switch n.Labels[names.LabelPodSecurityEnforce] {
			case names.PodSecurityBaseline, names.PodSecurityRestricted:
			default:
				n.Labels[names.LabelPodSecurityEnforce] = names.PodSecurityBaseline
			}
			n.Labels[names.LabelPodSecurityEnforceVersion] = names.PodSecurityLatest
		}
		if e.NodeClass != "" {
			metav1.SetMetaDataAnnotation(&n.ObjectMeta, names.AnnotationNodeClass, e.NodeClass)
		} else {
			delete(n.Annotations, names.AnnotationNodeClass)
		}
		if err := r.Client.Patch(ctx, &n, patch); err != nil {
			return fail("update namespace", err)
		}
	}

	// 2. The RoleBindings, and those an older console made under the
	// ClusterRole's own name.
	for _, b := range r.bindings(ns) {
		if err := r.applyBinding(ctx, project, env, ns, b); err != nil {
			return fail("rolebinding "+names.ConsoleBinding(b.role), err)
		}
		if err := r.removeOldBinding(ctx, project, env, ns, b.role); err != nil {
			return fail("old rolebinding "+b.role, err)
		}
	}

	// 3. The applier.
	// Its token is mounted only by the applier's pods, which ask for it: a
	// pipeline node naming this service account gets none.
	if err := r.apply(ctx, corev1ac.ServiceAccount(names.ApplierName, ns).WithLabels(ownerLabels(project, env)).
		WithAutomountServiceAccountToken(false)); err != nil {
		return fail("serviceaccount", err)
	}
	if err := r.apply(ctx, r.applierDeployment(project, env, ns)); err != nil {
		return fail("deployment", err)
	}

	// The enrolment label, only now that every RoleBinding of this pass
	// was applied: the operator probes its access on the label's event,
	// and a refusal there would hold the environment's Runs back. Restored
	// should someone remove it.
	if n.Labels[names.LabelEnvironment] != names.EnvironmentEnabled {
		patch := client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if n.Labels == nil {
			n.Labels = map[string]string{}
		}
		n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
		if err := r.Client.Patch(ctx, &n, patch); err != nil {
			return fail("enrol namespace", err)
		}
	}
	enrolled := n.Labels[names.LabelEnvironment] == names.EnvironmentEnabled

	// 4. The Bundle, made once and never overwritten.
	var b v1alpha1.Bundle
	err = r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b)
	switch {
	case apierrors.IsNotFound(err):
		b = v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName, Labels: ownerLabels(project, env)}}
		if err := r.Client.Create(ctx, &b); err != nil && !apierrors.IsAlreadyExists(err) {
			return fail("create bundle", err)
		}
	case err != nil:
		return fail("get bundle", err)
	case b.Annotations[names.AnnotationRemoving] != "" ||
		b.Labels[names.LabelOwnerProject] != project || b.Labels[names.LabelOwnerEnvironment] != env:
		// Metadata only, by a merge patch: the spec is never touched. The
		// owner labels let the Bundle's events reach the Project; an
		// environment that came back while being removed loses the mark, so
		// the next removal empties the Bundle again.
		patch := client.MergeFromWithOptions(b.DeepCopy(), client.MergeFromWithOptimisticLock{})
		delete(b.Annotations, names.AnnotationRemoving)
		if b.Labels == nil {
			b.Labels = map[string]string{}
		}
		for k, v := range ownerLabels(project, env) {
			b.Labels[k] = v
		}
		if err := r.Client.Patch(ctx, &b, patch); err != nil {
			return fail("label bundle", err)
		}
	}
	o.status.AppliedRevision = b.Status.AppliedRevision

	// 5. Ready once the namespace is enrolled and the applier available.
	var d appsv1.Deployment
	err = r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.ApplierName}, &d)
	switch {
	case err == nil && d.Status.AvailableReplicas > 0 && enrolled:
		o.status.Phase = v1alpha1.EnvironmentReady
	case err == nil || apierrors.IsNotFound(err):
		// Its status change, or its creation reaching the cache, starts
		// the next pass.
		o.status.Message = "waiting for the applier to become available"
	default:
		return fail("get deployment", err)
	}
	return o, nil
}

// binding is one RoleBinding of an environment namespace: named
// names.ConsoleBinding(role), to one service account. The suffix keeps it
// apart from a RoleBinding a person names after the ClusterRole (as the
// docs of runnel-stream-reader, runnel-queue-pusher and
// runnel-pull-secret-reader show), whose subjects an apply would replace.
type binding struct {
	role, saName, saNamespace string
}

func (r *Reconciler) bindings(ns string) []binding {
	return []binding{
		{names.EnvironmentOperatorRole, names.OperatorName, r.SystemNamespace},
		{names.PullSecretReaderRole, names.OperatorName, r.SystemNamespace},
		// The operator's runnel-pull-* copies of registry pull secrets.
		{names.PullSecretWriterRole, names.OperatorName, r.SystemNamespace},
		{names.EnvironmentCoordinatorRole, names.CoordinatorName, r.SystemNamespace},
		{names.ApplierRole, names.ApplierName, ns},
		{names.ConsoleSecretsRole, names.ConsoleName, r.SystemNamespace},
		{names.ConsoleReaderRole, names.ConsoleName, r.SystemNamespace},
		// The console's stream samples and queue pushes: the coordinator
		// asks the API server whether the console may get runs/streams
		// and create queues/items here.
		{names.StreamReaderRole, names.ConsoleName, r.SystemNamespace},
		{names.QueuePusherRole, names.ConsoleName, r.SystemNamespace},
	}
}

// applyBinding applies b in ns. A RoleBinding of its name with another
// roleRef, which cannot change, is deleted and made again.
func (r *Reconciler) applyBinding(ctx context.Context, project, env, ns string, b binding) error {
	name := names.ConsoleBinding(b.role)
	ac := rbacv1ac.RoleBinding(name, ns).
		WithLabels(ownerLabels(project, env)).
		WithRoleRef(rbacv1ac.RoleRef().WithAPIGroup(rbacv1.GroupName).WithKind("ClusterRole").WithName(b.role)).
		WithSubjects(rbacv1ac.Subject().WithKind(rbacv1.ServiceAccountKind).WithName(b.saName).WithNamespace(b.saNamespace))
	err := r.apply(ctx, ac)
	if !apierrors.IsInvalid(err) {
		return err
	}
	var cur rbacv1.RoleBinding
	if gerr := r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &cur); gerr != nil {
		return errors.Join(err, gerr)
	}
	if cur.RoleRef.Kind == "ClusterRole" && cur.RoleRef.Name == b.role {
		return err // invalid for another reason
	}
	uid := cur.UID
	if derr := r.Client.Delete(ctx, &cur, client.Preconditions{UID: &uid}); client.IgnoreNotFound(derr) != nil {
		return derr
	}
	return r.apply(ctx, ac)
}

// removeOldBinding deletes the RoleBinding named role in ns that an older
// console made, named after its ClusterRole: only one that refers to that
// ClusterRole and carries this environment's owner labels. One without
// them is a person's, and stays.
func (r *Reconciler) removeOldBinding(ctx context.Context, project, env, ns, role string) error {
	var old rbacv1.RoleBinding
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: role}, &old)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if old.Labels[names.LabelOwnerProject] != project || old.Labels[names.LabelOwnerEnvironment] != env ||
		old.RoleRef.Kind != "ClusterRole" || old.RoleRef.Name != role {
		return nil
	}
	uid := old.UID
	return client.IgnoreNotFound(r.Client.Delete(ctx, &old, client.Preconditions{UID: &uid}))
}

// apply server-side applies ac as the console.
func (r *Reconciler) apply(ctx context.Context, ac runtime.ApplyConfiguration) error {
	return r.Client.Apply(ctx, ac, client.FieldOwner(names.ConsoleName), client.ForceOwnership)
}

// applierDeployment is the applier of environment env in ns.
func (r *Reconciler) applierDeployment(project, env, ns string) *appsv1ac.DeploymentApplyConfiguration {
	selector := map[string]string{names.LabelAppName: names.ApplierName}
	podLabels := ownerLabels(project, env)
	podLabels[names.LabelAppName] = names.ApplierName
	podLabels[names.LabelPartOf] = names.Product
	probe := func(path string) *corev1ac.ProbeApplyConfiguration {
		return corev1ac.Probe().WithHTTPGet(corev1ac.HTTPGetAction().WithPath(path).WithPort(intstr.FromString(applierPortName)))
	}
	container := corev1ac.Container().
		WithName(applierContainer).
		WithImage(r.ApplierImage).
		WithEnv(corev1ac.EnvVar().WithName(names.EnvPodNamespace).WithValueFrom(
			corev1ac.EnvVarSource().WithFieldRef(corev1ac.ObjectFieldSelector().WithAPIVersion("v1").WithFieldPath("metadata.namespace")))).
		WithPorts(corev1ac.ContainerPort().WithName(applierPortName).WithContainerPort(applierPort)).
		WithLivenessProbe(probe(healthzPath)).
		WithReadinessProbe(probe(readyzPath)).
		WithResources(corev1ac.ResourceRequirements().
			WithRequests(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("10m"),
				corev1.ResourceMemory: resource.MustParse("32Mi"),
			}).
			WithLimits(corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")})).
		WithSecurityContext(corev1ac.SecurityContext().
			WithRunAsNonRoot(true).
			WithReadOnlyRootFilesystem(true).
			WithAllowPrivilegeEscalation(false).
			WithCapabilities(corev1ac.Capabilities().WithDrop("ALL")))
	podSpec := corev1ac.PodSpec().
		WithServiceAccountName(names.ApplierName).
		WithPriorityClassName(names.SystemPriorityClass).
		WithAutomountServiceAccountToken(true).
		WithSecurityContext(corev1ac.PodSecurityContext().
			WithRunAsNonRoot(true).
			WithSeccompProfile(corev1ac.SeccompProfile().WithType(corev1.SeccompProfileTypeRuntimeDefault))).
		WithContainers(container)
	if len(r.ApplierNodeSelector) > 0 {
		podSpec.WithNodeSelector(r.ApplierNodeSelector)
	}
	for _, t := range r.ApplierTolerations {
		tol := corev1ac.Toleration().WithKey(t.Key).WithOperator(t.Operator).WithEffect(t.Effect)
		if t.Operator != corev1.TolerationOpExists {
			tol.WithValue(t.Value)
		}
		podSpec.WithTolerations(tol)
	}
	return appsv1ac.Deployment(names.ApplierName, ns).
		WithLabels(podLabels).
		WithSpec(appsv1ac.DeploymentSpec().
			WithReplicas(1).
			WithSelector(metav1ac.LabelSelector().WithMatchLabels(selector)).
			WithTemplate(corev1ac.PodTemplateSpec().
				WithLabels(podLabels).
				WithSpec(podSpec)))
}

// remove takes environment s of project away: Bundle emptied, Queues,
// Schedules and Runs waited for, namespace deleted. It is gone when the namespace is, or
// when the namespace is not this environment's, which is never touched.
func (r *Reconciler) remove(ctx context.Context, project string, s v1alpha1.EnvironmentStatus) (outcome, error) {
	ns := s.Namespace
	o := outcome{status: v1alpha1.EnvironmentStatus{Name: s.Name, Namespace: ns, Phase: v1alpha1.EnvironmentRemoving,
		AppliedRevision: s.AppliedRevision}}
	fail := func(step string, err error) (outcome, error) {
		o.status.Message = step + ": " + err.Error()
		return o, fmt.Errorf("%s: %w", step, err)
	}

	var n corev1.Namespace
	err := r.Client.Get(ctx, client.ObjectKey{Name: ns}, &n)
	switch {
	case apierrors.IsNotFound(err):
		o.gone = true
		return o, nil
	case err != nil:
		return fail("get namespace", err)
	case !owned(&n, project, s.Name):
		o.gone = true
		return o, nil
	case n.DeletionTimestamp != nil:
		o.status.Message = fmt.Sprintf("waiting for namespace %s to be deleted", ns)
		o.requeue = recheck
		return o, nil
	}

	// 1. The Bundle emptied at the next revision, once: again only should
	// objects have come back. The annotation on the Bundle, not this
	// environment's status (which the cache may serve stale), records that
	// it was done; the update's optimistic lock makes a stale Bundle fail.
	var b v1alpha1.Bundle
	err = r.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b)
	switch {
	case err == nil:
		if b.Annotations[names.AnnotationRemoving] != removingValue || len(b.Spec.Objects) > 0 {
			metav1.SetMetaDataAnnotation(&b.ObjectMeta, names.AnnotationRemoving, removingValue)
			b.Spec.Objects = nil
			b.Spec.Revision++
			if err := r.Client.Update(ctx, &b); err != nil {
				return fail("empty bundle", err)
			}
		}
		o.status.AppliedRevision = b.Status.AppliedRevision
	case !apierrors.IsNotFound(err):
		return fail("get bundle", err)
	}

	// 2. The applier's Queues pruned, so none starts another Run.
	var queues v1alpha1.QueueList
	if err := r.Client.List(ctx, &queues, client.InNamespace(ns),
		client.MatchingLabels{names.LabelBundle: names.BundleName}); err != nil {
		return fail("list queues", err)
	}
	if len(queues.Items) > 0 {
		o.status.Message = fmt.Sprintf("waiting for %d queues to be removed (the applier prunes them)", len(queues.Items))
		o.requeue = recheck
		return o, nil
	}

	// 3. The applier's Schedules pruned, so none fires another Run.
	var schedules v1alpha1.ScheduleList
	if err := r.Client.List(ctx, &schedules, client.InNamespace(ns),
		client.MatchingLabels{names.LabelBundle: names.BundleName}); err != nil {
		return fail("list schedules", err)
	}
	if len(schedules.Items) > 0 {
		o.status.Message = fmt.Sprintf("waiting for %d schedules to be removed (the applier prunes them)", len(schedules.Items))
		o.requeue = recheck
		return o, nil
	}

	// 4. Every Run ended.
	var runs v1alpha1.RunList
	if err := r.Client.List(ctx, &runs, client.InNamespace(ns)); err != nil {
		return fail("list runs", err)
	}
	live := 0
	for _, run := range runs.Items {
		switch run.Status.Phase {
		case v1alpha1.RunSucceeded, v1alpha1.RunFailed, v1alpha1.RunCancelled:
		default:
			live++
		}
	}
	if live > 0 {
		o.status.Message = fmt.Sprintf("waiting for %d runs to end", live)
		o.requeue = recheck
		return o, nil
	}

	// 5. The namespace, with everything the controller made in it.
	uid := n.UID
	if err := r.Client.Delete(ctx, &n, client.Preconditions{UID: &uid}); client.IgnoreNotFound(err) != nil {
		return fail("delete namespace", err)
	}
	o.status.Message = fmt.Sprintf("waiting for namespace %s to be deleted", ns)
	o.requeue = recheck
	return o, nil
}
