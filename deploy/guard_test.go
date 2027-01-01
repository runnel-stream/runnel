package deploy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/api"
	"runnel.stream/runnel/internal/console/projects"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

const (
	guardWait = 30 * time.Second
	guardTick = 100 * time.Millisecond
)

// installedKinds are the kinds of the rendered deploy/base applied to the
// test API server: the RBAC and the admission policies (the CRDs are
// there already; nothing would run the Deployments).
var installedKinds = []string{"Namespace", "ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding",
	"ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"}

// guardEnv is an API server with deploy/base's RBAC and policies, a client
// as the console's service account and one as the admin.
type guardEnv struct {
	t       *testing.T
	ctx     context.Context
	cfg     *rest.Config // the console's
	console client.Client
	admin   client.Client
}

func startGuard(t *testing.T) *guardEnv {
	t.Helper()
	t.Parallel()
	cfg, admin := envtest.StartAs(t, consoleUser, "system:serviceaccounts", "system:serviceaccounts:"+names.SystemNamespace)
	ctx := t.Context()
	for _, o := range render(t, "base") {
		if slices.Contains(installedKinds, o.GetKind()) {
			require.NoError(t, admin.Create(ctx, o), "%s %s", o.GetKind(), o.GetName())
		}
	}
	console, err := client.New(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	e := &guardEnv{t: t, ctx: ctx, cfg: cfg, console: console, admin: admin}

	// The policy takes a moment to become active.
	i := 0
	require.Eventually(t, func() bool {
		i++
		err := admin.Create(ctx, ns(fmt.Sprintf("probe-%d", i), ownerLabels("p", "e")))
		return apierrors.IsForbidden(err) || apierrors.IsInvalid(err)
	}, guardWait, guardTick, "the namespace guard never became active")
	require.NoError(t, admin.Create(ctx, ns("scope-probe", nil)))
	require.Eventually(t, func() bool {
		i++
		err := console.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: "scope-probe", Name: fmt.Sprintf("probe-%d", i)}})
		return apierrors.IsForbidden(err) || apierrors.IsInvalid(err)
	}, guardWait, guardTick, "the console scope policy never became active")
	return e
}

func ns(name string, labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

func ownerLabels(project, env string) map[string]string {
	return map[string]string{names.LabelOwnerProject: project, names.LabelOwnerEnvironment: env}
}

// envLabels are the labels the controller gives an environment namespace.
func envLabels(project, env string) map[string]string {
	l := ownerLabels(project, env)
	l[names.LabelPodSecurityEnforce] = names.PodSecurityBaseline
	l[names.LabelPodSecurityEnforceVersion] = names.PodSecurityLatest
	return l
}

func (e *guardEnv) get(name string) *corev1.Namespace {
	e.t.Helper()
	var n corev1.Namespace
	require.NoError(e.t, e.admin.Get(e.ctx, client.ObjectKey{Name: name}, &n))
	return &n
}

// refusedByGuard checks that err is the guard's refusal.
func refusedByGuard(t *testing.T, err error, what string) {
	t.Helper()
	require.Error(t, err, what)
	require.True(t, apierrors.IsForbidden(err) || apierrors.IsInvalid(err), "%s: %v", what, err)
	require.Contains(t, err.Error(), names.ConsoleNamespaceGuard, what)
}

func TestGuardRefusesForeignNamespace(t *testing.T) {
	e := startGuard(t)
	require.NoError(t, e.admin.Create(e.ctx, ns("someones", map[string]string{"team": "a"})))

	refusedByGuard(t, e.console.Delete(e.ctx, e.get("someones")), "delete of an unlabelled namespace")

	// Nor may the console adopt it by labelling it.
	n := e.get("someones")
	patch := client.MergeFrom(n.DeepCopy())
	n.Labels[names.LabelOwnerProject] = "cinelabs"
	n.Labels[names.LabelOwnerEnvironment] = "dev"
	refusedByGuard(t, e.console.Patch(e.ctx, n, patch), "labelling an unlabelled namespace")
	n = e.get("someones")
	patch = client.MergeFrom(n.DeepCopy())
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	refusedByGuard(t, e.console.Patch(e.ctx, n, patch), "enrolling an unlabelled namespace")
	// Update is not granted at all (the controller patches).
	n = e.get("someones")
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	require.True(t, apierrors.IsForbidden(e.console.Update(e.ctx, n)), "update")

	n = e.get("someones")
	require.Nil(t, n.DeletionTimestamp)
	require.Equal(t, map[string]string{"team": "a", "kubernetes.io/metadata.name": "someones"}, n.Labels)
}

func TestGuardAllowsOwnNamespace(t *testing.T) {
	e := startGuard(t)
	require.NoError(t, e.console.Create(e.ctx, ns("cinelabs-dev", envLabels("cinelabs", "dev"))), "the console creates labelled namespaces")
	n := e.get("cinelabs-dev")
	patch := client.MergeFrom(n.DeepCopy())
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	require.NoError(t, e.console.Patch(e.ctx, n, patch), "enrolling its own namespace")

	// The node-class annotation is not the guard's: the console stamps,
	// changes and removes it on its own namespace.
	for _, class := range []string{"spot", "gpu-l4-spot", ""} {
		n = e.get("cinelabs-dev")
		patch = client.MergeFromWithOptions(n.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if class != "" {
			metav1.SetMetaDataAnnotation(&n.ObjectMeta, names.AnnotationNodeClass, class)
		} else {
			delete(n.Annotations, names.AnnotationNodeClass)
		}
		require.NoError(t, e.console.Patch(e.ctx, n, patch), "node class %q", class)
		require.Equal(t, class, e.get("cinelabs-dev").Annotations[names.AnnotationNodeClass])
	}

	require.NoError(t, e.console.Delete(e.ctx, e.get("cinelabs-dev")))
	require.NotNil(t, e.get("cinelabs-dev").DeletionTimestamp)
}

// Every principal but the console, cluster admins too, is refused setting,
// changing or removing the owner labels; other labels stay free.
func TestGuardReservesOwnerLabels(t *testing.T) {
	e := startGuard(t)
	const msg = "the runnel.stream/owner-* labels of a namespace are reserved to runnel-console"

	err := e.admin.Create(e.ctx, ns("forged", ownerLabels("cinelabs", "dev")))
	refusedByGuard(t, err, "create with both labels")
	require.Contains(t, err.Error(), msg)
	refusedByGuard(t, e.admin.Create(e.ctx, ns("forged-p", map[string]string{names.LabelOwnerProject: "cinelabs"})), "create with the project label")
	refusedByGuard(t, e.admin.Create(e.ctx, ns("forged-e", map[string]string{names.LabelOwnerEnvironment: "dev"})), "create with the environment label")

	require.NoError(t, e.admin.Create(e.ctx, ns("plain", map[string]string{"team": "a"})))
	n := e.get("plain")
	n.Labels[names.LabelOwnerProject] = "cinelabs"
	refusedByGuard(t, e.admin.Update(e.ctx, n), "adding the project label")
	n = e.get("plain")
	n.Labels[names.LabelOwnerEnvironment] = "dev"
	refusedByGuard(t, e.admin.Update(e.ctx, n), "adding the environment label")
	n = e.get("plain")
	n.Labels["team"] = "b"
	require.NoError(t, e.admin.Update(e.ctx, n), "other labels are free")

	require.NoError(t, e.console.Create(e.ctx, ns("cinelabs-dev", envLabels("cinelabs", "dev"))))
	for _, change := range []struct {
		what string
		edit func(map[string]string)
	}{
		{"changing the project label", func(l map[string]string) { l[names.LabelOwnerProject] = "other" }},
		{"changing the environment label", func(l map[string]string) { l[names.LabelOwnerEnvironment] = "prod" }},
		{"removing the project label", func(l map[string]string) { delete(l, names.LabelOwnerProject) }},
		{"removing the environment label", func(l map[string]string) { delete(l, names.LabelOwnerEnvironment) }},
	} {
		n := e.get("cinelabs-dev")
		change.edit(n.Labels)
		refusedByGuard(t, e.admin.Update(e.ctx, n), change.what)
	}
	n = e.get("cinelabs-dev")
	require.Equal(t, "cinelabs", n.Labels[names.LabelOwnerProject])
	require.Equal(t, "dev", n.Labels[names.LabelOwnerEnvironment])
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	require.NoError(t, e.admin.Update(e.ctx, n), "other labels of a labelled namespace are free")
}

// The console makes its namespaces enforcing baseline Pod Security (or
// restricted) and may not weaken that; others may (rule 2 reserves only
// the owner labels), and the console then may leave it as it is.
func TestGuardKeepsPodSecurity(t *testing.T) {
	e := startGuard(t)
	refusedByGuard(t, e.console.Create(e.ctx, ns("no-psa", ownerLabels("cinelabs", "x"))), "create without enforce")
	l := ownerLabels("cinelabs", "x")
	l[names.LabelPodSecurityEnforce] = "privileged"
	refusedByGuard(t, e.console.Create(e.ctx, ns("privileged", l)), "create enforcing privileged")
	require.NoError(t, e.console.Create(e.ctx, ns("cinelabs-dev", envLabels("cinelabs", "dev"))))

	set := func(c client.Client, value *string) error {
		v := "null"
		if value != nil {
			v = `"` + *value + `"`
		}
		return c.Patch(e.ctx, e.get("cinelabs-dev"), client.RawPatch(types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"`+names.LabelPodSecurityEnforce+`":`+v+`}}}`)))
	}
	refusedByGuard(t, set(e.console, ptr.To("privileged")), "console weakening enforce")
	refusedByGuard(t, set(e.console, nil), "console removing enforce")
	require.NoError(t, set(e.console, ptr.To(names.PodSecurityRestricted)), "console making it stricter")
	require.NoError(t, set(e.console, ptr.To(names.PodSecurityBaseline)), "console restoring baseline")

	setVersion := func(c client.Client, value *string) error {
		v := "null"
		if value != nil {
			v = `"` + *value + `"`
		}
		return c.Patch(e.ctx, e.get("cinelabs-dev"), client.RawPatch(types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"`+names.LabelPodSecurityEnforceVersion+`":`+v+`}}}`)))
	}
	refusedByGuard(t, setVersion(e.console, ptr.To("v1.20")), "console pinning an old version")
	require.NoError(t, setVersion(e.console, nil), "console removing the version (latest)")
	require.NoError(t, setVersion(e.console, ptr.To(names.PodSecurityLatest)), "console setting latest")
	l = envLabels("cinelabs", "y")
	l[names.LabelPodSecurityEnforceVersion] = "v1.20"
	refusedByGuard(t, e.console.Create(e.ctx, ns("pinned", l)), "create pinning an old version")
	require.NoError(t, setVersion(e.admin, ptr.To("v1.20")), "an admin may pin")
	n0 := e.get("cinelabs-dev")
	patch0 := client.MergeFrom(n0.DeepCopy())
	n0.Labels["x"] = "y"
	require.NoError(t, e.console.Patch(e.ctx, n0, patch0), "the console may leave the admin's version alone")
	require.NoError(t, setVersion(e.console, ptr.To(names.PodSecurityLatest)), "and restore latest")

	require.NoError(t, set(e.admin, ptr.To("privileged")), "an admin may")
	n := e.get("cinelabs-dev")
	patch := client.MergeFrom(n.DeepCopy())
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	require.NoError(t, e.console.Patch(e.ctx, n, patch), "the console may leave the admin's level alone")
	require.NoError(t, set(e.console, ptr.To(names.PodSecurityBaseline)), "and restore baseline")
}

// Requests that involve no owner label are not even evaluated, and pass:
// a non-console user creates, updates and deletes an unlabelled namespace.
func TestGuardAdmitsUnlabelledNamespaces(t *testing.T) {
	e := startGuard(t)
	require.NoError(t, e.admin.Create(e.ctx, ns("team-a", map[string]string{"team": "a"})))
	n := e.get("team-a")
	n.Labels["team"] = "b"
	n.Labels[names.LabelEnvironment] = names.EnvironmentEnabled
	require.NoError(t, e.admin.Update(e.ctx, n))
	require.NoError(t, e.admin.Delete(e.ctx, e.get("team-a")))
	require.NotNil(t, e.get("team-a").DeletionTimestamp)
}

// The owner labels cannot be changed through the status or finalize
// subresources either.
func TestGuardReservesOwnerLabelsOnSubresources(t *testing.T) {
	e := startGuard(t)
	require.NoError(t, e.console.Create(e.ctx, ns("cinelabs-dev", envLabels("cinelabs", "dev"))))
	for _, sub := range []string{"status", "finalize"} {
		n := e.get("cinelabs-dev")
		n.Labels[names.LabelOwnerProject] = "other"
		err := e.admin.SubResource(sub).Update(e.ctx, n)
		refusedByGuard(t, err, "changing the project label through "+sub)
		n = e.get("cinelabs-dev")
		delete(n.Labels, names.LabelOwnerEnvironment)
		refusedByGuard(t, e.admin.SubResource(sub).Update(e.ctx, n), "removing the environment label through "+sub)
	}
	require.NoError(t, e.admin.Create(e.ctx, ns("plain", nil)))
	n := e.get("plain")
	n.Labels[names.LabelOwnerProject] = "cinelabs"
	refusedByGuard(t, e.admin.SubResource("status").Update(e.ctx, n), "adding the project label through status")
	require.Equal(t, ownerLabels("cinelabs", "dev")[names.LabelOwnerProject], e.get("cinelabs-dev").Labels[names.LabelOwnerProject])
}

// An admin may delete a labelled namespace, and the namespace controller's
// writes to the status and finalize subresources, which leave the labels
// alone, pass the guard, so the deletion completes.
func TestGuardLetsKubernetesDeleteNamespaces(t *testing.T) {
	e := startGuard(t)
	require.NoError(t, e.console.Create(e.ctx, ns("cinelabs-dev", envLabels("cinelabs", "dev"))))
	require.NoError(t, e.admin.Delete(e.ctx, e.get("cinelabs-dev")))
	n := e.get("cinelabs-dev")
	require.NotNil(t, n.DeletionTimestamp)

	n.Status.Conditions = append(n.Status.Conditions, corev1.NamespaceCondition{
		Type: corev1.NamespaceDeletionContentFailure, Status: corev1.ConditionFalse, Reason: "ContentDeleted", Message: "all content deleted"})
	require.NoError(t, e.admin.Status().Update(e.ctx, n), "status")
	n.Spec.Finalizers = nil
	require.NoError(t, e.admin.SubResource("finalize").Update(e.ctx, n), "finalize")
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.admin.Get(e.ctx, client.ObjectKey{Name: "cinelabs-dev"}, &corev1.Namespace{}))
	}, guardWait, guardTick)
}

// subjectOf is the subject the controller binds role to in namespace ns
// (internal/console/projects, bindings).
func subjectOf(role, ns string) rbacv1.Subject {
	sa := map[string]string{
		names.EnvironmentOperatorRole:    operatorName,
		names.PullSecretReaderRole:       operatorName,
		names.PullSecretWriterRole:       operatorName,
		names.EnvironmentCoordinatorRole: coordinatorName,
		names.ConsoleSecretsRole:         names.ConsoleName,
		names.ConsoleReaderRole:          names.ConsoleName,
		names.StreamReaderRole:           names.ConsoleName,
		names.QueuePusherRole:            names.ConsoleName,
		names.ApplierRole:                names.ApplierName,
	}[role]
	namespace := names.SystemNamespace
	if role == names.ApplierRole {
		namespace = ns
	}
	return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: sa, Namespace: namespace}
}

func roleBinding(ns, name, role string, subject rbacv1.Subject) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
		Subjects:   []rbacv1.Subject{subject},
	}
}

func TestConsoleCanBindOnlyListedRoles(t *testing.T) {
	e := startGuard(t)
	const env = "cinelabs-dev"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	for _, role := range boundRoles {
		require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(role), role, subjectOf(role, env))), role)
	}
	// Roles it holds no bind on and whose rights it lacks: refused by the
	// API server's RBAC escalation check, which runs before admission, so
	// a bind without resourceNames would show here as the scope policy's
	// refusal instead. (Not admin or edit: without a controller manager the
	// aggregated roles stay empty in envtest.)
	for _, role := range []string{"cluster-admin", operatorName, coordinatorName, names.QueueAdminRole} {
		err := e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(role), role, subjectOf(names.EnvironmentOperatorRole, env)))
		require.True(t, apierrors.IsForbidden(err), "%s: %v", role, err)
		require.Contains(t, err.Error(), "is attempting to grant RBAC permissions not currently held", role)
		require.NotContains(t, err.Error(), names.ConsoleScopePolicy, role)
	}
}

// The scope policy: the console writes RoleBindings, ServiceAccounts,
// Deployments and Bundles only in labelled namespaces, and only the
// RoleBindings the controller makes.
func TestConsoleScope(t *testing.T) {
	e := startGuard(t)
	const env, foreign = "cinelabs-dev", "kube-system-like"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	require.NoError(t, e.admin.Create(e.ctx, ns(foreign, nil)))
	refused := func(err error, what string) {
		t.Helper()
		require.Error(t, err, what)
		require.True(t, apierrors.IsForbidden(err) || apierrors.IsInvalid(err), "%s: %v", what, err)
		require.Contains(t, err.Error(), names.ConsoleScopePolicy, what)
	}
	sa := func(n string) *corev1.ServiceAccount {
		return &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: names.ApplierName}}
	}
	deploy := func(n string) *appsv1.Deployment {
		sel := map[string]string{"app": "x"}
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: names.ApplierName},
			Spec: appsv1.DeploymentSpec{
				Selector: &metav1.LabelSelector{MatchLabels: sel},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: sel},
					Spec: corev1.PodSpec{ServiceAccountName: names.ApplierName, Containers: []corev1.Container{{Name: "c", Image: "x:1",
						SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false)}}}},
				},
			},
		}
	}
	bundle := func(n string) *v1alpha1.Bundle {
		return &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: names.BundleName}}
	}

	// In a namespace that is not an environment: nothing.
	refused(e.console.Create(e.ctx, roleBinding(foreign, names.ConsoleBinding(names.PullSecretReaderRole), names.PullSecretReaderRole,
		subjectOf(names.PullSecretReaderRole, foreign))), "RoleBinding in an unlabelled namespace")
	refused(e.console.Create(e.ctx, sa(foreign)), "ServiceAccount in an unlabelled namespace")
	refused(e.console.Create(e.ctx, deploy(foreign)), "Deployment in an unlabelled namespace")
	refused(e.console.Create(e.ctx, bundle(foreign)), "Bundle in an unlabelled namespace")
	// Nor change or delete what is there.
	require.NoError(t, e.admin.Create(e.ctx, sa(foreign)))
	existing := sa(foreign)
	refused(e.console.Patch(e.ctx, existing, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"x":"y"}}}`))),
		"patch of a ServiceAccount in an unlabelled namespace")
	require.NoError(t, e.admin.Create(e.ctx, roleBinding(foreign, names.ApplierRole, names.ApplierRole, subjectOf(names.ApplierRole, foreign))))
	refused(e.console.Delete(e.ctx, roleBinding(foreign, names.ApplierRole, "", rbacv1.Subject{})), "delete of a RoleBinding in an unlabelled namespace")

	// In its environment namespace: what the controller makes.
	require.NoError(t, e.console.Create(e.ctx, sa(env)))
	require.NoError(t, e.console.Create(e.ctx, deploy(env)))
	require.NoError(t, e.console.Create(e.ctx, bundle(env)))
	require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(names.ApplierRole), names.ApplierRole, subjectOf(names.ApplierRole, env))))
	require.NoError(t, e.console.Delete(e.ctx, roleBinding(env, names.ConsoleBinding(names.ApplierRole), "", rbacv1.Subject{})))
	// And delete what an older console made under the ClusterRole's name
	// (internal/console/projects, removeOldBinding).
	require.NoError(t, e.admin.Create(e.ctx, roleBinding(env, names.StreamReaderRole, names.StreamReaderRole, subjectOf(names.StreamReaderRole, env))))
	require.NoError(t, e.console.Delete(e.ctx, roleBinding(env, names.StreamReaderRole, "", rbacv1.Subject{})))

	// But no other RoleBinding there.
	for _, c := range []struct {
		what string
		rb   *rbacv1.RoleBinding
	}{
		{"a foreign subject", roleBinding(env, names.ConsoleBinding(names.PullSecretReaderRole), names.PullSecretReaderRole,
			rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "attacker", Namespace: env})},
		{"another role's subject", roleBinding(env, names.ConsoleBinding(names.ConsoleSecretsRole), names.ConsoleSecretsRole, subjectOf(names.EnvironmentOperatorRole, env))},
		{"the stream reader to another subject", roleBinding(env, names.ConsoleBinding(names.StreamReaderRole), names.StreamReaderRole,
			rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "attacker", Namespace: env})},
		{"the stream reader to the operator", roleBinding(env, names.ConsoleBinding(names.StreamReaderRole), names.StreamReaderRole, subjectOf(names.EnvironmentOperatorRole, env))},
		{"the queue pusher to another subject", roleBinding(env, names.ConsoleBinding(names.QueuePusherRole), names.QueuePusherRole,
			rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: names.ConsoleName, Namespace: env})},
		{"the queue pusher to a user", roleBinding(env, names.ConsoleBinding(names.QueuePusherRole), names.QueuePusherRole,
			rbacv1.Subject{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: consoleUser})},
		{"the applier of another namespace", roleBinding(env, names.ConsoleBinding(names.ApplierRole), names.ApplierRole, subjectOf(names.ApplierRole, foreign))},
		{"a user subject", roleBinding(env, names.ConsoleBinding(names.EnvironmentOperatorRole), names.EnvironmentOperatorRole,
			rbacv1.Subject{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: names.OperatorName})},
		{"another name", roleBinding(env, "other", names.EnvironmentOperatorRole, subjectOf(names.EnvironmentOperatorRole, env))},
		// A person's name for it, which the console never takes.
		{"the ClusterRole's own name", roleBinding(env, names.StreamReaderRole, names.StreamReaderRole, subjectOf(names.StreamReaderRole, env))},
		{"another role's console name", roleBinding(env, names.ConsoleBinding(names.QueuePusherRole), names.StreamReaderRole,
			subjectOf(names.StreamReaderRole, env))},
		{"two subjects", func() *rbacv1.RoleBinding {
			rb := roleBinding(env, names.ConsoleBinding(names.EnvironmentOperatorRole), names.EnvironmentOperatorRole, subjectOf(names.EnvironmentOperatorRole, env))
			rb.Subjects = append(rb.Subjects, rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: "attacker", Namespace: env})
			return rb
		}()},
	} {
		refused(e.console.Create(e.ctx, c.rb), c.what)
	}
	// Its Deployments are the applier, as the controller builds it: nothing
	// that reaches the node.
	for _, c := range []struct {
		what string
		edit func(*appsv1.Deployment)
	}{
		{"another name", func(d *appsv1.Deployment) { d.Name = "other" }},
		{"another service account", func(d *appsv1.Deployment) { d.Spec.Template.Spec.ServiceAccountName = "default" }},
		{"no service account", func(d *appsv1.Deployment) { d.Spec.Template.Spec.ServiceAccountName = "" }},
		{"hostNetwork", func(d *appsv1.Deployment) { d.Spec.Template.Spec.HostNetwork = true }},
		{"hostPID", func(d *appsv1.Deployment) { d.Spec.Template.Spec.HostPID = true }},
		{"hostIPC", func(d *appsv1.Deployment) { d.Spec.Template.Spec.HostIPC = true }},
		{"a hostPath volume", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Volumes = []corev1.Volume{{Name: "root", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}}}
		}},
		{"a privileged container", func(d *appsv1.Deployment) {
			// The API server refuses privileged with allowPrivilegeEscalation
			// false, so the escalation rule alone would refuse this too.
			d.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
		}},
		{"privilege escalation", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = ptr.To(true)
		}},
		{"privilege escalation unset", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = nil
		}},
		{"no securityContext", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].SecurityContext = nil
		}},
		{"an added capability", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].SecurityContext.Capabilities = &corev1.Capabilities{Add: []corev1.Capability{"SYS_ADMIN"}}
		}},
		{"a hostPort", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}}
		}},
		{"a container seccomp profile Unconfined", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].SecurityContext.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}
		}},
		{"a pod seccomp profile Unconfined", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}}
		}},
		{"procMount Unmasked", func(d *appsv1.Deployment) {
			// Valid only without the host's user namespace.
			d.Spec.Template.Spec.HostUsers = ptr.To(false)
			d.Spec.Template.Spec.Containers[0].SecurityContext.ProcMount = ptr.To(corev1.UnmaskedProcMount)
		}},
		{"a privileged init container", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "i", Image: "x:1",
				SecurityContext: &corev1.SecurityContext{Privileged: ptr.To(true)}}}
		}},
		{"an init container allowing privilege escalation by default", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "i", Image: "x:1"}}
		}},
		// Nothing that reads a Secret of the namespace.
		{"a secret volume", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Volumes = []corev1.Volume{{Name: "s", VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: "any"}}}}
		}},
		{"an emptyDir volume", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Volumes = []corev1.Volume{{Name: "e", VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		}},
		{"two containers", func(d *appsv1.Deployment) {
			c := d.Spec.Template.Spec.Containers[0]
			c.Name = "d"
			d.Spec.Template.Spec.Containers = append(d.Spec.Template.Spec.Containers, c)
		}},
		{"an init container", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "i", Image: "x:1",
				SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false)}}}
		}},
		{"envFrom a Secret", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{
				SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "any"}}}}
		}},
		{"envFrom a ConfigMap", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{
				ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "any"}}}}
		}},
		{"an env entry from a Secret key", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{
				{Name: "OK", Value: "1"},
				{Name: "S", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "any"}, Key: "k"}}},
			}
		}},
		{"imagePullSecrets", func(d *appsv1.Deployment) {
			d.Spec.Template.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "any"}}
		}},
	} {
		d := deploy(env)
		c.edit(d)
		if d.Name == names.ApplierName {
			require.NoError(t, e.admin.Delete(e.ctx, deploy(env)))
		}
		refused(e.console.Create(e.ctx, d), "Deployment with "+c.what)
		if d.Name == names.ApplierName {
			require.NoError(t, e.admin.Create(e.ctx, deploy(env)))
		}
	}
	// Nor change the applier into one.
	var applier appsv1.Deployment
	require.NoError(t, e.admin.Get(e.ctx, client.ObjectKey{Namespace: env, Name: names.ApplierName}, &applier))
	refused(e.console.Patch(e.ctx, &applier, client.RawPatch(types.MergePatchType,
		[]byte(`{"spec":{"template":{"spec":{"hostNetwork":true}}}}`))), "patch to hostNetwork")
	refused(e.console.Patch(e.ctx, &applier, client.RawPatch(types.MergePatchType,
		[]byte(`{"spec":{"template":{"spec":{"volumes":[{"name":"s","secret":{"secretName":"any"}}]}}}}`))), "patch to a secret volume")
	// A harmless change passes, and so does env from the downward API, as the
	// controller sets POD_NAMESPACE.
	require.NoError(t, e.console.Patch(e.ctx, &applier, client.RawPatch(types.MergePatchType,
		[]byte(`{"metadata":{"labels":{"x":"y"}}}`))))
	withFieldRef := deploy(env)
	require.NoError(t, e.admin.Delete(e.ctx, deploy(env)))
	withFieldRef.Spec.Template.Spec.Containers[0].Env = []corev1.EnvVar{{Name: names.EnvPodNamespace, ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"}}}}
	withFieldRef.Spec.Template.Spec.AutomountServiceAccountToken = ptr.To(true)
	require.NoError(t, e.console.Create(e.ctx, withFieldRef))

	// Nor turn one of its own into another.
	require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(names.EnvironmentOperatorRole), names.EnvironmentOperatorRole,
		subjectOf(names.EnvironmentOperatorRole, env))))
	var rb rbacv1.RoleBinding
	require.NoError(t, e.admin.Get(e.ctx, client.ObjectKey{Namespace: env, Name: names.ConsoleBinding(names.EnvironmentOperatorRole)}, &rb))
	refused(e.console.Patch(e.ctx, &rb, client.RawPatch(types.MergePatchType,
		[]byte(`{"subjects":[{"kind":"ServiceAccount","name":"attacker","namespace":"`+env+`"}]}`))), "patch to a foreign subject")

	// A Notifier it marks for a test delivery (the annotation) in its
	// environment namespace, and changes nothing else of it.
	notifier := func(n string) *v1alpha1.Notifier {
		return &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: "ops"},
			Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatJSON, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	}
	mark := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"annotations":{"`+names.AnnotationTestDelivery+`":"1765900000000-0a1b2c3d"}}}`))
	require.NoError(t, e.admin.Create(e.ctx, notifier(env)))
	require.NoError(t, e.console.Patch(e.ctx, notifier(env), mark), "test-delivery annotation on a Notifier in its environment")
	refused(e.console.Patch(e.ctx, notifier(env), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"suspend":true}}`))),
		"patch of a Notifier's spec")
	refused(e.console.Patch(e.ctx, notifier(env), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"secretRef":{"name":"other"}}}`))),
		"patch of a Notifier's secretRef")
	require.NoError(t, e.admin.Create(e.ctx, notifier(foreign)))
	refused(e.console.Patch(e.ctx, notifier(foreign), mark), "test-delivery annotation on a Notifier in an unlabelled namespace")
}

// notifierMarkRule is the start of the message of the scope policy's rule
// on Notifiers.
const notifierMarkRule = "runnel-console may change a Notifier only by setting, changing or removing its " + names.AnnotationTestDelivery + " annotation"

// The console's patch right on Notifiers serves the test-delivery mark and
// nothing else: no spec, label, other annotation, finalizer or owner
// reference.
func TestConsoleScopeNotifierMark(t *testing.T) {
	e := startGuard(t)
	const env = "cinelabs-dev"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: env, Name: "ops",
		Labels: map[string]string{"team": "data"}, Annotations: map[string]string{"note": "keep"}},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatJSON, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	require.NoError(t, e.admin.Create(e.ctx, n))
	patch := func(body string) error {
		return e.console.Patch(e.ctx, n.DeepCopy(), client.RawPatch(types.MergePatchType, []byte(body)))
	}
	mark := func(v string) string {
		return `{"metadata":{"annotations":{"` + names.AnnotationTestDelivery + `":` + v + `}}}`
	}
	refusedByRule := func(err error, what string) {
		t.Helper()
		refusedByScope(t, err, what)
		require.Contains(t, err.Error(), notifierMarkRule, what)
	}

	// The mark set, changed and removed, with another annotation present.
	require.NoError(t, patch(mark(`"1765900000000-0a1b2c3d"`)), "mark set")
	require.NoError(t, patch(mark(`"1765900000001-0a1b2c3e"`)), "mark changed")
	require.NoError(t, patch(mark(`null`)), "mark removed")
	require.NoError(t, patch(mark(`"1765900000002-0a1b2c3f"`)), "mark set again")
	var got v1alpha1.Notifier
	require.NoError(t, e.admin.Get(e.ctx, client.ObjectKeyFromObject(n), &got))
	require.Equal(t, map[string]string{"note": "keep", names.AnnotationTestDelivery: "1765900000002-0a1b2c3f"}, got.Annotations)

	for _, c := range []struct{ what, patch string }{
		{"a spec change", `{"spec":{"suspend":true}}`},
		{"a label changed", `{"metadata":{"labels":{"team":"other"}}}`},
		{"a label added", `{"metadata":{"labels":{"x":"y"}}}`},
		{"a label removed", `{"metadata":{"labels":{"team":null}}}`},
		{"a finalizer added", `{"metadata":{"finalizers":["example.com/keep"]}}`},
		{"an owner reference set", `{"metadata":{"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"x","uid":"00000000-0000-0000-0000-000000000001"}]}}`},
		{"another annotation changed", `{"metadata":{"annotations":{"note":"other"}}}`},
		{"another annotation added", `{"metadata":{"annotations":{"x":"y"}}}`},
		{"another annotation removed", `{"metadata":{"annotations":{"note":null}}}`},
		{"the mark with another annotation", `{"metadata":{"annotations":{"` + names.AnnotationTestDelivery + `":"1765900000003-0a1b2c40","x":"y"}}}`},
	} {
		refusedByRule(patch(c.patch), "Notifier patch with "+c.what)
	}
}

// logLines collects a logger's lines.
type logLines struct {
	mu  sync.Mutex
	all []string
}

func (l *logLines) add(prefix, args string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.all = append(l.all, prefix+" "+args)
}

func (l *logLines) matching(sub string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, s := range l.all {
		if strings.Contains(strings.ToLower(s), sub) {
			out = append(out, s)
		}
	}
	return out
}

// The project controller, run with the console's credentials, deploy/base's
// RBAC and the guard installed, takes an environment through its whole
// life without a refusal: leader election, the namespace, the six
// RoleBindings, the applier's ServiceAccount and Deployment, the Bundle,
// Ready, the guard check, removal and the Project's finalizer.
func TestConsoleRBACCoversController(t *testing.T) {
	e := startGuard(t)
	var log logLines
	logger := funcr.New(log.add, funcr.Options{})
	skip := true
	mgr, err := ctrl.NewManager(e.cfg, ctrl.Options{
		Scheme:                        envtest.Scheme,
		Logger:                        logger,
		Metrics:                       metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:        "0",
		LeaderElection:                true,
		LeaderElectionID:              names.ConsoleLeaderLease,
		LeaderElectionNamespace:       names.SystemNamespace,
		LeaderElectionReleaseOnCancel: true,
		Cache:                         projects.CacheOptions(),
		Client:                        projects.ClientOptions(),
		Controller:                    config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	r := &projects.Reconciler{Client: mgr.GetClient(), ApplierImage: "runnel-applier:dev", SystemNamespace: names.SystemNamespace}
	require.NoError(t, projects.Setup(mgr, r))
	ctx, cancel := context.WithCancel(e.ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
		if t.Failed() {
			t.Logf("console log errors: %v", log.matching("error"))
		}
	})

	const nsName = "cinelabs-dev"
	require.NoError(t, e.admin.Create(e.ctx, &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"},
		Spec: v1alpha1.ProjectSpec{Environments: []v1alpha1.Environment{{Name: "dev"}}}}))
	var d appsv1.Deployment
	require.Eventually(t, func() bool {
		return e.admin.Get(e.ctx, client.ObjectKey{Namespace: nsName, Name: names.ApplierName}, &d) == nil
	}, guardWait, guardTick, "applier Deployment")
	var rbs rbacv1.RoleBindingList
	require.NoError(t, e.admin.List(e.ctx, &rbs, client.InNamespace(nsName)))
	require.Len(t, rbs.Items, len(boundRoles))
	require.NoError(t, e.admin.Get(e.ctx, client.ObjectKey{Namespace: nsName, Name: names.ApplierName}, &corev1.ServiceAccount{}))
	require.Eventually(t, func() bool {
		return e.admin.Get(e.ctx, client.ObjectKey{Namespace: nsName, Name: names.BundleName}, &v1alpha1.Bundle{}) == nil
	}, guardWait, guardTick)

	d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas, d.Status.UpdatedReplicas = 1, 1, 1, 1
	require.NoError(t, e.admin.Status().Update(e.ctx, &d))
	project := func() *v1alpha1.Project {
		var p v1alpha1.Project
		require.NoError(t, e.admin.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p))
		return &p
	}
	require.Eventually(t, func() bool {
		p := project()
		return len(p.Status.Environments) == 1 && p.Status.Environments[0].Phase == v1alpha1.EnvironmentReady &&
			p.Status.ObservedGeneration == p.Generation
	}, guardWait, guardTick, "Ready")
	// Enrolled after its RoleBindings, by the console's own patch.
	require.Equal(t, names.EnvironmentEnabled, e.get(nsName).Labels[names.LabelEnvironment])
	require.True(t, r.Guard.Check(e.ctx), "the console reads the guard")
	require.Eventually(t, func() bool {
		return e.admin.Get(e.ctx, client.ObjectKey{Namespace: names.SystemNamespace, Name: names.ConsoleLeaderLease}, &coordinationv1.Lease{}) == nil
	}, guardWait, guardTick)

	// Removal: the Bundle emptied, Queues and Runs listed, the namespace
	// deleted.
	p := project()
	p.Spec.Environments = nil
	require.NoError(t, e.admin.Update(e.ctx, p))
	require.Eventually(t, func() bool {
		return e.get(nsName).DeletionTimestamp != nil
	}, guardWait, guardTick, "namespace deleted")

	// The Project's finalizer goes once the namespace is gone.
	require.NoError(t, e.admin.Delete(e.ctx, project()))
	n := e.get(nsName)
	n.Spec.Finalizers = nil
	require.NoError(t, e.admin.SubResource("finalize").Update(e.ctx, n))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.admin.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &v1alpha1.Project{}))
	}, guardWait, guardTick, "Project gone")

	require.Empty(t, log.matching("forbidden"), "the console was refused something")
}

// refusedByScope checks that err is the scope policy's refusal.
func refusedByScope(t *testing.T, err error, what string) {
	t.Helper()
	require.Error(t, err, what)
	require.True(t, apierrors.IsForbidden(err) || apierrors.IsInvalid(err), "%s: %v", what, err)
	require.Contains(t, err.Error(), names.ConsoleScopePolicy, what)
}

// The console's API writes Runs and Secrets only in its environment
// namespaces, and never reads a Secret.
func TestConsoleScopeRunsAndSecrets(t *testing.T) {
	e := startGuard(t)
	const env, foreign = "cinelabs-dev", "someones"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	require.NoError(t, e.admin.Create(e.ctx, ns(foreign, nil)))
	require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(names.ConsoleSecretsRole), names.ConsoleSecretsRole,
		subjectOf(names.ConsoleSecretsRole, env))))
	// As if someone bound the secrets role by hand outside an environment:
	// the policy still holds.
	require.NoError(t, e.admin.Create(e.ctx, roleBinding(foreign, names.ConsoleSecretsRole, names.ConsoleSecretsRole,
		subjectOf(names.ConsoleSecretsRole, foreign))))
	run := func(n string) *v1alpha1.Run {
		return &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: "etl-1"},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	}
	secret := func(n, name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: name}, StringData: map[string]string{"k": "v"}}
	}

	refusedByScope(t, e.console.Create(e.ctx, run(foreign)), "Run in an unlabelled namespace")
	// Stopping one (a patch of spec.cancel) likewise: theirs is not its.
	stop := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"cancel":true}}`))
	require.NoError(t, e.admin.Create(e.ctx, run(foreign)))
	refusedByScope(t, e.console.Patch(e.ctx, run(foreign), stop), "Run stopped in an unlabelled namespace")
	refusedByScope(t, e.console.Create(e.ctx, secret(foreign, "db")), "Secret in an unlabelled namespace")
	require.NoError(t, e.admin.Create(e.ctx, secret(foreign, "theirs")))
	refusedByScope(t, e.console.Update(e.ctx, secret(foreign, "theirs")), "Secret update in an unlabelled namespace")
	refusedByScope(t, e.console.Delete(e.ctx, secret(foreign, "theirs")), "Secret delete in an unlabelled namespace")

	require.NoError(t, e.console.Create(e.ctx, run(env)), "Run in its environment")
	require.NoError(t, e.console.Patch(e.ctx, run(env), stop), "Run stopped in its environment")
	require.NoError(t, e.console.Patch(e.ctx, run(env), stop), "stopping again is a no-op")
	// The patch right stops a Run and does nothing else to it.
	require.NoError(t, e.admin.Patch(e.ctx, run(env), client.RawPatch(types.MergePatchType,
		[]byte(`{"metadata":{"labels":{"a":"b"},"annotations":{"a":"b"},"finalizers":["example.com/keep"]}}`))))
	for _, c := range []struct{ what, patch string }{
		{"a label added", `{"metadata":{"labels":{"x":"y"}}}`},
		{"a label removed", `{"metadata":{"labels":{"a":null}}}`},
		{"an annotation changed", `{"metadata":{"annotations":{"a":"c"}}}`},
		{"the finalizers stripped", `{"metadata":{"finalizers":null}}`},
		{"an owner reference added", `{"metadata":{"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"x","uid":"00000000-0000-0000-0000-000000000001"}]}}`},
	} {
		refusedByScope(t, e.console.Patch(e.ctx, run(env), client.RawPatch(types.MergePatchType, []byte(c.patch))), "Run with "+c.what)
	}
	fresh := run(env)
	fresh.Name = "etl-2"
	require.NoError(t, e.console.Create(e.ctx, fresh))
	refusedByScope(t, e.console.Patch(e.ctx, fresh, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"x":"y"}}}`))),
		"a label on a Run not stopped")
	require.NoError(t, e.admin.Patch(e.ctx, run(env), client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))))
	// Patch is all it holds of Runs' writes: no update, no status, no delete.
	for _, c := range []struct {
		what string
		err  error
	}{
		{"update", e.console.Update(e.ctx, run(env))},
		{"status", e.console.Status().Patch(e.ctx, run(env), client.RawPatch(types.MergePatchType, []byte(`{"status":{"phase":"Failed"}}`)))},
		{"delete", e.console.Delete(e.ctx, run(env))},
	} {
		require.True(t, apierrors.IsForbidden(c.err), "Run %s: %v", c.what, c.err)
		require.NotContains(t, c.err.Error(), names.ConsoleScopePolicy, c.what)
	}
	require.NoError(t, e.console.Create(e.ctx, secret(env, "db")), "Secret in its environment")
	require.NoError(t, e.console.Update(e.ctx, secret(env, "db")), "Secret replaced in its environment")
	require.NoError(t, e.console.Delete(e.ctx, secret(env, "db")), "Secret deleted in its environment")

	// Never read back, not even its own.
	require.NoError(t, e.admin.Create(e.ctx, secret(env, "kept")))
	for _, c := range []struct {
		what string
		err  error
	}{
		{"get", e.console.Get(e.ctx, client.ObjectKey{Namespace: env, Name: "kept"}, &corev1.Secret{})},
		{"list", e.console.List(e.ctx, &corev1.SecretList{}, client.InNamespace(env))},
		{"list everywhere", e.console.List(e.ctx, &corev1.SecretList{})},
	} {
		require.True(t, apierrors.IsForbidden(c.err), "%s: %v", c.what, c.err)
		require.NotContains(t, c.err.Error(), names.ConsoleScopePolicy, c.what)
	}
}

// Every route of the console's API, served with the console's credentials,
// deploy/base's RBAC and both policies installed, does its work without a
// refusal.
func TestConsoleRBACCoversAPI(t *testing.T) {
	e := startGuard(t)
	const nsName = "cinelabs-dev"
	// What the project controller makes, as the console.
	require.NoError(t, e.console.Create(e.ctx, ns(nsName, envLabels("cinelabs", "dev"))))
	for _, role := range []string{names.ConsoleSecretsRole, names.ConsoleReaderRole} {
		require.NoError(t, e.console.Create(e.ctx, roleBinding(nsName, names.ConsoleBinding(role), role, subjectOf(role, nsName))))
	}
	require.NoError(t, e.console.Create(e.ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: names.BundleName}}))
	p := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"},
		Spec: v1alpha1.ProjectSpec{Environments: []v1alpha1.Environment{{Name: "dev"}}}}
	require.NoError(t, e.admin.Create(e.ctx, p))
	p.Status.Environments = []v1alpha1.EnvironmentStatus{{Name: "dev", Namespace: nsName, Phase: v1alpha1.EnvironmentReady}}
	require.NoError(t, e.admin.Status().Update(e.ctx, p))
	// What the applier and the operator make.
	require.NoError(t, e.admin.Create(e.ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "etl"},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "read", Image: "example.com/read:1"}}}}))
	require.NoError(t, e.admin.Create(e.ctx, &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "inbox"}}))
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, e.admin.Create(e.ctx, run))
	require.NoError(t, e.admin.Create(e.ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: nsName, Name: "etl-1-read-0", Labels: map[string]string{
			names.LabelRunUID: string(run.UID), names.LabelNode: "read", names.LabelAttempt: "0"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: names.NodeContainer, Image: "example.com/read:1"}}},
	}))

	console, err := client.New(e.cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	cs, err := kubernetes.NewForConfig(e.cfg)
	require.NoError(t, err)
	const token = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(token), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: console})
	api.Register(s, api.Config{Client: console, Reader: console, Pods: cs.CoreV1()})
	h := s.Handler()

	for _, c := range []struct {
		method, path, body string
		want               int // 0: anything but 403
	}{
		{"GET", "/api/projects", "", http.StatusOK},
		{"POST", "/api/projects", `{"name":"other","environments":[{"name":"dev"}]}`, http.StatusCreated},
		{"POST", "/api/projects/other/environments", `{"name":"prod"}`, http.StatusAccepted},
		{"DELETE", "/api/projects/other/environments/prod", "", http.StatusAccepted},
		{"GET", "/api/envs/cinelabs/dev", "", http.StatusOK},
		{"GET", "/api/projects/cinelabs/graph", "", http.StatusOK},
		// No kubelet in envtest: the log request reaches the API server,
		// which cannot fetch it.
		{"GET", "/api/envs/cinelabs/dev/runs/etl-1/logs?node=read&tail=10", "", 0},
		{"POST", "/api/envs/cinelabs/dev/runs", `{"pipeline":"etl"}`, http.StatusCreated},
		{"POST", "/api/envs/cinelabs/dev/runs/etl-1/stop", `{}`, http.StatusOK},
		{"PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":"v"}}`, http.StatusNoContent},
		{"PUT", "/api/envs/cinelabs/dev/secrets/db", `{"data":{"k":"w"}}`, http.StatusNoContent},
		{"DELETE", "/api/envs/cinelabs/dev/secrets/db", "", http.StatusNoContent},
		// Bundle edits: no applier runs here, so a wait runs out (504).
		{"GET", "/api/envs/cinelabs/dev/bundle", "", http.StatusOK},
		{"PUT", "/api/envs/cinelabs/dev/bundle/queue/jobs?wait=0",
			`{"apiVersion":"runnel.stream/v1alpha1","kind":"Queue","metadata":{"name":"jobs"}}`, http.StatusAccepted},
		{"PUT", "/api/envs/cinelabs/dev/bundle/pipeline/load?wait=1",
			`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":"load"},"spec":{"nodes":[{"id":"a","image":"example.com/a:1"}]}}`,
			http.StatusGatewayTimeout},
		{"DELETE", "/api/envs/cinelabs/dev/bundle/queue/jobs?wait=0", "", http.StatusAccepted},
		{"DELETE", "/api/projects/other", "", http.StatusAccepted},
		// Credentials: the material is created, then replaced without
		// being read (the console may not get it), and deleted with its
		// Credential.
		{"PUT", "/api/credentials/tok", `{"kind":"static","source":{"type":"static"},"projects":["cinelabs"]}`, http.StatusCreated},
		{"PUT", "/api/credentials/tok", `{"kind":"static","source":{"type":"static"},"projects":["cinelabs"],"description":"a token"}`, http.StatusOK},
		{"PUT", "/api/credentials/tok/material", `{"values":{"token":"a"}}`, http.StatusNoContent},
		{"PUT", "/api/credentials/tok/material", `{"values":{"token":"b"}}`, http.StatusNoContent},
		{"GET", "/api/credentials", "", http.StatusOK},
		{"DELETE", "/api/credentials/tok", "", http.StatusNoContent},
	} {
		r := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
		r.Host = "127.0.0.1:8081"
		r.Header.Set("Authorization", "Bearer "+token)
		if c.method != "GET" {
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		what := c.method + " " + c.path
		require.NotEqual(t, http.StatusForbidden, w.Code, "%s: %s", what, w.Body.String())
		require.NotContains(t, strings.ToLower(w.Body.String()), "forbidden", what)
		if c.want != 0 {
			require.Equal(t, c.want, w.Code, "%s: %s", what, w.Body.String())
		}
	}
	var runs v1alpha1.RunList
	require.NoError(t, e.admin.List(e.ctx, &runs, client.InNamespace(nsName)))
	require.Len(t, runs.Items, 2, "the console started a Run")
	require.NoError(t, e.admin.Get(e.ctx, client.ObjectKeyFromObject(run), run))
	require.True(t, run.Spec.Cancel, "the console stopped a Run")

	// The event stream's informers list (and watch) these cluster-wide.
	for _, l := range []client.ObjectList{&v1alpha1.PipelineList{}, &v1alpha1.QueueList{}, &v1alpha1.RunList{},
		&v1alpha1.ProjectList{}, &v1alpha1.BundleList{}} {
		require.NoError(t, console.List(e.ctx, l), "list %T cluster-wide as the console", l)
	}
}

// The two RoleBindings the console makes to itself in an environment are
// what the coordinator asks the API server about (internal/kube, Access):
// with them, its SubjectAccessReviews for the console allow get
// runs/streams and create and get queues/items there, and nowhere else;
// never update or delete of items (runnel-queue-admin's).
func TestConsoleCoordinatorAccessOnlyInEnvironments(t *testing.T) {
	e := startGuard(t)
	const env, other = "cinelabs-dev", "someones"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	require.NoError(t, e.admin.Create(e.ctx, ns(other, nil)))
	for _, role := range []string{names.StreamReaderRole, names.QueuePusherRole} {
		require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(role), role, subjectOf(role, env))), role)
	}
	allowed := func(namespace, verb, resource, sub, name string) bool {
		t.Helper()
		// As the coordinator asks it: the user, groups and UID of the
		// console's token review.
		sar := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   consoleUser,
			Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + names.SystemNamespace, "system:authenticated"},
			ResourceAttributes: &authorizationv1.ResourceAttributes{Namespace: namespace, Verb: verb, Group: names.APIGroup,
				Resource: resource, Subresource: sub, Name: name},
		}}
		require.NoError(t, e.admin.Create(e.ctx, sar))
		return sar.Status.Allowed
	}
	// The API server's authorizer learns of a RoleBinding from a watch, a
	// moment after the create returns. Each binding is awaited by one access
	// it grants; what is refused below is then refused with both in force.
	require.Eventually(t, func() bool {
		return allowed(env, "get", names.RunResource, names.StreamsSubresource, "etl-1")
	}, guardWait, guardTick, "%s never took effect", names.StreamReaderRole)
	require.Eventually(t, func() bool {
		return allowed(env, "create", names.QueueResource, names.QueueItemsSubresource, "inbox")
	}, guardWait, guardTick, "%s never took effect", names.QueuePusherRole)
	require.True(t, allowed(env, "get", names.QueueResource, names.QueueItemsSubresource, "inbox"))
	require.False(t, allowed(env, "update", names.QueueResource, names.QueueItemsSubresource, "inbox"))
	require.False(t, allowed(env, "delete", names.QueueResource, names.QueueItemsSubresource, "inbox"))
	for _, n := range []string{other, "kube-system", names.SystemNamespace} {
		require.False(t, allowed(n, "get", names.RunResource, names.StreamsSubresource, "etl-1"), n)
		require.False(t, allowed(n, "create", names.QueueResource, names.QueueItemsSubresource, "inbox"), n)
	}
}

// The console lists pods and reads their logs only in its environment
// namespaces, where runnel-console-reader is bound; nowhere else. It reads
// no Events and gets no pod anywhere.
func TestConsoleReadsPodsOnlyInEnvironments(t *testing.T) {
	e := startGuard(t)
	const env = "cinelabs-dev"
	require.NoError(t, e.console.Create(e.ctx, ns(env, envLabels("cinelabs", "dev"))))
	require.NoError(t, e.console.Create(e.ctx, roleBinding(env, names.ConsoleBinding(names.ConsoleReaderRole), names.ConsoleReaderRole,
		subjectOf(names.ConsoleReaderRole, env))))
	pod := func(n string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: n, Name: "p"},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1"}}}}
	}
	require.NoError(t, e.admin.Create(e.ctx, ns("someones", nil)))
	require.NoError(t, e.admin.Create(e.ctx, pod("kube-system")))
	require.NoError(t, e.admin.Create(e.ctx, pod("someones")))
	require.NoError(t, e.admin.Create(e.ctx, pod(env)))
	cs, err := kubernetes.NewForConfig(e.cfg)
	require.NoError(t, err)

	for _, n := range []string{"kube-system", "someones", ""} {
		err := e.console.List(e.ctx, &corev1.PodList{}, client.InNamespace(n))
		require.True(t, apierrors.IsForbidden(err), "list pods in %q: %v", n, err)
	}
	for _, n := range []string{"kube-system", "someones"} {
		require.True(t, apierrors.IsForbidden(e.console.Get(e.ctx, client.ObjectKey{Namespace: n, Name: "p"}, &corev1.Pod{})), n)
		_, err := cs.CoreV1().Pods(n).GetLogs("p", &corev1.PodLogOptions{}).DoRaw(e.ctx)
		require.True(t, apierrors.IsForbidden(err), "log in %s: %v", n, err)
	}

	require.NoError(t, e.console.List(e.ctx, &corev1.PodList{}, client.InNamespace(env)))
	err = e.console.List(e.ctx, &corev1.EventList{}, client.InNamespace(env))
	require.True(t, apierrors.IsForbidden(err), "list events in its environment: %v", err)
	require.True(t, apierrors.IsForbidden(e.console.Get(e.ctx, client.ObjectKey{Namespace: env, Name: "p"}, &corev1.Pod{})),
		"get a pod in its environment")
	_, err = cs.CoreV1().Pods(env).GetLogs("p", &corev1.PodLogOptions{}).DoRaw(e.ctx)
	require.False(t, apierrors.IsForbidden(err), "log in its environment: %v", err)
}

// In its own namespace the console reads the platform Secret by name and
// nothing else: not its own token Secret, no list, no write.
func TestConsoleReadsOnlyPlatformSecret(t *testing.T) {
	e := startGuard(t)
	key := func(n string) client.ObjectKey { return client.ObjectKey{Namespace: names.SystemNamespace, Name: n} }

	err := e.console.Get(e.ctx, key(names.PlatformSecret), &corev1.Secret{})
	require.False(t, apierrors.IsForbidden(err), "get %s: %v", names.PlatformSecret, err)
	require.True(t, err == nil || apierrors.IsNotFound(err), "get %s: %v", names.PlatformSecret, err)

	require.NoError(t, e.admin.Create(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: names.SystemNamespace, Name: names.PlatformSecret}}))
	var s corev1.Secret
	require.NoError(t, e.console.Get(e.ctx, key(names.PlatformSecret), &s))

	err = e.console.Get(e.ctx, key(names.ConsoleTokenSecret), &corev1.Secret{})
	require.True(t, apierrors.IsForbidden(err), "get %s: %v", names.ConsoleTokenSecret, err)
	err = e.console.List(e.ctx, &corev1.SecretList{}, client.InNamespace(names.SystemNamespace))
	require.True(t, apierrors.IsForbidden(err), "list secrets: %v", err)
	s.StringData = map[string]string{names.PlatformKeyURL: "https://example.com"}
	err = e.console.Update(e.ctx, &s)
	require.True(t, apierrors.IsForbidden(err), "update %s: %v", names.PlatformSecret, err)
}

// In runnel-registries the console writes, reads and deletes the
// registries' pull secrets by name, never lists them, and the scope policy
// admits nothing else of its kinds there.
func TestConsoleRegistrySecrets(t *testing.T) {
	e := startGuard(t)
	reg := names.RegistriesNamespace
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: reg, Name: "starter-pull"},
		StringData: map[string]string{".dockerconfigjson": "{}"}}
	require.NoError(t, e.console.Create(e.ctx, secret), "create")
	var got corev1.Secret
	require.NoError(t, e.console.Get(e.ctx, client.ObjectKeyFromObject(secret), &got), "get")
	got.StringData = map[string]string{".dockerconfigjson": `{"auths":{}}`}
	require.NoError(t, e.console.Update(e.ctx, &got), "update")
	require.NoError(t, e.console.Delete(e.ctx, &got), "delete")

	err := e.console.List(e.ctx, &corev1.SecretList{}, client.InNamespace(reg))
	require.True(t, apierrors.IsForbidden(err), "list: %v", err)
	// Its other kinds stay out: a ServiceAccount is refused by the policy
	// even though RBAC grants the create cluster-wide.
	refusedByScope(t, e.console.Create(e.ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: reg, Name: "x"}}),
		"ServiceAccount in runnel-registries")
}

// In runnel-credentials the console creates, replaces and deletes the
// credentials' Secrets by name and can never read or list them; the scope
// policy admits nothing else of its kinds there.
func TestConsoleCredentialSecrets(t *testing.T) {
	e := startGuard(t)
	ns := names.CredentialsNamespace
	secret := func() *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "gcp-prod"},
			StringData: map[string]string{"key.json": "{}"}}
	}
	require.NoError(t, e.console.Create(e.ctx, secret()), "create")
	require.NoError(t, e.console.Update(e.ctx, secret()), "replace without reading")
	err := e.console.Get(e.ctx, client.ObjectKeyFromObject(secret()), &corev1.Secret{})
	require.True(t, apierrors.IsForbidden(err), "get: %v", err)
	err = e.console.List(e.ctx, &corev1.SecretList{}, client.InNamespace(ns))
	require.True(t, apierrors.IsForbidden(err), "list: %v", err)
	require.NoError(t, e.console.Delete(e.ctx, secret()), "delete")
	refusedByScope(t, e.console.Create(e.ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "x"}}),
		"ServiceAccount in runnel-credentials")
}

// The operator, with deploy/base's RBAC and policies and the writer role
// bound in an environment namespace as the console binds it, creates and
// updates there only its runnel-pull-* copies labelled with their
// registry; in its own namespace its CA Secrets are untouched by the
// policy.
func TestOperatorWritesOnlyPullSecretCopies(t *testing.T) {
	t.Parallel()
	operatorUser := "system:serviceaccount:" + names.SystemNamespace + ":" + operatorName
	cfg, admin := envtest.StartAs(t, operatorUser, "system:serviceaccounts", "system:serviceaccounts:"+names.SystemNamespace)
	ctx := t.Context()
	// The environment's namespace comes first: once the console's
	// namespace guard is in force, only the console makes one.
	const env = "cinelabs-dev"
	require.NoError(t, admin.Create(ctx, ns(env, envLabels("cinelabs", "dev"))))
	for _, o := range render(t, "base") {
		if slices.Contains(installedKinds, o.GetKind()) {
			require.NoError(t, admin.Create(ctx, o), "%s %s", o.GetKind(), o.GetName())
		}
	}
	operator, err := client.New(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)

	for _, role := range []string{names.PullSecretReaderRole, names.PullSecretWriterRole} {
		require.NoError(t, admin.Create(ctx, roleBinding(env, names.ConsoleBinding(role), role, subjectOf(role, env))))
	}
	secret := func(name string, labels map[string]string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: env, Name: name, Labels: labels},
			StringData: map[string]string{".dockerconfigjson": "{}"}}
	}
	reg := map[string]string{names.LabelRillRegistry: "starter"}
	refused := func(err error, what string) {
		t.Helper()
		require.Error(t, err, what)
		require.True(t, apierrors.IsForbidden(err) || apierrors.IsInvalid(err), "%s: %v", what, err)
		require.Contains(t, err.Error(), names.OperatorPullSecretsPolicy, what)
	}

	// The policy takes a moment to become active.
	i := 0
	require.Eventually(t, func() bool {
		i++
		err := operator.Create(ctx, secret(fmt.Sprintf("probe-%d", i), nil))
		return err != nil && strings.Contains(err.Error(), names.OperatorPullSecretsPolicy)
	}, guardWait, guardTick, "the operator pull-secrets policy never became active")

	refused(operator.Create(ctx, secret(names.PullSecretPrefix+"x", nil)), "create without the label")
	refused(operator.Create(ctx, secret("db", reg)), "create without the prefix")
	require.NoError(t, operator.Create(ctx, secret(names.PullSecretPrefix+"starter", reg)), "its copy")
	var got corev1.Secret
	require.NoError(t, operator.Get(ctx, client.ObjectKey{Namespace: env, Name: names.PullSecretPrefix + "starter"}, &got))
	got.StringData = map[string]string{".dockerconfigjson": `{"auths":{}}`}
	require.NoError(t, operator.Update(ctx, &got), "its copy updated")
	got.Labels = nil
	refused(operator.Update(ctx, &got), "its copy stripped of the label")

	// A project's own Secrets, even under the prefix, are never overwritten.
	require.NoError(t, admin.Create(ctx, secret("db", nil)))
	require.NoError(t, admin.Create(ctx, secret(names.PullSecretPrefix+"theirs", nil)))
	for _, name := range []string{"db", names.PullSecretPrefix + "theirs"} {
		var s corev1.Secret
		require.NoError(t, operator.Get(ctx, client.ObjectKey{Namespace: env, Name: name}, &s))
		s.Labels = reg
		refused(operator.Update(ctx, &s), "update of "+name)
	}
	// No delete.
	err = operator.Delete(ctx, &got)
	require.True(t, apierrors.IsForbidden(err), "delete: %v", err)
	require.NotContains(t, err.Error(), names.OperatorPullSecretsPolicy)

	// In its own namespace the policy does not apply: its CA Secret.
	require.NoError(t, operator.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: names.SystemNamespace, Name: names.CASecret}}))
}
