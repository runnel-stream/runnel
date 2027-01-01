package projects

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

func init() { log.SetLogger(logr.Discard()) }

const (
	testImage       = "example.com/runnel-applier:test"
	testSystem      = "runnel-system"
	waitTimeout     = 10 * time.Second
	waitRunsTimeout = 30 * time.Second // beyond the 15 s recheck of a removal waiting for Runs
	waitTick        = 50 * time.Millisecond
)

// env is one test's API server and a project controller running against it.
type env struct {
	t   *testing.T
	ctx context.Context
	cfg *rest.Config
	c   client.Client // uncached, straight to the API server
	r   *Reconciler
	// wrap, if a before func sets it, wraps the controller's client.
	wrap func(client.Client) client.Client
}

// start starts an API server of the test's own (namespaces are never
// deleted in envtest, which has no namespace controller) and runs the
// project controller until the test ends. before, if given, runs before
// the controller starts.
func start(t *testing.T, before ...func(*env)) *env {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	e := &env{t: t, ctx: ctx, cfg: cfg, c: c}
	for _, b := range before {
		b(e)
	}

	skip := true // the tests run in parallel, each with its own manager
	clientOpts := ClientOptions()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  CacheOptions(),
		Client:                 clientOpts,
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	cl := mgr.GetClient()
	if e.wrap != nil {
		cl = e.wrap(cl)
	}
	e.r = &Reconciler{Client: cl, ApplierImage: testImage, SystemNamespace: testSystem}
	require.NoError(t, Setup(mgr, e.r))
	require.NotNil(t, e.r.Guard, "Setup makes the guard check")
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("manager: %v", err)
		}
	})
	return e
}

func (e *env) createProject(name string, envs ...v1alpha1.Environment) {
	e.t.Helper()
	require.NoError(e.t, e.c.Create(e.ctx, &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.ProjectSpec{Environments: envs}}))
}

// environment waits until the status of project's environment env meets ok
// and returns it.
func (e *env) environment(project, envName string, timeout time.Duration, ok func(v1alpha1.EnvironmentStatus) bool) v1alpha1.EnvironmentStatus {
	e.t.Helper()
	var got v1alpha1.EnvironmentStatus
	var last []v1alpha1.EnvironmentStatus
	require.Eventually(e.t, func() bool {
		var p v1alpha1.Project
		if err := e.c.Get(e.ctx, client.ObjectKey{Name: project}, &p); err != nil {
			return false
		}
		last = p.Status.Environments
		for _, s := range p.Status.Environments {
			if s.Name == envName && ok(s) {
				got = s
				return true
			}
		}
		return false
	}, timeout, waitTick, "environment %s of project %s; last status %+v", envName, project, &last)
	return got
}

// markAvailable plays the kubelet: the applier Deployment of ns reports an
// available replica.
func (e *env) markAvailable(ns string) {
	e.t.Helper()
	var d appsv1.Deployment
	require.Eventually(e.t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ApplierName}, &d) == nil
	}, waitTimeout, waitTick)
	d.Status.Replicas, d.Status.ReadyReplicas, d.Status.AvailableReplicas, d.Status.UpdatedReplicas = 1, 1, 1, 1
	require.NoError(e.t, e.c.Status().Update(e.ctx, &d))
}

// installGuard makes the admission policy names.ConsoleNamespaceGuard and
// its binding. The console only checks that both exist (and that the
// binding denies); the rules are deploy/base's, tested in package deploy.
// Here the policy validates nothing, so the test's own writes pass.
func (e *env) installGuard() {
	e.t.Helper()
	installGuard(e.t, e.ctx, e.c)
}

func installGuard(t *testing.T, ctx context.Context, c client.Client) {
	t.Helper()
	fail := admissionregistrationv1.Fail
	require.NoError(t, c.Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleNamespaceGuard},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: &fail,
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Delete},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"namespaces"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{Expression: "true"}},
		},
	}))
	require.NoError(t, c.Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleNamespaceGuard},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        names.ConsoleNamespaceGuard,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}))
}

func (e *env) namespace(name string) *corev1.Namespace {
	e.t.Helper()
	var ns corev1.Namespace
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Name: name}, &ns))
	return &ns
}

func (e *env) bundle(ns string) *v1alpha1.Bundle {
	e.t.Helper()
	var b v1alpha1.Bundle
	require.Eventually(e.t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &b) == nil
	}, waitTimeout, waitTick)
	return &b
}

// wantBindings are the RoleBindings of an environment namespace ns: name
// (= ClusterRole) to subject.
func wantBindings(ns string) map[string]rbacv1.Subject {
	sa := func(name, namespace string) rbacv1.Subject {
		return rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: namespace}
	}
	return map[string]rbacv1.Subject{
		names.EnvironmentOperatorRole:    sa(names.OperatorName, testSystem),
		names.PullSecretReaderRole:       sa(names.OperatorName, testSystem),
		names.PullSecretWriterRole:       sa(names.OperatorName, testSystem),
		names.EnvironmentCoordinatorRole: sa(names.CoordinatorName, testSystem),
		names.ApplierRole:                sa(names.ApplierName, ns),
		names.ConsoleSecretsRole:         sa(names.ConsoleName, testSystem),
		names.ConsoleReaderRole:          sa(names.ConsoleName, testSystem),
		names.StreamReaderRole:           sa(names.ConsoleName, testSystem),
		names.QueuePusherRole:            sa(names.ConsoleName, testSystem),
	}
}

// requireBindings checks that ns holds exactly the nine RoleBindings of
// the console, each named names.ConsoleBinding(role) with its roleRef and
// single subject, besides the RoleBindings named others (and no more).
func (e *env) requireBindings(ns string, others ...string) {
	e.t.Helper()
	want := wantBindings(ns)
	var list rbacv1.RoleBindingList
	require.Eventually(e.t, func() bool {
		return e.c.List(e.ctx, &list, client.InNamespace(ns)) == nil && len(list.Items) == len(want)+len(others)
	}, waitTimeout, waitTick)
	for _, rb := range list.Items {
		if slices.Contains(others, rb.Name) {
			continue
		}
		role, ok := strings.CutSuffix(rb.Name, names.ConsoleBindingSuffix)
		require.True(e.t, ok, "unexpected RoleBinding %s", rb.Name)
		subject, ok := want[role]
		require.True(e.t, ok, "unexpected RoleBinding %s", rb.Name)
		require.Equal(e.t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role}, rb.RoleRef, rb.Name)
		require.Equal(e.t, []rbacv1.Subject{subject}, rb.Subjects, rb.Name)
	}
}

func TestProjectCreatesEnvironment(t *testing.T) {
	e := start(t)
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	const ns = "cinelabs-dev"

	b := e.bundle(ns)
	require.Zero(t, b.Spec.Revision)
	require.Empty(t, b.Spec.Objects)

	n := e.namespace(ns)
	require.Equal(t, "cinelabs", n.Labels[names.LabelOwnerProject])
	require.Equal(t, "dev", n.Labels[names.LabelOwnerEnvironment])
	require.Equal(t, names.EnvironmentEnabled, n.Labels[names.LabelEnvironment])
	e.requireBindings(ns)

	var sa corev1.ServiceAccount
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ApplierName}, &sa))
	// Its token is mounted only where the Deployment asks: a pipeline node
	// naming serviceAccountName runnel-applier gets none.
	require.NotNil(t, sa.AutomountServiceAccountToken)
	require.False(t, *sa.AutomountServiceAccountToken)
	var d appsv1.Deployment
	require.Eventually(t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ApplierName}, &d) == nil
	}, waitTimeout, waitTick)
	require.Equal(t, int32(1), *d.Spec.Replicas)
	require.Equal(t, names.ApplierName, d.Spec.Template.Spec.ServiceAccountName)
	require.NotNil(t, d.Spec.Template.Spec.AutomountServiceAccountToken)
	require.True(t, *d.Spec.Template.Spec.AutomountServiceAccountToken)
	// What the console-scope policy refuses (deploy/base/console-scope.yaml).
	require.Empty(t, d.Spec.Template.Spec.Volumes)
	require.Empty(t, d.Spec.Template.Spec.InitContainers)
	require.Empty(t, d.Spec.Template.Spec.ImagePullSecrets)
	require.Len(t, d.Spec.Template.Spec.Containers, 1)
	ctr := d.Spec.Template.Spec.Containers[0]
	require.Empty(t, ctr.EnvFrom)
	require.Equal(t, testImage, ctr.Image)
	require.Equal(t, []corev1.EnvVar{{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "metadata.namespace"}}}}, ctr.Env)
	require.Equal(t, "10m", ctr.Resources.Requests.Cpu().String())
	require.Equal(t, "32Mi", ctr.Resources.Requests.Memory().String())
	require.Equal(t, "64Mi", ctr.Resources.Limits.Memory().String())
	require.True(t, *ctr.SecurityContext.RunAsNonRoot)
	require.True(t, *ctr.SecurityContext.ReadOnlyRootFilesystem)
	require.Equal(t, "/healthz", ctr.LivenessProbe.HTTPGet.Path)
	require.Equal(t, "/readyz", ctr.ReadinessProbe.HTTPGet.Path)
	// The applier binary listens and serves its probes there
	// (cmd/runnel-applier, TestPortIsTheConsoles).
	require.Equal(t, []corev1.ContainerPort{{Name: "http", ContainerPort: names.ApplierPort, Protocol: corev1.ProtocolTCP}}, ctr.Ports)
	require.Equal(t, names.ApplierHealthzPath, ctr.LivenessProbe.HTTPGet.Path)
	require.Equal(t, names.ApplierReadyzPath, ctr.ReadinessProbe.HTTPGet.Path)
	require.Equal(t, "http", ctr.LivenessProbe.HTTPGet.Port.String())

	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentCreating
	})
	e.markAvailable(ns)
	s := e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	require.Equal(t, ns, s.Namespace)
	require.Empty(t, s.Message)

	var p v1alpha1.Project
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p))
	require.Contains(t, p.Finalizers, names.EnvironmentsFinalizer)
	require.Equal(t, p.Generation, p.Status.ObservedGeneration)
}

func TestEnvironmentNamespaceTaken(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	})
	before := e.namespace(ns).Labels
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	s := e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentFailed
	})
	require.Equal(t, "namespace cinelabs-dev exists and does not belong to project cinelabs environment dev", s.Message)
	require.Equal(t, before, e.namespace(ns).Labels)

	var rbs rbacv1.RoleBindingList
	require.NoError(t, e.c.List(e.ctx, &rbs, client.InNamespace(ns)))
	require.Empty(t, rbs.Items)
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ApplierName}, &appsv1.Deployment{})))
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.BundleName}, &v1alpha1.Bundle{})))
}

func TestTwoProjectsSameNamespace(t *testing.T) {
	e := start(t)
	e.createProject("a", v1alpha1.Environment{Name: "x", Namespace: "shared"})
	e.bundle("shared")
	e.createProject("b", v1alpha1.Environment{Name: "y", Namespace: "shared"})
	s := e.environment("b", "y", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentFailed
	})
	require.Equal(t, "namespace shared exists and does not belong to project b environment y", s.Message)

	e.markAvailable("shared")
	e.environment("a", "x", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	n := e.namespace("shared")
	require.Equal(t, "a", n.Labels[names.LabelOwnerProject])
	require.Equal(t, "x", n.Labels[names.LabelOwnerEnvironment])
	e.requireBindings("shared")
}

func TestEnvironmentResumes(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		want := wantBindings(ns)
		for _, role := range []string{names.EnvironmentOperatorRole, names.ApplierRole} {
			require.NoError(t, e.c.Create(e.ctx, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.ConsoleBinding(role)},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
				Subjects:   []rbacv1.Subject{want[role]},
			}))
		}
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	e.requireBindings(ns)
	e.markAvailable(ns)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	require.Equal(t, names.EnvironmentEnabled, e.namespace(ns).Labels[names.LabelEnvironment])
}

// An environment made before the console's reader role existed, with the
// five RoleBindings of then, gets the reader's on the controller's next
// pass.
func TestEnvironmentGetsReaderBinding(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		require.NoError(t, e.c.Create(e.ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName,
			Labels: ownerLabels("cinelabs", "dev")}}))
		for role, subject := range wantBindings(ns) {
			if role == names.ConsoleReaderRole {
				continue
			}
			require.NoError(t, e.c.Create(e.ctx, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.ConsoleBinding(role), Labels: ownerLabels("cinelabs", "dev")},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
				Subjects:   []rbacv1.Subject{subject},
			}))
		}
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	var rb rbacv1.RoleBinding
	require.Eventually(t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ConsoleBinding(names.ConsoleReaderRole)}, &rb) == nil
	}, waitTimeout, waitTick)
	require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.ConsoleReaderRole}, rb.RoleRef)
	require.Equal(t, []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: names.ConsoleName, Namespace: testSystem}}, rb.Subjects)
	e.requireBindings(ns)
}

// A RoleBinding of an expected name with another roleRef (immutable) is
// replaced.
func TestRoleBindingWrongRoleRefReplaced(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		require.NoError(t, e.c.Create(e.ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.ConsoleBinding(names.ApplierRole)},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.EnvironmentOperatorRole},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "someone", Namespace: ns}},
		}))
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	require.Eventually(t, func() bool {
		var rb rbacv1.RoleBinding
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: names.ConsoleBinding(names.ApplierRole)}, &rb) == nil &&
			rb.RoleRef.Name == names.ApplierRole
	}, waitTimeout, waitTick)
	e.requireBindings(ns)
}

// An environment made before the console named its RoleBindings
// names.ConsoleBinding(role): each RoleBinding it made then, named after
// its ClusterRole and carrying this environment's owner labels, is
// deleted, and the new ones made.
func TestOldConsoleBindingRemoved(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		for role, subject := range wantBindings(ns) {
			require.NoError(t, e.c.Create(e.ctx, &rbacv1.RoleBinding{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: role, Labels: ownerLabels("cinelabs", "dev")},
				RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
				Subjects:   []rbacv1.Subject{subject},
			}))
		}
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	e.requireBindings(ns)
	for role := range wantBindings(ns) {
		require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: role}, &rbacv1.RoleBinding{})), role)
	}
}

// A RoleBinding named after one of the ClusterRoles that the console did
// not make (no owner labels, or another environment's) is never touched:
// the console's own binding stands beside it.
func TestUserBindingWithRoleNameKept(t *testing.T) {
	const ns = "cinelabs-dev"
	user := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.StreamReaderRole},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.StreamReaderRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: "team-a-analysts"}},
	}
	foreign := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.QueuePusherRole, Labels: ownerLabels("other", "dev")},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.QueuePusherRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "ingest", Namespace: ns}},
	}
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		require.NoError(t, e.c.Create(e.ctx, user))
		require.NoError(t, e.c.Create(e.ctx, foreign))
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	e.markAvailable(ns)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	e.requireBindings(ns, names.StreamReaderRole, names.QueuePusherRole)
	for _, before := range []*rbacv1.RoleBinding{user, foreign} {
		var now rbacv1.RoleBinding
		require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: before.Name}, &now))
		require.Equal(t, before.ResourceVersion, now.ResourceVersion, "%s untouched", before.Name)
		require.Equal(t, before.Subjects, now.Subjects, before.Name)
	}
}

func TestRemoveEnvironmentWaitsForRuns(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.markAvailable(ns)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	before := e.bundle(ns).Spec.Revision
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "r1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p1"}}}
	require.NoError(t, e.c.Create(e.ctx, run))

	var p v1alpha1.Project
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p))
	p.Spec.Environments = nil
	require.NoError(t, e.c.Update(e.ctx, &p))

	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentRemoving && s.Message == "waiting for 1 runs to end"
	})
	b := e.bundle(ns)
	require.Empty(t, b.Spec.Objects)
	require.Equal(t, before+1, b.Spec.Revision)
	require.Nil(t, e.namespace(ns).DeletionTimestamp)

	require.NoError(t, e.c.Delete(e.ctx, run))
	require.Eventually(t, func() bool {
		return e.namespace(ns).DeletionTimestamp != nil
	}, waitRunsTimeout, waitTick)
	require.Equal(t, before+1, e.bundle(ns).Spec.Revision, "the revision moves on once")
}

// The applier's Schedules are waited for, as its Queues are, before the
// Runs: so no Schedule starts a Run during a removal.
func TestRemovalWaitsForSchedules(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.markAvailable(ns)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	sched := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "nightly",
		Labels: map[string]string{names.LabelBundle: names.BundleName}},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "p1"}, Cron: "0 9 * * *"}}
	require.NoError(t, e.c.Create(e.ctx, sched))
	// Not the applier's: never waited for.
	require.NoError(t, e.c.Create(e.ctx, &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "by-hand"},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: "p1"}, Cron: "0 9 * * *"}}))
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "r1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p1"}}}
	require.NoError(t, e.c.Create(e.ctx, run))

	var p v1alpha1.Project
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p))
	p.Spec.Environments = nil
	require.NoError(t, e.c.Update(e.ctx, &p))

	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentRemoving &&
			s.Message == "waiting for 1 schedules to be removed (the applier prunes them)"
	})
	require.Nil(t, e.namespace(ns).DeletionTimestamp)

	// Pruned (here by the test, as the applier would): now the Runs.
	require.NoError(t, e.c.Delete(e.ctx, sched))
	e.environment("cinelabs", "dev", waitRunsTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentRemoving && s.Message == "waiting for 1 runs to end"
	})
	require.Nil(t, e.namespace(ns).DeletionTimestamp)
}

func TestDeleteProjectFinalizer(t *testing.T) {
	e := start(t)
	const ns = "cinelabs-dev"
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	p := &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}
	require.Eventually(t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKeyFromObject(p), p) == nil && len(p.Finalizers) > 0
	}, waitTimeout, waitTick)
	require.NoError(t, e.c.Delete(e.ctx, p))

	var n *corev1.Namespace
	require.Eventually(t, func() bool {
		n = e.namespace(ns)
		return n.DeletionTimestamp != nil
	}, waitTimeout, waitTick)
	require.NoError(t, e.c.Get(e.ctx, client.ObjectKeyFromObject(p), p), "the Project waits for its namespace")

	// Play the namespace controller: the namespace's contents are gone.
	cs, err := kubernetes.NewForConfig(e.cfg)
	require.NoError(t, err)
	n.Spec.Finalizers = nil
	_, err = cs.CoreV1().Namespaces().Finalize(e.ctx, n, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Name: ns}, &corev1.Namespace{}))
	}, waitTimeout, waitTick)
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKeyFromObject(p), &v1alpha1.Project{}))
	}, waitTimeout, waitTick)
}

func TestBundleNotOverwritten(t *testing.T) {
	const ns = "cinelabs-dev"
	pipeline, err := json.Marshal(map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": map[string]any{"name": "p1"},
		"spec": map[string]any{"nodes": []any{map[string]any{"id": "fetch", "image": "example.com/fetch:1"}}},
	})
	require.NoError(t, err)
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		require.NoError(t, e.c.Create(e.ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName},
			Spec: v1alpha1.BundleSpec{Revision: 3, Objects: []runtime.RawExtension{{Raw: pipeline}}}}))
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.markAvailable(ns)
	// Ready is set only after the Bundle step has run.
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	b := e.bundle(ns)
	require.Equal(t, int64(3), b.Spec.Revision)
	require.Len(t, b.Spec.Objects, 1)
}

// A Failed environment's namespace, someone else's or another project's,
// is never deleted or changed, whether the Project is deleted or the
// environment leaves the spec.
func TestFailedEnvironmentNeverDeletesForeignNamespace(t *testing.T) {
	t.Run("delete project", func(t *testing.T) {
		const ns = "cinelabs-dev"
		e := start(t, func(e *env) {
			require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
		})
		before := e.namespace(ns).Labels
		e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
		e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
			return s.Phase == v1alpha1.EnvironmentFailed
		})
		require.NoError(t, e.c.Delete(e.ctx, &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"}}))
		require.Eventually(t, func() bool {
			return apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &v1alpha1.Project{}))
		}, waitTimeout, waitTick)
		n := e.namespace(ns)
		require.Nil(t, n.DeletionTimestamp)
		require.Equal(t, before, n.Labels)
	})
	t.Run("remove environment of another project's namespace", func(t *testing.T) {
		e := start(t)
		e.createProject("a", v1alpha1.Environment{Name: "x", Namespace: "shared"})
		e.bundle("shared")
		before := e.namespace("shared").Labels
		e.createProject("b", v1alpha1.Environment{Name: "y", Namespace: "shared"})
		e.environment("b", "y", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
			return s.Phase == v1alpha1.EnvironmentFailed
		})

		var p v1alpha1.Project
		require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Name: "b"}, &p))
		p.Spec.Environments = nil
		require.NoError(t, e.c.Update(e.ctx, &p))
		require.Eventually(t, func() bool {
			var p v1alpha1.Project
			return e.c.Get(e.ctx, client.ObjectKey{Name: "b"}, &p) == nil && len(p.Status.Environments) == 0 &&
				p.Status.ObservedGeneration == p.Generation
		}, waitTimeout, waitTick)
		n := e.namespace("shared")
		require.Nil(t, n.DeletionTimestamp)
		require.Equal(t, before, n.Labels)

		require.NoError(t, e.c.Delete(e.ctx, &p))
		require.Eventually(t, func() bool {
			return apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Name: "b"}, &v1alpha1.Project{}))
		}, waitTimeout, waitTick)
		n = e.namespace("shared")
		require.Nil(t, n.DeletionTimestamp)
		require.Equal(t, before, n.Labels)
		e.bundle("shared") // project a's environment is untouched
		e.requireBindings("shared")
	})
}

// A namespace labelled as the project's, for an environment the spec no
// longer has and the status never recorded (its status write was lost), is
// removed by the usual steps, where the namespace guard is installed.
func TestOrphanedNamespaceRemoved(t *testing.T) {
	const orphan = "cinelabs-old"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: orphan, Labels: ownerLabels("cinelabs", "old")}}))
		require.NoError(t, e.c.Create(e.ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: orphan, Name: names.BundleName},
			Spec: v1alpha1.BundleSpec{Revision: 2}}))
		e.installGuard()
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	s := e.environment("cinelabs", "old", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentRemoving
	})
	require.Equal(t, orphan, s.Namespace)
	require.Eventually(t, func() bool {
		return e.namespace(orphan).DeletionTimestamp != nil
	}, waitTimeout, waitTick)
	b := e.bundle(orphan)
	require.Equal(t, int64(3), b.Spec.Revision, "the Bundle is emptied at the next revision first")
	e.bundle("cinelabs-dev")
}

// A Bundle that exists without the owner labels gets them; its spec is
// left alone.
func TestBundleGetsOwnerLabels(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: ownerLabels("cinelabs", "dev")}}))
		require.NoError(t, e.c.Create(e.ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName},
			Spec: v1alpha1.BundleSpec{Revision: 5}}))
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	require.Eventually(t, func() bool {
		b := e.bundle(ns)
		return b.Labels[names.LabelOwnerProject] == "cinelabs" && b.Labels[names.LabelOwnerEnvironment] == "dev"
	}, waitTimeout, waitTick)
	require.Equal(t, int64(5), e.bundle(ns).Spec.Revision)
}

// Without the namespace guard, the owner labels prove nothing (anyone who
// can create namespaces could set them), so a labelled namespace that the
// Project's status does not name is left alone; once the policy and its
// binding exist and the console has noticed, it is removed.
func TestLeftoversNeedGuard(t *testing.T) {
	const orphan = "cinelabs-old"
	e := start(t, func(e *env) {
		require.NoError(t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: orphan, Labels: ownerLabels("cinelabs", "old")}}))
	})
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.markAvailable("cinelabs-dev")
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	// A few more passes: touch the orphan, whose events reach the Project.
	n := e.namespace(orphan)
	n.Annotations = map[string]string{"touch": "1"}
	require.NoError(t, e.c.Update(e.ctx, n))
	require.Never(t, func() bool {
		var p v1alpha1.Project
		require.NoError(t, e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p))
		return len(p.Status.Environments) != 1 || e.namespace(orphan).DeletionTimestamp != nil
	}, 2*time.Second, waitTick, "the orphan is touched without the guard")
	require.False(t, e.r.Guard.Installed())

	e.installGuard()
	require.True(t, e.r.Guard.Check(e.ctx))
	s := e.environment("cinelabs", "old", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentRemoving
	})
	require.Equal(t, orphan, s.Namespace)
	require.Eventually(t, func() bool {
		return e.namespace(orphan).DeletionTimestamp != nil
	}, waitTimeout, waitTick)
}

// Every environment namespace enforces the baseline Pod Security Standard;
// the controller puts the label back when it is weakened or removed, and
// leaves a stricter level alone.
func TestEnvironmentPodSecurity(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t)
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})
	e.bundle(ns)
	n := e.namespace(ns)
	require.Equal(t, names.PodSecurityBaseline, n.Labels[names.LabelPodSecurityEnforce])
	require.Equal(t, names.PodSecurityLatest, n.Labels[names.LabelPodSecurityEnforceVersion])

	// The API server's PodSecurity admission enforces it.
	err := e.c.Create(e.ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "privileged"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.com/x:1",
			SecurityContext: &corev1.SecurityContext{Privileged: ptr(true)}}}},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "violates PodSecurity")

	for _, weaken := range []func(map[string]string){
		func(l map[string]string) { l[names.LabelPodSecurityEnforce] = "privileged" },
		func(l map[string]string) { delete(l, names.LabelPodSecurityEnforce) },
	} {
		n := e.namespace(ns)
		weaken(n.Labels)
		require.NoError(t, e.c.Update(e.ctx, n))
		require.Eventually(t, func() bool {
			return e.enforce(ns) == names.PodSecurityBaseline
		}, waitTimeout, waitTick, "restored")
	}

	// A pinned (older) version is set back to latest.
	n = e.namespace(ns)
	n.Labels[names.LabelPodSecurityEnforceVersion] = "v1.25"
	require.NoError(t, e.c.Update(e.ctx, n))
	require.Eventually(t, func() bool {
		var n corev1.Namespace
		return e.c.Get(context.Background(), client.ObjectKey{Name: ns}, &n) == nil &&
			n.Labels[names.LabelPodSecurityEnforceVersion] == names.PodSecurityLatest
	}, waitTimeout, waitTick, "version restored")

	n = e.namespace(ns)
	n.Labels[names.LabelPodSecurityEnforce] = names.PodSecurityRestricted
	require.NoError(t, e.c.Update(e.ctx, n))
	require.Never(t, func() bool {
		return e.enforce(ns) != names.PodSecurityRestricted
	}, time.Second, waitTick, "a stricter level stays")
}

// TestEnvironmentNodeClassAnnotation: an environment's node class is
// stamped on its namespace as names.AnnotationNodeClass; it follows a
// change of the class and goes when the class is cleared. A class that
// does not exist is stamped all the same (the operator checks it at run
// start).
func TestEnvironmentNodeClassAnnotation(t *testing.T) {
	const ns = "cinelabs-dev"
	e := start(t)
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev", NodeClass: "spot"})
	e.bundle(ns)
	require.Eventually(t, func() bool {
		return e.nodeClass(ns) == "spot"
	}, waitTimeout, waitTick, "stamped")

	setClass := func(class string) {
		require.Eventually(t, func() bool {
			var p v1alpha1.Project
			if err := e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p); err != nil {
				return false
			}
			p.Spec.Environments[0].NodeClass = class
			return e.c.Update(e.ctx, &p) == nil
		}, waitTimeout, waitTick)
	}

	setClass("gpu-l4-spot")
	require.Eventually(t, func() bool {
		return e.nodeClass(ns) == "gpu-l4-spot"
	}, waitTimeout, waitTick, "follows")

	setClass("")
	require.Eventually(t, func() bool {
		var n corev1.Namespace
		if err := e.c.Get(context.Background(), client.ObjectKey{Name: ns}, &n); err != nil {
			return false
		}
		_, ok := n.Annotations[names.AnnotationNodeClass]
		return !ok
	}, waitTimeout, waitTick, "removed")
	n := e.namespace(ns)
	require.Equal(t, names.PodSecurityBaseline, n.Labels[names.LabelPodSecurityEnforce], "labels kept")
	require.True(t, owned(n, "cinelabs", "dev"), "owner labels kept")
}

// nodeClass is ns's node-class annotation; "?" if it cannot be read.
func (e *env) nodeClass(ns string) string {
	var n corev1.Namespace
	if err := e.c.Get(context.Background(), client.ObjectKey{Name: ns}, &n); err != nil {
		return "?"
	}
	return n.Annotations[names.AnnotationNodeClass]
}

// enforce is ns's Pod Security enforce label; "?" if it cannot be read.
// (No require: a condition of Never may still run as the test ends.)
func (e *env) enforce(ns string) string {
	var n corev1.Namespace
	if err := e.c.Get(context.Background(), client.ObjectKey{Name: ns}, &n); err != nil {
		return "?"
	}
	return n.Labels[names.LabelPodSecurityEnforce]
}

func ptr[T any](v T) *T { return &v }

// faulty is the controller's client with two faults to switch on: applies
// of the applier's RoleBinding fail (bindings), and patches that enrol a
// Namespace fail (enrol).
type faulty struct {
	client.Client
	bindings, enrol *atomic.Bool
}

func (f faulty) Apply(ctx context.Context, ac runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	if rb, ok := ac.(*rbacv1ac.RoleBindingApplyConfiguration); ok && f.bindings.Load() &&
		rb.RoleRef != nil && rb.RoleRef.Name != nil && *rb.RoleRef.Name == names.ApplierRole {
		return apierrors.NewServiceUnavailable("test: rolebindings refused")
	}
	return f.Client.Apply(ctx, ac, opts...)
}

func (f faulty) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if n, ok := obj.(*corev1.Namespace); ok && f.enrol.Load() && n.Labels[names.LabelEnvironment] == names.EnvironmentEnabled {
		return apierrors.NewServiceUnavailable("test: enrolment refused")
	}
	return f.Client.Patch(ctx, obj, patch, opts...)
}

// The enrolment label is the last thing the namespace gets: absent while a
// RoleBinding cannot be applied, and the environment Ready only once it is
// there. Removed, it comes back.
func TestEnrolmentLabelAfterBindings(t *testing.T) {
	var bindings, enrol atomic.Bool
	bindings.Store(true)
	enrol.Store(true)
	e := start(t, func(e *env) {
		e.wrap = func(c client.Client) client.Client { return faulty{Client: c, bindings: &bindings, enrol: &enrol} }
	})
	const ns = "cinelabs-dev"
	e.createProject("cinelabs", v1alpha1.Environment{Name: "dev"})

	// A RoleBinding refused: the namespace is made, owned and secure, not
	// enrolled.
	s := e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return strings.Contains(s.Message, "rolebinding")
	})
	require.Equal(t, v1alpha1.EnvironmentCreating, s.Phase)
	n := e.namespace(ns)
	require.Equal(t, "cinelabs", n.Labels[names.LabelOwnerProject])
	require.Equal(t, names.PodSecurityBaseline, n.Labels[names.LabelPodSecurityEnforce])
	require.NotContains(t, n.Labels, names.LabelEnvironment)

	// Every RoleBinding applied, the applier available, the enrolment
	// refused: still not enrolled, not Ready.
	bindings.Store(false)
	e.requireBindings(ns)
	e.markAvailable(ns)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return strings.Contains(s.Message, "enrol namespace")
	})
	require.Never(t, func() bool {
		var p v1alpha1.Project
		return e.c.Get(e.ctx, client.ObjectKey{Name: "cinelabs"}, &p) == nil && len(p.Status.Environments) == 1 &&
			p.Status.Environments[0].Phase == v1alpha1.EnvironmentReady
	}, time.Second, waitTick)
	require.NotContains(t, e.namespace(ns).Labels, names.LabelEnvironment)

	// Enrolled, then Ready.
	enrol.Store(false)
	e.environment("cinelabs", "dev", waitTimeout, func(s v1alpha1.EnvironmentStatus) bool {
		return s.Phase == v1alpha1.EnvironmentReady
	})
	require.Equal(t, names.EnvironmentEnabled, e.namespace(ns).Labels[names.LabelEnvironment])

	// Removed, the label comes back.
	n = e.namespace(ns)
	patch := client.MergeFrom(n.DeepCopy())
	delete(n.Labels, names.LabelEnvironment)
	require.NoError(t, e.c.Patch(e.ctx, n, patch))
	require.Eventually(t, func() bool {
		return e.namespace(ns).Labels[names.LabelEnvironment] == names.EnvironmentEnabled
	}, waitTimeout, waitTick)
}

// The applier is placed with the console's --applier-node-selector and
// --applier-toleration; without them its pod template has neither.
func TestApplierPlacement(t *testing.T) {
	r := &Reconciler{ApplierImage: testImage, SystemNamespace: testSystem}
	spec := r.applierDeployment("p", "e", "ns").Spec.Template.Spec
	require.Equal(t, names.SystemPriorityClass, *spec.PriorityClassName)
	require.Nil(t, spec.NodeSelector)
	require.Nil(t, spec.Tolerations)

	r.ApplierNodeSelector = map[string]string{"runnel.stream/system": "true"}
	r.ApplierTolerations = []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	}
	spec = r.applierDeployment("p", "e", "ns").Spec.Template.Spec
	require.Equal(t, map[string]string{"runnel.stream/system": "true"}, spec.NodeSelector)
	require.Len(t, spec.Tolerations, 2)
	require.Equal(t, "runnel.stream/system", *spec.Tolerations[0].Key)
	require.Equal(t, corev1.TolerationOpEqual, *spec.Tolerations[0].Operator)
	require.Equal(t, "true", *spec.Tolerations[0].Value)
	require.Equal(t, corev1.TaintEffectNoSchedule, *spec.Tolerations[0].Effect)
	require.Equal(t, "k", *spec.Tolerations[1].Key)
	require.Equal(t, corev1.TolerationOpExists, *spec.Tolerations[1].Operator)
	require.Nil(t, spec.Tolerations[1].Value)
	require.Equal(t, corev1.TaintEffectNoExecute, *spec.Tolerations[1].Effect)
}
