package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/notify"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/schedule"
	"runnel.stream/runnel/test/envtest"
	"runnel.stream/runnel/test/kind"
)

// operatorUser is the operator's service account as the API server
// authenticates it.
const operatorUser = "system:serviceaccount:" + names.SystemNamespace + ":" + names.OperatorName

// rbacKinds are the kinds of the rendered manifests an RBAC test creates.
var rbacKinds = []string{"Namespace", "ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Role", "RoleBinding"}

// rbacEnv is a test on an API server of its own that runs the RBAC objects
// rendered from deploy/base; the operator works as its service account.
type rbacEnv struct {
	*testEnv
	cfg *rest.Config  // the operator's identity
	op  client.Client // the operator's identity, uncached
	// projects is the running operator's, once startOperator ran;
	// afterProbe, if set before, is installed in it.
	projects   *Projects
	afterProbe func(namespace string)
	// pki is the running operator's certificate authority, once
	// startOperator ran, on the clock clock.
	pki   *PKI
	clock *pkiClock
	// probe, enrolWindow and enrolProbe, set before startOperator, are the
	// operator's Probe, EnrolWindow and EnrolProbe; zero probe means 200ms,
	// zero enrolWindow means none (the early window off).
	probe, enrolWindow, enrolProbe time.Duration
}

// newRBACEnv starts an API server, creates the RBAC objects of deploy/base
// and a namespace, labelled as a project or not, and, if role, applies
// deploy/project to it. No operator runs yet.
func newRBACEnv(t *testing.T, labelled, role bool) *rbacEnv {
	t.Helper()
	cfg, admin := envtest.StartAs(t, operatorUser,
		"system:serviceaccounts", "system:serviceaccounts:"+names.SystemNamespace)
	createRendered(t, admin, "base", "")
	e, _ := newTestEnvOn(t, admin, labelled)
	op, err := client.New(cfg, client.Options{Scheme: envtest.Scheme})
	require.NoError(t, err)
	r := &rbacEnv{testEnv: e, cfg: cfg, op: op}
	if role {
		r.applyProject()
	}
	return r
}

// createRendered creates the RBAC objects rendered from deploy/<dir>, in
// namespace ns if it is not empty.
func createRendered(t *testing.T, c client.Client, dir, ns string) {
	t.Helper()
	root, err := envtest.RepoRoot()
	require.NoError(t, err)
	objs, err := kind.Render(filepath.Join(root, "deploy", dir))
	require.NoError(t, err)
	n := 0
	for _, o := range objs {
		if !slices.Contains(rbacKinds, o.GetKind()) {
			continue
		}
		if ns != "" {
			o.SetNamespace(ns)
		}
		// As kubectl apply: what exists already is kept.
		require.NoError(t, client.IgnoreAlreadyExists(c.Create(context.Background(), o)), "%s %s", o.GetKind(), o.GetName())
		n++
	}
	require.Positive(t, n, "deploy/%s has no RBAC objects", dir)
}

// applyProject applies deploy/project to the test's namespace, as
// `kubectl apply -n <ns> -k deploy/project` does.
func (r *rbacEnv) applyProject() {
	r.t.Helper()
	createRendered(r.t, r.c, "project", r.ns)
}

// removeOperatorRole deletes the operator's RoleBinding of deploy/project
// (to the ClusterRole runnel-environment-operator) from namespace ns,
// keeping the label.
func (r *rbacEnv) removeOperatorRole(ns string) {
	r.t.Helper()
	meta := metav1.ObjectMeta{Name: names.OperatorName, Namespace: ns}
	require.NoError(r.t, r.c.Delete(context.Background(), &rbacv1.RoleBinding{ObjectMeta: meta}))
}

// startOperator runs the operator as its service account, with its cache
// as the command's: Namespaces carrying the project label, Runs and
// Pipelines of every namespace.
func (r *rbacEnv) startOperator() {
	r.t.Helper()
	skip := true
	mgr, err := ctrl.NewManager(r.cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{&corev1.Namespace{}: {
			Label: labels.SelectorFromSet(labels.Set{names.LabelEnvironment: names.EnvironmentEnabled}),
		}}},
		Controller: config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(r.t, err)
	probe, window := r.probe, r.enrolWindow
	if probe == 0 {
		probe = 200 * time.Millisecond
	}
	if window == 0 {
		window = -1
	}
	p := &Projects{Config: r.cfg, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(),
		Mapper: mgr.GetRESTMapper(), Denied: r.testEnv.cfg.DeniedNamespaces, Probe: probe,
		EnrolWindow: window, EnrolProbe: r.enrolProbe}
	p.afterProbe = r.afterProbe
	require.NoError(r.t, p.SetupWithManager(mgr))
	r.projects = p
	// The certificate authority as the command runs it: uncached, in the
	// system namespace of the rendered manifests.
	r.clock = newPKIClock()
	r.pki = &PKI{Client: r.op, Namespace: names.SystemNamespace, Projects: p, Options: testPKIOptions(r.clock),
		Interval: 100 * time.Millisecond}
	require.NoError(r.t, mgr.Add(r.pki))
	cfg := r.testEnv.cfg
	cfg.PKI = r.pki
	rec := &RunReconciler{Client: mgr.GetClient(), Cfg: cfg, Projects: p}
	require.NoError(r.t, rec.SetupWithManager(mgr, 4))
	ctx, cancel := context.WithCancel(r.ctx)
	runManager(r.t, mgr, ctx, cancel)
}

// startRun creates the Pipeline and a Run of it.
func (r *rbacEnv) startRun() *v1alpha1.Run {
	r.t.Helper()
	r.createPipeline(inlineSpec())
	return r.createRun(runName, "")
}

// waitMessage waits for the Run to stay Pending with a message containing
// part.
func (r *rbacEnv) waitMessage(part string) *v1alpha1.Run {
	r.t.Helper()
	return r.waitRun(runName, "Pending with "+part, func(run *v1alpha1.Run) bool {
		return run.Status.Phase == v1alpha1.RunPending && strings.Contains(run.Status.Message, part)
	})
}

func TestRunInEnrolledNamespaceStarts(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	r.startOperator()
	run := r.startRun()
	r.waitPhase(runName, v1alpha1.RunRunning)
	r.waitPods(run, 2)
}

func TestLabelWithoutRoleStaysPending(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, false)
	r.startOperator()
	run := r.startRun()
	got := r.waitMessage("no access")
	require.Equal(t, fmt.Sprintf("namespace %q is labelled but the operator has no access there: apply deploy/project"+consoleHint, r.ns),
		got.Status.Message)

	r.applyProject()
	r.waitPhase(runName, v1alpha1.RunRunning)
	r.waitPods(run, 2)
}

// A namespace labelled moments before its bindings exist, as an older
// console made it: within the early window the operator probes again after
// EnrolProbe, not Probe, and the Pending message says it is being enrolled.
func TestEarlyForbiddenProbesSoon(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, false)
	r.probe, r.enrolWindow, r.enrolProbe = time.Hour, time.Hour, 100*time.Millisecond
	r.startOperator()
	r.startRun()
	got := r.waitMessage("being enrolled")
	require.Equal(t, fmt.Sprintf("namespace %q is being enrolled: the operator is waiting for access (usually seconds)", r.ns),
		got.Status.Message)
	require.True(t, r.projects.Enrolling(r.ns))

	r.applyProject()
	r.waitPhase(runName, v1alpha1.RunRunning)
	require.False(t, r.projects.Enrolling(r.ns))
}

// Past the early window a Forbidden probe waits Probe as before, and the
// message says to apply deploy/project.
func TestLateForbiddenProbesAfterProbe(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, false)
	r.probe, r.enrolWindow, r.enrolProbe = time.Hour, -1, 100*time.Millisecond
	r.startOperator()
	r.startRun()
	r.waitMessage("no access")
	require.False(t, r.projects.Enrolling(r.ns))

	r.applyProject()
	// Get, not getRun: a check still running when Never returns must not
	// fail the test.
	require.Never(t, func() bool {
		var run v1alpha1.Run
		return r.c.Get(context.Background(), r.key(runName), &run) == nil && run.Status.Phase != v1alpha1.RunPending
	}, 2*time.Second, waitTick)
}

// The window ends while the namespace still has no access: its Runs are
// told, and their message turns to the apply-deploy/project text.
func TestEarlyWindowEndsWithoutAccess(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, false)
	r.probe, r.enrolWindow, r.enrolProbe = 200*time.Millisecond, 4*time.Second, 100*time.Millisecond
	r.startOperator()
	r.startRun()
	r.waitMessage("being enrolled")
	got := r.waitMessage("no access")
	require.Equal(t, fmt.Sprintf("namespace %q is labelled but the operator has no access there: apply deploy/project"+consoleHint, r.ns),
		got.Status.Message)
}

func TestRoleWithoutLabelStaysPending(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, false, true)
	r.startOperator()
	run := r.startRun()
	got := r.waitMessage("not enrolled")
	require.Equal(t, fmt.Sprintf("namespace %q is not enrolled: label it %s=%s and apply deploy/project"+consoleHint,
		r.ns, names.LabelEnvironment, names.EnvironmentEnabled), got.Status.Message)

	setLabel(t, r.c, r.ns, true)
	r.waitPhase(runName, v1alpha1.RunRunning)
	r.waitPods(run, 2)
}

func TestOperatorRights(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	ctx := r.ctx
	forbidden := func(err error, what string) {
		t.Helper()
		require.True(t, apierrors.IsForbidden(err), "%s: want Forbidden, got %v", what, err)
	}

	var secret corev1.Secret
	forbidden(r.op.Get(ctx, r.key("pull"), &secret), "get secrets in the enrolled namespace")
	var pods corev1.PodList
	forbidden(r.op.List(ctx, &pods), "list pods in all namespaces")
	var cm corev1.ConfigMap
	forbidden(r.op.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "x"}, &cm), "get configmaps in kube-system")
	other := unlabelledNamespace(t, r.c)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: other},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox:1.36"}}},
	}
	forbidden(r.op.Create(ctx, pod), "create pods in an unlabelled namespace")

	// What the project grants does work.
	require.NoError(t, r.op.List(ctx, &pods, client.InNamespace(r.ns)))
	// The Events of a waiting pod, as core/v1 only and nowhere else.
	require.NoError(t, r.op.List(ctx, &corev1.EventList{}, client.InNamespace(r.ns), client.MatchingFields{"involvedObject.uid": "u"}))
	forbidden(r.op.List(ctx, &eventsv1.EventList{}, client.InNamespace(r.ns)), "list events.k8s.io events")
	forbidden(r.op.List(ctx, &corev1.EventList{}, client.InNamespace(other)), "list events in an unlabelled namespace")

	// The dispatcher's work on a queue: its finalizer on the Queue, a Run
	// owned by it with the finalizer, which it removes, and the Run's
	// delete; no Run in a namespace that is not a project.
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: r.ns}}
	require.NoError(t, r.c.Create(ctx, q))
	require.NoError(t, r.op.Get(ctx, client.ObjectKeyFromObject(q), q))
	q.Finalizers = []string{names.QueueFinalizer}
	require.NoError(t, r.op.Update(ctx, q))
	require.NoError(t, r.op.Status().Update(ctx, q))
	qrun := queueRun(q, queue.Attempt{ID: queue.RandomID(), Life: queue.RandomLife(), Attempt: 1, Try: 1, Params: []byte(`{}`)})
	require.NoError(t, r.op.Create(ctx, qrun))
	qrun.Finalizers = nil
	require.NoError(t, r.op.Update(ctx, qrun))
	require.NoError(t, r.op.Delete(ctx, qrun))
	stray := queueRun(q, queue.Attempt{ID: queue.RandomID(), Life: queue.RandomLife(), Attempt: 1, Try: 1})
	stray.Namespace, stray.OwnerReferences, stray.Finalizers = other, nil, nil
	forbidden(r.op.Create(ctx, stray), "create runs in an unlabelled namespace")

	// Leader election works with the verbs controller-runtime's lease lock
	// uses on its own Lease: create, get, update.
	own := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: names.OperatorLeaderLease, Namespace: names.SystemNamespace}}
	require.NoError(t, r.op.Create(ctx, own))
	require.NoError(t, r.op.Get(ctx, client.ObjectKeyFromObject(own), own))
	own.Spec.HolderIdentity = ptr("operator-0")
	require.NoError(t, r.op.Update(ctx, own))

	// A coordinator's membership Lease is out of reach: neither read nor
	// overwritten.
	member := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: names.CoordinatorPodPrefix + "abc",
		Namespace: names.SystemNamespace, Labels: map[string]string{names.LabelMember: "true"}}}
	require.NoError(t, r.c.Create(ctx, member))
	forbidden(r.op.Get(ctx, client.ObjectKeyFromObject(member), &coordinationv1.Lease{}), "get a coordinator's Lease")
	stolen := member.DeepCopy()
	stolen.Spec.HolderIdentity = ptr("operator-0")
	forbidden(r.op.Update(ctx, stolen), "update a coordinator's Lease")
	var leases coordinationv1.LeaseList
	forbidden(r.op.List(ctx, &leases, client.InNamespace(names.SystemNamespace)), "list Leases")
}

// TestOperatorScheduleRights: under the rendered roles the Schedule
// controller, as the operator, reads a Schedule, writes its status, creates
// its Run and emits an Event about it; it may not update or delete the
// Schedule itself, nor create a Schedule's Run outside a project.
func TestOperatorScheduleRights(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	ctx := r.ctx
	r.createPipeline(inlineSpec())
	s := &v1alpha1.Schedule{ObjectMeta: metav1.ObjectMeta{Name: "nightly", Namespace: r.ns},
		Spec: v1alpha1.ScheduleSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}, Cron: "* * * * *"}}
	require.NoError(t, r.c.Create(ctx, s))
	clock := &scheduleClock{t: s.CreationTimestamp.Add(time.Minute).Truncate(time.Minute)}
	m := clock.Now()
	events := &fakeEvents{}
	sr := &ScheduleReconciler{Client: r.op, Now: clock.Now, Recorder: events}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(s)}
	require.Eventually(t, func() bool {
		_, err := sr.Reconcile(ctx, req)
		require.True(t, err == nil || apierrors.IsConflict(err), "%v", err)
		var got v1alpha1.Schedule
		require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
		return got.Status.LastScheduleTime != nil && got.Status.LastScheduleTime.Time.Equal(m)
	}, waitTimeout, waitTick)
	var run v1alpha1.Run
	require.NoError(t, r.op.Get(ctx, r.key(schedule.RunName(s.Name, m)), &run))
	require.Contains(t, events.List(), "Normal Fired started run "+run.Name)

	var list v1alpha1.ScheduleList
	require.NoError(t, r.op.List(ctx, &list))
	ev := &eventsv1.Event{ObjectMeta: metav1.ObjectMeta{GenerateName: "nightly-", Namespace: r.ns},
		EventTime: metav1.NewMicroTime(time.Now()), Type: corev1.EventTypeNormal, Reason: eventScheduleFired,
		Action: scheduleEventAction, ReportingController: names.OperatorName, ReportingInstance: names.OperatorName,
		Regarding: corev1.ObjectReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Schedule",
			Namespace: s.Namespace, Name: s.Name, UID: s.UID}, Note: "started run " + run.Name}
	require.NoError(t, r.op.Create(ctx, ev))

	var got v1alpha1.Schedule
	require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
	got.Labels = map[string]string{"x": "y"}
	require.True(t, apierrors.IsForbidden(r.op.Update(ctx, &got)), "update of a Schedule is not granted")
	require.True(t, apierrors.IsForbidden(r.op.Delete(ctx, &got)), "delete of a Schedule is not granted")
	other := unlabelledNamespace(t, r.c)
	stray := scheduleRun(&got, m.Add(time.Minute))
	stray.Namespace = other
	require.True(t, apierrors.IsForbidden(r.op.Create(ctx, stray)), "create runs in an unlabelled namespace")
}

// TestOperatorNotifierRights: under the rendered roles, with
// runnel-pull-secret-reader bound in the namespace as the console binds
// it, the Notifier controller, as the operator, reads the Notifier's
// Secret and its namespace's owner labels, sends a test delivery whose
// payload names the project and environment, writes the Notifier's status
// and emits an Event about it; without that binding its Ready is NoAccess.
func TestOperatorNotifierRights(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	ctx := r.ctx
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: names.ConsoleBinding(names.PullSecretReaderRole), Namespace: r.ns},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: names.PullSecretReaderRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: names.OperatorName, Namespace: names.SystemNamespace}},
	}
	require.NoError(t, r.c.Create(ctx, binding))
	var ns corev1.Namespace
	require.NoError(t, r.c.Get(ctx, types.NamespacedName{Name: r.ns}, &ns))
	ns.Labels[names.LabelOwnerProject], ns.Labels[names.LabelOwnerEnvironment] = "shop", "prod"
	require.NoError(t, r.c.Update(ctx, &ns))
	recv := newReceiver(t)
	require.NoError(t, r.c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "hook", Namespace: r.ns, Labels: map[string]string{names.LabelManagedBy: names.ConsoleName}},
		StringData: map[string]string{"url": recv.url()}}))
	n := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Name: "alerts", Namespace: r.ns},
		Spec: v1alpha1.NotifierSpec{Format: v1alpha1.NotifierFormatJSON, SecretRef: v1alpha1.NotifierSecretRef{Name: "hook"}}}
	require.NoError(t, r.c.Create(ctx, n))
	events := &fakeEvents{}
	// The receiver is plain http on loopback: the test-only rules.
	nr := &NotifierReconciler{Client: r.op, Now: time.Now, Recorder: events, AllowAny: true,
		Notify: notify.NewClient(notify.Options{AllowAnyAddress: true})}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(n)}
	waitReason := func(reason string) {
		t.Helper()
		require.Eventually(t, func() bool {
			_, err := nr.Reconcile(ctx, req)
			require.NoError(t, err)
			var got v1alpha1.Notifier
			require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
			c := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.ConditionReady)
			return c != nil && c.Reason == reason
		}, waitTimeout, waitTick, "want Ready reason %s", reason)
	}
	waitReason(reasonNotifierReady)

	// A test delivery, as the console asks for it.
	patch := []byte(`{"metadata":{"annotations":{"` + names.AnnotationTestDelivery + `":"1-aa"}}}`)
	require.NoError(t, r.c.Patch(ctx, n.DeepCopy(), client.RawPatch(types.MergePatchType, patch)))
	require.Eventually(t, func() bool {
		_, err := nr.Reconcile(ctx, req)
		require.NoError(t, err)
		var got v1alpha1.Notifier
		require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
		return got.Status.LastTest != nil && got.Status.LastTest.Token == "1-aa"
	}, waitTimeout, waitTick)
	reqs := recv.requests()
	require.Len(t, reqs, 1)
	var body map[string]any
	require.NoError(t, json.Unmarshal(reqs[0].body, &body))
	require.Equal(t, "shop", body["project"])
	require.Equal(t, "prod", body["environment"])
	require.Len(t, events.List(), 1)
	require.True(t, strings.HasPrefix(events.List()[0], "Normal "+eventTestDelivered+" "), events.List())

	var list v1alpha1.NotifierList
	require.NoError(t, r.op.List(ctx, &list, client.InNamespace(r.ns)))
	ev := &eventsv1.Event{ObjectMeta: metav1.ObjectMeta{GenerateName: "alerts-", Namespace: r.ns},
		EventTime: metav1.NewMicroTime(time.Now()), Type: corev1.EventTypeNormal, Reason: eventTestDelivered,
		Action: notifyEventAction, ReportingController: names.OperatorName, ReportingInstance: names.OperatorName,
		Regarding: corev1.ObjectReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Notifier",
			Namespace: n.Namespace, Name: n.Name, UID: n.UID}, Note: "test delivered"}
	require.NoError(t, r.op.Create(ctx, ev))
	var got v1alpha1.Notifier
	require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
	got.Labels = map[string]string{"x": "y"}
	require.True(t, apierrors.IsForbidden(r.op.Update(ctx, &got)), "update of a Notifier is not granted")

	require.NoError(t, r.c.Delete(ctx, binding))
	waitReason(reasonNoAccess)
	var c *metav1.Condition
	require.NoError(t, r.op.Get(ctx, req.NamespacedName, &got))
	c = meta.FindStatusCondition(got.Status.Conditions, v1alpha1.ConditionReady)
	require.Equal(t, "the operator may not read Secrets here (runnel-pull-secret-reader is not bound)"+testOnlySuffix, c.Message)
}

// The rendered RBAC lets the certificate authority write its Secrets and
// the bundle ConfigMap in the system namespace and the bundle in an
// enrolled namespace, create and update alike; Secrets of a project stay
// out of reach.
func TestPKIRights(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	r.startOperator()
	bundleIn := func(ns string) []byte {
		var cm corev1.ConfigMap
		if err := r.c.Get(r.ctx, types.NamespacedName{Namespace: ns, Name: names.CABundleConfigMap}, &cm); err != nil {
			return nil
		}
		return []byte(cm.Data[names.CABundleKey])
	}
	countCerts := func(b []byte) int { return strings.Count(string(b), "BEGIN CERTIFICATE") }
	require.Eventually(t, func() bool {
		return countCerts(bundleIn(names.SystemNamespace)) == 1 && countCerts(bundleIn(r.ns)) == 1
	}, waitTimeout, waitTick, "bundles created")
	for _, name := range []string{names.CASecret, names.CoordinatorTLSSecret} {
		var s corev1.Secret
		require.NoError(t, r.op.Get(r.ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: name}, &s), name)
	}

	// Rotation updates both Secrets and every bundle.
	r.clock.advance(testCAValidity/2 + time.Minute)
	require.Eventually(t, func() bool {
		return countCerts(bundleIn(names.SystemNamespace)) == 2 && countCerts(bundleIn(r.ns)) == 2
	}, waitTimeout, waitTick, "bundles updated")
	require.Eventually(t, func() bool {
		var s corev1.Secret
		return r.op.Get(r.ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: names.CASecret}, &s) == nil &&
			len(s.Data[names.CANextCertKey]) > 0
	}, waitTimeout, waitTick, "CA Secret updated")

	// Its own objects, by name: get and update work. The running PKI
	// controller may write the same object between our get and update; a
	// conflict is not a refusal, so the pair is retried on conflict (a
	// Forbidden answer still fails at once).
	sys := func(name string) types.NamespacedName {
		return types.NamespacedName{Namespace: names.SystemNamespace, Name: name}
	}
	for _, name := range []string{names.CASecret, names.CoordinatorTLSSecret} {
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var s corev1.Secret
			if err := r.op.Get(r.ctx, sys(name), &s); err != nil {
				return err
			}
			return r.op.Update(r.ctx, &s)
		}), name)
	}
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var own corev1.ConfigMap
		if err := r.op.Get(r.ctx, sys(names.CABundleConfigMap), &own); err != nil {
			return err
		}
		return r.op.Update(r.ctx, &own)
	}))

	// The object store's credentials and settings, in the same namespace,
	// are out of reach: neither read nor overwritten.
	const storage = "runnel-storage"
	storageSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: storage, Namespace: names.SystemNamespace},
		Data: map[string][]byte{"secretAccessKey": []byte("s3cret")}}
	storageCM := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: storage, Namespace: names.SystemNamespace},
		Data: map[string]string{"endpoint": "http://minio:9000"}}
	require.NoError(t, r.c.Create(r.ctx, storageSecret))
	require.NoError(t, r.c.Create(r.ctx, storageCM))
	forbidden := func(err error, what string) {
		t.Helper()
		require.True(t, apierrors.IsForbidden(err), "%s: want Forbidden, got %v", what, err)
	}
	forbidden(r.op.Get(r.ctx, sys(storage), &corev1.Secret{}), "get Secret runnel-storage")
	forbidden(r.op.Get(r.ctx, sys(storage), &corev1.ConfigMap{}), "get ConfigMap runnel-storage")
	s2 := storageSecret.DeepCopy()
	s2.Data = map[string][]byte{"secretAccessKey": []byte("replaced")}
	forbidden(r.op.Update(r.ctx, s2), "update Secret runnel-storage")
	cm2 := storageCM.DeepCopy()
	cm2.Data = map[string]string{"endpoint": "http://evil:9000"}
	forbidden(r.op.Update(r.ctx, cm2), "update ConfigMap runnel-storage")

	var secret corev1.Secret
	err := r.op.Get(r.ctx, r.key("pull"), &secret)
	require.True(t, apierrors.IsForbidden(err), "get secrets in the enrolled namespace: want Forbidden, got %v", err)
	var secrets corev1.SecretList
	err = r.op.List(r.ctx, &secrets, client.InNamespace(names.SystemNamespace))
	require.True(t, apierrors.IsForbidden(err), "list secrets in the system namespace: want Forbidden, got %v", err)
}

func TestUnenrolledRunningRunIsLeftAlone(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	r.startOperator()
	run := r.startRun()
	r.waitPhase(runName, v1alpha1.RunRunning)
	before := r.waitPods(run, 2)

	setLabel(t, r.c, r.ns, false)
	want := fmt.Sprintf("namespace %q is no longer enrolled; node pods are not supervised", r.ns)
	got := r.waitRun(runName, "the unsupervised message", func(run *v1alpha1.Run) bool {
		return run.Status.Message == want
	})
	require.Equal(t, v1alpha1.RunRunning, got.Status.Phase)

	// Pods are untouched: the same ones, none deleted, none added.
	time.Sleep(500 * time.Millisecond)
	after := r.pods(run)
	require.Len(t, after, len(before))
	uids := map[types.UID]bool{}
	for _, p := range before {
		uids[p.UID] = true
	}
	for _, p := range after {
		require.True(t, uids[p.UID], "pod %s is new", p.Name)
		require.Nil(t, p.DeletionTimestamp, "pod %s", p.Name)
	}
	require.Equal(t, want, r.getRun(runName).Status.Message)
}

func TestRoleRemovedAfterEnrolment(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	r.startOperator()
	run := r.startRun()
	r.waitPhase(runName, v1alpha1.RunRunning)
	before := r.waitPods(run, 2)

	// The open watch of the pod cache outlives the Role; the refused
	// request of a new Run (its ConfigMap) is what takes the enrolment away.
	r.removeOperatorRole(r.ns)
	spec := inlineSpec()
	spec.Nodes[0].Config = jsonValue(`{"greeting":"hello"}`)
	p2 := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: r.ns}, Spec: spec}
	require.NoError(t, r.c.Create(r.ctx, p2))
	r.createRun("r2", "", func(run *v1alpha1.Run) { run.Spec.PipelineRef.Name = p2.Name })

	require.Eventually(t, func() bool { return r.projects.State(r.ns) == ProjectNoAccess }, 5*time.Second, waitTick,
		"state %d", r.projects.State(r.ns))
	got := r.waitRun("r2", "Pending with no access", func(run *v1alpha1.Run) bool {
		return run.Status.Phase == v1alpha1.RunPending && strings.Contains(run.Status.Message, "no access")
	})
	require.Equal(t, fmt.Sprintf("namespace %q is labelled but the operator has no access there: apply deploy/project"+consoleHint, r.ns),
		got.Status.Message)
	want := fmt.Sprintf("namespace %q is no longer enrolled; node pods are not supervised", r.ns)
	running := r.waitRun(runName, "the unsupervised message", func(run *v1alpha1.Run) bool { return run.Status.Message == want })
	require.Equal(t, v1alpha1.RunRunning, running.Status.Phase)
	after := r.pods(run)
	require.Len(t, after, len(before))
	uids := map[types.UID]bool{}
	for _, p := range before {
		uids[p.UID] = true
	}
	for _, p := range after {
		require.True(t, uids[p.UID], "pod %s is new", p.Name)
		require.Nil(t, p.DeletionTimestamp, "pod %s", p.Name)
	}

	r.applyProject()
	r.waitPhase("r2", v1alpha1.RunRunning)
	r.waitRun(runName, "supervised again", func(run *v1alpha1.Run) bool { return run.Status.Message == "" })
}

// A pull secret the operator may not read fails the run as before; it says
// nothing about the enrolment.
func TestForbiddenSecretDoesNotUnenrol(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	r.startOperator()
	require.Eventually(t, func() bool { return r.projects.State(r.ns) == ProjectReady }, waitTimeout, waitTick)
	spec := inlineSpec()
	spec.Nodes[0].Command = nil // its image is looked up, with its pull secret
	spec.Nodes[0].ImagePullSecrets = []corev1.LocalObjectReference{{Name: "pull"}}
	r.createPipeline(spec)
	r.createRun(runName, "")
	got := r.waitPhase(runName, v1alpha1.RunFailed)
	require.Contains(t, got.Status.Message, "the operator has no access to secrets")
	require.Equal(t, ProjectReady, r.projects.State(r.ns))
}

// The Role goes between the access probe and the first sync of the
// namespace's cache: the cache never syncs, and the namespace must not stay
// Syncing for ever.
func TestRoleRemovedBeforeFirstSync(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true)
	removed := make(chan struct{})
	r.afterProbe = func(ns string) {
		select {
		case <-removed:
		default:
			r.removeOperatorRole(ns)
			close(removed)
		}
	}
	r.startOperator()
	r.startRun()
	got := r.waitMessage("no access")
	require.Equal(t, fmt.Sprintf("namespace %q is labelled but the operator has no access there: apply deploy/project"+consoleHint, r.ns),
		got.Status.Message)
	require.Equal(t, ProjectNoAccess, r.projects.State(r.ns))

	r.applyProject()
	r.waitPhase(runName, v1alpha1.RunRunning)
}

// One namespace labelled without the Role leaves the others alone.
func TestHalfEnrolledNamespaceDoesNotAffectOthers(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, true) // A: enrolled
	half := r.labelledNamespace()  // B: labelled, no Role
	r.startOperator()

	r.createPipeline(inlineSpec())
	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: pipelineName, Namespace: half}, Spec: inlineSpec()}
	require.NoError(t, r.c.Create(r.ctx, p))
	b := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: half},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: pipelineName}}}
	require.NoError(t, r.c.Create(r.ctx, b))
	a := r.createRun(runName, "")

	r.waitPhase(runName, v1alpha1.RunRunning)
	r.waitPods(a, 2)
	require.Eventually(t, func() bool {
		var got v1alpha1.Run
		return r.c.Get(r.ctx, client.ObjectKeyFromObject(b), &got) == nil &&
			got.Status.Phase == v1alpha1.RunPending && strings.Contains(got.Status.Message, "no access")
	}, waitTimeout, waitTick)
	require.Equal(t, ProjectNoAccess, r.projects.State(half))
	require.Equal(t, []string{r.ns}, r.projects.Ready())
}

// labelledNamespace creates another namespace with the project label and no
// Role.
func (r *rbacEnv) labelledNamespace() string {
	r.t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-",
		Labels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}}}
	require.NoError(r.t, r.c.Create(r.ctx, ns))
	return ns.Name
}

// A hand-made Role that allows listing pods but not watching them: the
// probe succeeds, the cache's watch is refused, the enrolment is revoked,
// and the probe succeeds again. That cycle must wait the probe interval
// between turns, never spin.
func TestListWithoutWatchDoesNotSpin(t *testing.T) {
	t.Parallel()
	r := newRBACEnv(t, true, false)
	meta := metav1.ObjectMeta{Name: "hand-made", Namespace: r.ns}
	require.NoError(t, r.c.Create(r.ctx, &rbacv1.Role{ObjectMeta: meta, Rules: []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get", "list"},
	}}}))
	require.NoError(t, r.c.Create(r.ctx, &rbacv1.RoleBinding{ObjectMeta: meta,
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: meta.Name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: names.OperatorName, Namespace: names.SystemNamespace}},
	}))
	var mu sync.Mutex
	var probes []time.Time
	r.afterProbe = func(string) {
		mu.Lock()
		defer mu.Unlock()
		probes = append(probes, time.Now())
	}
	r.startOperator()
	probe := r.projects.Probe

	time.Sleep(15 * probe)
	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, len(probes), 2, "the cycle runs")
	require.LessOrEqual(t, len(probes), 16, "at most one cycle per probe interval")
	for i := 1; i < len(probes); i++ {
		require.GreaterOrEqual(t, probes[i].Sub(probes[i-1]), probe*9/10, "cycle %d came early", i)
	}
}
