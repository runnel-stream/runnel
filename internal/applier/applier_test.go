package applier

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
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
	testNamespace = "cinelabs-dev"
	waitTimeout   = 10 * time.Second
	waitTick      = 50 * time.Millisecond
)

// env is one test's API server, with the namespace testNamespace and an
// applier for it running in a manager.
type env struct {
	t   *testing.T
	ctx context.Context
	c   client.Client // uncached, straight to the API server
}

// start starts an API server of the test's own (namespaces cannot be
// deleted in envtest, and every test uses testNamespace), creates
// testNamespace and runs the applier for it until the test ends.
// before, if given, runs after the namespace is made and before the
// applier starts.
func start(t *testing.T, before ...func(*env)) *env {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	e := &env{t: t, ctx: ctx, c: c}
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testNamespace}}))
	for _, b := range before {
		b(e)
	}

	skip := true // the tests run in parallel, each with its own manager
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{testNamespace: {}}},
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	require.NoError(t, Setup(mgr, testNamespace))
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

func pipeline(name string, image string) map[string]any {
	return map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"nodes": []any{map[string]any{"id": "fetch", "image": image}}},
	}
}

func queue(name string) map[string]any {
	return map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Queue",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"maxConcurrent": 2},
	}
}

func schedule(name string) map[string]any {
	return map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Schedule",
		"metadata": map[string]any{"name": name},
		"spec": map[string]any{"pipelineRef": map[string]any{"name": "p1"}, "cron": "0 9 * * 1-5",
			"timeZone": "Europe/Berlin"},
	}
}

func notifier(name string) map[string]any {
	return map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Notifier",
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"format": "json", "secretRef": map[string]any{"name": "hook"}},
	}
}

// setBundle creates or replaces the spec of the Bundle with revision and
// objects.
func (e *env) setBundle(revision int64, objects ...map[string]any) {
	e.t.Helper()
	raw := make([]runtime.RawExtension, len(objects))
	for i, o := range objects {
		b, err := json.Marshal(o)
		require.NoError(e.t, err)
		raw[i] = runtime.RawExtension{Raw: b}
	}
	var b v1alpha1.Bundle
	err := e.c.Get(e.ctx, client.ObjectKey{Namespace: testNamespace, Name: names.BundleName}, &b)
	if apierrors.IsNotFound(err) {
		b = v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: names.BundleName},
			Spec: v1alpha1.BundleSpec{Revision: revision, Objects: raw}}
		require.NoError(e.t, e.c.Create(e.ctx, &b))
		return
	}
	require.NoError(e.t, err)
	b.Spec = v1alpha1.BundleSpec{Revision: revision, Objects: raw}
	require.NoError(e.t, e.c.Update(e.ctx, &b))
}

// waitStatus waits for the Bundle's status to report revision and returns
// the Bundle.
func (e *env) waitStatus(revision int64) *v1alpha1.Bundle {
	e.t.Helper()
	var b v1alpha1.Bundle
	require.Eventually(e.t, func() bool {
		return e.c.Get(e.ctx, client.ObjectKey{Namespace: testNamespace, Name: names.BundleName}, &b) == nil &&
			b.Status.AppliedRevision == revision &&
			meta.FindStatusCondition(b.Status.Conditions, ConditionApplied) != nil
	}, waitTimeout, waitTick, "status of revision %d; last: %+v", revision, b.Status)
	return &b
}

func objectStatus(t *testing.T, b *v1alpha1.Bundle, kind, name string) v1alpha1.BundleObjectStatus {
	t.Helper()
	for _, o := range b.Status.Objects {
		if o.Kind == kind && o.Name == name {
			return o
		}
	}
	t.Fatalf("no status of %s %s in %+v", kind, name, b.Status.Objects)
	return v1alpha1.BundleObjectStatus{}
}

func key(name string) client.ObjectKey { return client.ObjectKey{Namespace: testNamespace, Name: name} }

func managedBy(obj client.Object, manager string) bool {
	for _, f := range obj.GetManagedFields() {
		if f.Manager == manager && f.Operation == metav1.ManagedFieldsOperationApply {
			return true
		}
	}
	return false
}

func TestBundleAppliesObjects(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"), queue("q1"))
	b := e.waitStatus(1)

	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &p))
	require.Equal(t, names.BundleName, p.Labels[names.LabelBundle])
	require.True(t, managedBy(&p, names.ApplierManager), "%+v", p.ManagedFields)
	require.Equal(t, "example.com/fetch:1", p.Spec.Nodes[0].Image)
	var q v1alpha1.Queue
	require.NoError(t, e.c.Get(e.ctx, key("q1"), &q))
	require.Equal(t, names.BundleName, q.Labels[names.LabelBundle])
	require.True(t, managedBy(&q, names.ApplierManager), "%+v", q.ManagedFields)

	require.Equal(t, int64(1), b.Status.AppliedRevision)
	require.Len(t, b.Status.Objects, 2)
	require.True(t, objectStatus(t, b, "Pipeline", "p1").Applied)
	require.True(t, objectStatus(t, b, "Queue", "q1").Applied)
	cond := meta.FindStatusCondition(b.Status.Conditions, ConditionApplied)
	require.Equal(t, metav1.ConditionTrue, cond.Status)
	require.Equal(t, ReasonAllApplied, cond.Reason)

	// Settled, the applier writes nothing more: no pass loops on its own
	// writes.
	time.Sleep(time.Second)
	var again v1alpha1.Bundle
	require.NoError(t, e.c.Get(e.ctx, key(names.BundleName), &again))
	require.Equal(t, b.ResourceVersion, again.ResourceVersion, "the Bundle is not written again")
	var pAgain v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &pAgain))
	require.Equal(t, p.ResourceVersion, pAgain.ResourceVersion, "p1 is not written again")
}

func TestBundleUpdatesAndPrunes(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"), queue("q1"))
	e.waitStatus(1)
	e.setBundle(2, pipeline("p1", "example.com/fetch:2"))
	b := e.waitStatus(2)

	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, key("q1"), &v1alpha1.Queue{}))
	}, waitTimeout, waitTick, "q1 is pruned")
	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &p))
	require.Equal(t, "example.com/fetch:2", p.Spec.Nodes[0].Image)
	require.Equal(t, int64(2), b.Status.AppliedRevision)
	require.Len(t, b.Status.Objects, 1)
	require.Equal(t, metav1.ConditionTrue, meta.FindStatusCondition(b.Status.Conditions, ConditionApplied).Status)
}

// A Schedule is a kind of the Bundle: applied with the bundle label,
// pruned once the Bundle no longer holds it.
func TestBundleAppliesSchedule(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"), schedule("nightly"))
	b := e.waitStatus(1)
	require.True(t, objectStatus(t, b, "Schedule", "nightly").Applied)
	var s v1alpha1.Schedule
	require.NoError(t, e.c.Get(e.ctx, key("nightly"), &s))
	require.Equal(t, names.BundleName, s.Labels[names.LabelBundle])
	require.True(t, managedBy(&s, names.ApplierManager), "%+v", s.ManagedFields)
	require.Equal(t, "0 9 * * 1-5", s.Spec.Cron)
	require.Equal(t, "Europe/Berlin", s.Spec.TimeZone)

	e.setBundle(2, pipeline("p1", "example.com/fetch:1"))
	e.waitStatus(2)
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, key("nightly"), &v1alpha1.Schedule{}))
	}, waitTimeout, waitTick, "nightly is pruned")
}

// A Notifier is a kind of the Bundle: applied with the bundle label,
// pruned once the Bundle no longer holds it.
func TestBundleAppliesNotifier(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"), notifier("ops"))
	b := e.waitStatus(1)
	require.True(t, objectStatus(t, b, "Notifier", "ops").Applied)
	var n v1alpha1.Notifier
	require.NoError(t, e.c.Get(e.ctx, key("ops"), &n))
	require.Equal(t, names.BundleName, n.Labels[names.LabelBundle])
	require.True(t, managedBy(&n, names.ApplierManager), "%+v", n.ManagedFields)
	require.Equal(t, v1alpha1.NotifierFormatJSON, n.Spec.Format)
	require.Equal(t, "hook", n.Spec.SecretRef.Name)

	e.setBundle(2, pipeline("p1", "example.com/fetch:1"))
	e.waitStatus(2)
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(e.c.Get(e.ctx, key("ops"), &v1alpha1.Notifier{}))
	}, waitTimeout, waitTick, "ops is pruned")
}

// Defence in depth for a Bundle written around the console: a Notifier
// holding a URL anywhere is refused (its message never quotes it), and the
// test-delivery annotation, which only the console's send test sets, is
// never applied.
func TestBundleNotifierURLAndTestMark(t *testing.T) {
	e := start(t)
	withURL := notifier("leaky")
	withURL["metadata"] = map[string]any{"name": "leaky",
		"annotations": map[string]any{"description": "posts to https://hooks.slack.com/services/T/B/x"}}
	marked := notifier("ops")
	marked["metadata"] = map[string]any{"name": "ops",
		"annotations": map[string]any{names.AnnotationTestDelivery: "1-abc", "note": "kept"}}
	e.setBundle(1, withURL, marked)
	b := e.waitStatus(1)
	st := objectStatus(t, b, "Notifier", "leaky")
	require.False(t, st.Applied)
	require.Equal(t, `metadata.annotations.description: a webhook URL goes in a Secret set in the console, never in the Bundle`, st.Message)
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, key("leaky"), &v1alpha1.Notifier{})), "not applied")

	require.True(t, objectStatus(t, b, "Notifier", "ops").Applied)
	var n v1alpha1.Notifier
	require.NoError(t, e.c.Get(e.ctx, key("ops"), &n))
	require.Equal(t, "kept", n.Annotations["note"])
	require.NotContains(t, n.Annotations, names.AnnotationTestDelivery, "the mark is dropped")
}

// Review Focus 2: a forbidden object is reported and not applied; the
// others still apply.
func TestBundleRejectsForeignObjects(t *testing.T) {
	e := start(t, func(e *env) {
		require.NoError(e.t, e.c.Create(e.ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "other"}}))
	})
	secret := map[string]any{"apiVersion": "v1", "kind": "Secret", "metadata": map[string]any{"name": "s"},
		"stringData": map[string]any{"k": "v"}}
	rb := map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
		"metadata": map[string]any{"name": "rb"},
		"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "admin"},
		"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "default", "namespace": testNamespace}}}
	p2 := pipeline("p2", "example.com/fetch:1")
	p2["metadata"].(map[string]any)["namespace"] = "other"
	e.setBundle(1, secret, rb, p2, pipeline("p3", "example.com/fetch:1"))
	b := e.waitStatus(1)

	require.True(t, objectStatus(t, b, "Pipeline", "p3").Applied)
	require.NoError(t, e.c.Get(e.ctx, key("p3"), &v1alpha1.Pipeline{}))
	s := objectStatus(t, b, "Secret", "s")
	require.False(t, s.Applied)
	require.Contains(t, s.Message, "kind Secret is not allowed")
	r := objectStatus(t, b, "RoleBinding", "rb")
	require.False(t, r.Applied)
	require.Contains(t, r.Message, "kind RoleBinding is not allowed")
	p := objectStatus(t, b, "Pipeline", "p2")
	require.False(t, p.Applied)
	require.Contains(t, p.Message, "metadata.namespace other")
	require.Contains(t, p.Message, testNamespace)

	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, key("s"), &corev1.Secret{})))
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, key("rb"), &rbacv1.RoleBinding{})))
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, client.ObjectKey{Namespace: "other", Name: "p2"}, &v1alpha1.Pipeline{})))
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, key("p2"), &v1alpha1.Pipeline{})))
	cond := meta.FindStatusCondition(b.Status.Conditions, ConditionApplied)
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, ReasonSomeFailed, cond.Reason)
	require.Contains(t, cond.Message, "3 of 4")
}

// Objects in the Bundle that are malformed: no name, a duplicate name, not
// an object at all.
func TestBundleRejectsMalformedObjects(t *testing.T) {
	e := start(t)
	noName := pipeline("", "example.com/fetch:1")
	foo := map[string]any{"apiVersion": "runnel.stream/v1alpha1", "kind": "Foo", "metadata": map[string]any{"name": "f"}}
	e.setBundle(1, noName, pipeline("p1", "example.com/fetch:1"), pipeline("p1", "example.com/fetch:2"), foo)
	b := e.waitStatus(1)
	require.Len(t, b.Status.Objects, 4)
	require.False(t, b.Status.Objects[3].Applied)
	require.Contains(t, b.Status.Objects[3].Message,
		"kind Foo is not allowed (only Pipeline, Queue, Schedule and Notifier of runnel.stream/v1alpha1)")
	require.False(t, b.Status.Objects[0].Applied)
	require.Contains(t, b.Status.Objects[0].Message, "missing metadata.name")
	require.True(t, b.Status.Objects[1].Applied)
	require.False(t, b.Status.Objects[2].Applied)
	require.Contains(t, b.Status.Objects[2].Message, "duplicate name p1 for kind Pipeline")
	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &p))
	require.Equal(t, "example.com/fetch:1", p.Spec.Nodes[0].Image, "the first of the duplicates is applied")
}

// A metadata.name that is not a DNS-1123 subdomain is refused before any
// API call: "/" would change the request's path.
func TestBundleRejectsInvalidNames(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("a/b", "example.com/fetch:1"), pipeline("a..b", "example.com/fetch:1"),
		pipeline("p1", "example.com/fetch:1"))
	b := e.waitStatus(1)
	require.Len(t, b.Status.Objects, 3)
	for i, name := range []string{"a/b", "a..b"} {
		require.False(t, b.Status.Objects[i].Applied, name)
		require.Equal(t, "invalid metadata.name "+name, b.Status.Objects[i].Message)
	}
	require.True(t, b.Status.Objects[2].Applied)
}

// Review Focus 3: a Pipeline made by hand, without the bundle label, is
// never pruned or changed, even when the Bundle names another object, and
// is not taken over when the Bundle names it.
func TestPruneLeavesUnlabelled(t *testing.T) {
	e := start(t)
	manual := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "manual", Namespace: testNamespace},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "example.com/manual:1"}}}}
	require.NoError(t, e.c.Create(e.ctx, manual))
	rv := manual.ResourceVersion

	e.setBundle(1, pipeline("p1", "example.com/fetch:1"))
	e.waitStatus(1)
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &v1alpha1.Pipeline{}))
	time.Sleep(500 * time.Millisecond) // a pass that would prune has had its chance
	var got v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("manual"), &got))
	require.Equal(t, rv, got.ResourceVersion, "manual is unchanged")
	require.NotContains(t, got.Labels, names.LabelBundle)

	// Named in the Bundle, it is refused, not adopted.
	e.setBundle(2, pipeline("p1", "example.com/fetch:1"), pipeline("manual", "example.com/fetch:9"))
	b := e.waitStatus(2)
	m := objectStatus(t, b, "Pipeline", "manual")
	require.False(t, m.Applied)
	require.Contains(t, m.Message, "not applied by "+names.ApplierManager)
	require.Contains(t, m.Message, "delete it or add the label to hand it over")
	require.NotContains(t, m.Message, "previous version kept")
	require.NoError(t, e.c.Get(e.ctx, key("manual"), &got))
	require.Equal(t, rv, got.ResourceVersion, "manual is unchanged")
}

func TestDeletedObjectRestored(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"))
	e.waitStatus(1)
	var p v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &p))
	uid := p.UID
	require.NoError(t, e.c.Delete(e.ctx, &p))
	require.Eventually(t, func() bool {
		var got v1alpha1.Pipeline
		return e.c.Get(e.ctx, key("p1"), &got) == nil && got.UID != uid
	}, waitTimeout, waitTick, "p1 is re-applied")
}

func TestInvalidObjectReported(t *testing.T) {
	e := start(t)
	bad := pipeline("bad", "")
	delete(bad["spec"].(map[string]any)["nodes"].([]any)[0].(map[string]any), "image")
	e.setBundle(1, bad, pipeline("p1", "example.com/fetch:1"), queue("q1"))
	b := e.waitStatus(1)

	s := objectStatus(t, b, "Pipeline", "bad")
	require.False(t, s.Applied)
	require.Contains(t, s.Message, "image")
	require.True(t, objectStatus(t, b, "Pipeline", "p1").Applied)
	require.True(t, objectStatus(t, b, "Queue", "q1").Applied)
	require.NotContains(t, s.Message, "previous version kept", "bad never existed")
	require.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, key("bad"), &v1alpha1.Pipeline{})))
	require.NoError(t, e.c.Get(e.ctx, key("q1"), &v1alpha1.Queue{}))
	require.Equal(t, metav1.ConditionFalse, meta.FindStatusCondition(b.Status.Conditions, ConditionApplied).Status)

	// p1 made invalid: the server refuses it, the applied version stays.
	var before v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &before))
	badP1 := pipeline("p1", "")
	delete(badP1["spec"].(map[string]any)["nodes"].([]any)[0].(map[string]any), "image")
	e.setBundle(2, badP1, queue("q1"))
	b = e.waitStatus(2)
	s = objectStatus(t, b, "Pipeline", "p1")
	require.False(t, s.Applied)
	require.Contains(t, s.Message, "image")
	require.True(t, strings.HasSuffix(s.Message, "; previous version kept"), s.Message)
	var after v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &after))
	require.Equal(t, before.ResourceVersion, after.ResourceVersion)
}

// A refused takeover recovers by itself: once the hand-made object in the
// way is deleted, the Bundle's object is applied.
func TestRefusedTakeoverRecovers(t *testing.T) {
	e := start(t)
	manual := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "manual", Namespace: testNamespace},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "example.com/manual:1"}}}}
	require.NoError(t, e.c.Create(e.ctx, manual))
	e.setBundle(1, pipeline("manual", "example.com/fetch:9"))
	b := e.waitStatus(1)
	require.False(t, objectStatus(t, b, "Pipeline", "manual").Applied)

	require.NoError(t, e.c.Delete(e.ctx, manual))
	require.Eventually(t, func() bool {
		var got v1alpha1.Pipeline
		return e.c.Get(e.ctx, key("manual"), &got) == nil && got.Labels[names.LabelBundle] == names.BundleName &&
			got.Spec.Nodes[0].Image == "example.com/fetch:9"
	}, waitTimeout, waitTick, "the Bundle's manual is applied")
	require.Eventually(t, func() bool {
		var got v1alpha1.Bundle
		return e.c.Get(e.ctx, key(names.BundleName), &got) == nil && len(got.Status.Objects) == 1 &&
			got.Status.Objects[0].Applied
	}, waitTimeout, waitTick, "the status reports manual applied")
}

// An entry the rules refuse, of an allowed kind and with a name, never
// prunes the object it meant to change.
func TestRejectedEntryDoesNotPrune(t *testing.T) {
	e := start(t)
	e.setBundle(1, pipeline("p1", "example.com/fetch:1"))
	e.waitStatus(1)
	var before v1alpha1.Pipeline
	require.NoError(t, e.c.Get(e.ctx, key("p1"), &before))

	beta := pipeline("p1", "example.com/fetch:2")
	beta["apiVersion"] = "runnel.stream/v1beta1"
	other := pipeline("p1", "example.com/fetch:3")
	other["metadata"].(map[string]any)["namespace"] = "other"
	for i, entry := range []map[string]any{beta, other} {
		rev := int64(i + 2)
		e.setBundle(rev, entry)
		b := e.waitStatus(rev)
		s := objectStatus(t, b, "Pipeline", "p1")
		require.False(t, s.Applied, rev)
		require.True(t, strings.HasSuffix(s.Message, "; previous version kept"), s.Message)
		time.Sleep(500 * time.Millisecond) // a prune has had its chance
		var after v1alpha1.Pipeline
		require.NoError(t, e.c.Get(e.ctx, key("p1"), &after), "p1 is not pruned at revision %d", rev)
		require.Equal(t, before.ResourceVersion, after.ResourceVersion, "p1 is unchanged at revision %d", rev)
	}
}
