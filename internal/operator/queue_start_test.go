package operator

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// TestQueueControllerStartFailureKeepsManager: should the dispatcher's
// controller be started while its Queue informer cannot sync (here the
// check is bypassed once the other controllers run, as when the rights are
// revoked between the check and the start), its start fails after the
// cache sync timeout, again and again, and the manager keeps running; once
// the rights come, the controller starts in the same manager and
// dispatches.
func TestQueueControllerStartFailureKeepsManager(t *testing.T) {
	const user = "dispatcher"
	cfg, admin := envtest.StartAs(t, user)
	ctx := t.Context()
	all := []string{"*"}
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "no-queues"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: all, Verbs: all},
		{APIGroups: []string{"authorization.k8s.io", "events.k8s.io"}, Resources: all, Verbs: all},
		{APIGroups: []string{names.APIGroup}, Resources: []string{"runs", "pipelines"}, Verbs: all},
	}}))
	binding := func(role string) {
		require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: role},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: user, APIGroup: rbacv1.GroupName}}}))
	}
	binding("no-queues")
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}}}
	require.NoError(t, admin.Create(ctx, ns))

	const syncTimeout = time.Second
	skip := true
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 envtest.Scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns.Name: {}}},
		Controller:             config.Controller{CacheSyncTimeout: syncTimeout, SkipNameValidation: &skip},
	})
	require.NoError(t, err)
	p := &Projects{Config: cfg, Scheme: envtest.Scheme, HTTPClient: mgr.GetHTTPClient(), Mapper: mgr.GetRESTMapper()}
	require.NoError(t, p.SetupWithManager(mgr))
	r := &QueueReconciler{Client: mgr.GetClient(), Queues: newFakeQueues(t), Projects: p, Poll: queuePoll,
		Recorder: &fakeEvents{}, apiReader: mgr.GetAPIReader(), StartCheck: 100 * time.Millisecond}
	var others, paused atomic.Bool // the other controllers run; no start is tried
	starter := newQueueStarter(mgr, r, 1)
	starter.servable = func(context.Context) string {
		if !others.Load() {
			return "the other controllers are starting"
		}
		if paused.Load() {
			return "paused by the test"
		}
		return ""
	}
	require.NoError(t, mgr.Add(starter))

	mctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mctx) }()
	require.Eventually(t, func() bool { return p.State(ns.Name) == ProjectReady }, 20*time.Second, 20*time.Millisecond)
	others.Store(true)

	select {
	case err := <-done:
		t.Fatalf("the manager stopped: %v", err)
	case <-time.After(3*syncTimeout + time.Second):
	}
	require.GreaterOrEqual(t, starter.failed.Load(), int64(2), "the start failed, more than once")

	// The failed starts left their handlers on the shared Pipeline informer.
	// A Pipeline event must not bring the Queue informer back: without the
	// rights it would never sync, and readiness (every informer synced)
	// would fail for good.
	paused.Store(true)
	synced := func() bool {
		wctx, wcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer wcancel()
		return mgr.GetCache().WaitForCacheSync(wctx)
	}
	require.Eventually(t, synced, 10*time.Second, 50*time.Millisecond, "the Queue informer of the last failed start is removed")
	require.NoError(t, admin.Create(ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: ns.Name},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "example.com/fetch:1"}}}}))
	time.Sleep(time.Second)
	require.True(t, synced(), "a Pipeline event brought an unsynced Queue informer back")
	select {
	case err := <-done:
		t.Fatalf("the manager stopped: %v", err)
	default:
	}
	paused.Store(false)

	binding("queues-" + user)
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "queues-" + user}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{names.APIGroup}, Resources: []string{"queues", "queues/status", "queues/finalizers"}, Verbs: all},
	}}))
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: ns.Name}}
	require.NoError(t, admin.Create(ctx, q))
	require.Eventually(t, func() bool {
		var got v1alpha1.Queue
		return admin.Get(ctx, client.ObjectKeyFromObject(q), &got) == nil && len(got.Finalizers) > 0
	}, 20*time.Second, 50*time.Millisecond, "the controller started once the rights came")

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the manager did not stop")
	}
}
