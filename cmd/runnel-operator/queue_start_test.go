package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/test/envtest"
)

// fakeDispatch is a coordinator's API that serves the dispatch routes: the
// first lease starts one attempt of item "a", every later one none; the
// run routes answer 404 (the coordinator holds no run).
func fakeDispatch(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var leases atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, names.DispatchAPIPrefix+"/") {
			http.NotFound(w, r)
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/lease"):
			parts := strings.Split(r.URL.Path, "/")
			name := parts[len(parts)-2]
			var ans coordapi.LeaseAnswer
			if leases.Add(1) == 1 {
				id := queue.ItemID("a")
				ans.Leased = []queue.Attempt{{ID: id, Life: "0123456789abcdef", Attempt: 1, Try: 1,
					Run: queue.RunName(name, id, 1), Params: json.RawMessage(`{}`), PushedAt: time.Now(), StartedAt: time.Now()}}
				ans.Running = 1
			}
			_ = json.NewEncoder(w).Encode(ans)
		case strings.HasSuffix(r.URL.Path, "/finish"):
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/running"):
			_ = json.NewEncoder(w).Encode(coordapi.RunningAnswer{})
		default: // stats
			_ = json.NewEncoder(w).Encode(queue.Stats{})
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &leases
}

// TestStartsWithoutQueueAccess: an operator started without the Queue CRD,
// whose identity has every right the ClusterRole before queues gave and
// none on queues (deploy/base not applied yet), becomes ready, reconciles
// Runs, says in its log that queues are not dispatched and why (the CRD,
// then, once it is back, the rights), and keeps running past the cache
// sync timeout. Once the rights are granted, the dispatcher starts without a
// restart and a Queue's item gets its Run. When they are revoked again,
// the operator keeps running and reconciling Runs.
func TestStartsWithoutQueueAccess(t *testing.T) {
	const user = "operator"
	const cacheSyncTimeout = 2 * time.Second
	oldDefaults, oldCheck := controllerDefaults, queueStartCheck
	skip := true // another test of this binary ran an operator: its controllers' names are taken
	controllerDefaults = ctrlconfig.Controller{CacheSyncTimeout: cacheSyncTimeout, SkipNameValidation: &skip}
	queueStartCheck = 200 * time.Millisecond
	t.Cleanup(func() { controllerDefaults, queueStartCheck = oldDefaults, oldCheck })

	cfg, admin := envtest.StartAs(t, user)
	ctx := t.Context()
	all := []string{"*"}
	bind := func(role string) *rbacv1.ClusterRoleBinding {
		b := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: role},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: user, APIGroup: rbacv1.GroupName}}}
		require.NoError(t, admin.Create(ctx, b))
		return b
	}
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "before-queues"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: all, Verbs: all},
		{APIGroups: []string{"coordination.k8s.io", "events.k8s.io", "authorization.k8s.io"}, Resources: all, Verbs: all},
		{APIGroups: []string{names.APIGroup}, Verbs: all, Resources: []string{
			"runs", "runs/status", "runs/finalizers", "pipelines", "pipelines/status"}},
		// Read by the manager's caches since: the operator's ClusterRole
		// (deploy/base/operator-rbac.yaml) has them besides queues.
		{APIGroups: []string{names.APIGroup}, Verbs: []string{"get", "list", "watch"}, Resources: []string{
			"nodeclasses", "rills", "rillregistries", "credentials"}},
	}}))
	bind("before-queues")
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "queues"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{names.APIGroup}, Verbs: all, Resources: []string{"queues", "queues/status", "queues/finalizers"}},
	}}))
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	const ns = "team-a"
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns,
		Labels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}}}))

	// Not even the Queue CRD is there at first.
	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	require.NoError(t, admin.Get(ctx, client.ObjectKey{Name: "queues." + names.APIGroup}, crd))
	require.NoError(t, admin.Delete(ctx, crd))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(admin.Get(ctx, client.ObjectKey{Name: "queues." + names.APIGroup}, crd.DeepCopy()))
	}, 20*time.Second, 50*time.Millisecond, "the Queue CRD is deleted")

	srv, leases := fakeDispatch(t)
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("t"), 0o600))
	health := freeAddr(t)
	var stderr syncBuffer
	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- run(runCtx, []string{"--shim-image", "runnel-shim:dev", "--coordinator-addr", "coordinator.test:8044",
			"--coordinator-url", srv.URL, "--tls=false", "--coordinator-token-file", token,
			"--kubeconfig", envtest.WriteKubeconfig(t, cfg), "--queue-poll", "100ms",
			"--registry-allow-host", "allowed.invalid",
			"--metrics-bind-address", "0", "--health-probe-bind-address", health}, &stderr)
	}()
	ready := func() bool {
		resp, err := http.Get("http://" + health + "/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}
	alive := func(what string) {
		t.Helper()
		select {
		case code := <-done:
			t.Fatalf("%s: the operator exited with %d: %s", what, code, stderr.String())
		default:
		}
	}
	// failedRun creates a Run of a pipeline that does not exist and waits
	// for the Run controller to fail it.
	failedRun := func(name string) {
		t.Helper()
		require.NoError(t, admin.Create(ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "missing"}}}))
		require.Eventually(t, func() bool {
			var r v1alpha1.Run
			return admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &r) == nil && r.Status.Phase == v1alpha1.RunFailed
		}, 20*time.Second, 50*time.Millisecond, "run %s: %s", name, stderr.String())
	}

	// (i) Ready, Runs reconciled, the reason logged, and no exit past the
	// cache sync timeout.
	require.Eventually(t, ready, 20*time.Second, 50*time.Millisecond, stderr.String())
	failedRun("r1")
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(),
			"queues are not dispatched: the Queue kind is not served (the Queue CRD is missing); apply deploy/base")
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	// The CRD comes back; the rights are still missing.
	back := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": crd.GetAPIVersion(), "kind": crd.GetKind(),
		"metadata": map[string]any{"name": crd.GetName()}, "spec": crd.Object["spec"],
	}}
	require.NoError(t, admin.Create(ctx, back))
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(),
			"queues are not dispatched: the operator may not list queues (its ClusterRole lacks queues); apply deploy/base")
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	// Nor may it list Schedules: the schedule controller waits as well.
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(), "may not list schedules")
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	// Nor Notifiers: the notifier controller waits too.
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(), "notifiers are not served: the operator may not list notifiers")
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	require.Eventually(t, func() bool {
		return strings.Contains(stderr.String(), "the delivery controller does not run: the operator may not list notifiers")
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	time.Sleep(cacheSyncTimeout + time.Second)
	alive("without queue rights")
	require.True(t, ready(), stderr.String())
	require.Zero(t, leases.Load())

	// (ii) The rights granted: the dispatcher starts in the same process.
	granted := bind("queues")
	require.NoError(t, admin.Create(ctx, &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: ns},
		Spec: v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "blocked.invalid/fetch:1"}}}}))
	q := &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: ns},
		Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "p"}}}
	require.NoError(t, admin.Create(ctx, q))
	require.Eventually(t, func() bool {
		var r v1alpha1.Run
		return admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: queue.RunName(q.Name, queue.ItemID("a"), 1)}, &r) == nil &&
			r.Labels[names.LabelQueueUID] == string(q.UID)
	}, 20*time.Second, 50*time.Millisecond, stderr.String())
	require.Contains(t, stderr.String(), "queues are servable: the queue dispatcher starts")
	require.True(t, ready(), stderr.String())

	// The rights revoked while it runs: the Queue informer retries; the
	// manager does not stop and Runs are still reconciled.
	require.NoError(t, admin.Delete(ctx, granted))
	time.Sleep(cacheSyncTimeout + time.Second)
	alive("after the queue rights were revoked")
	failedRun("r2")
	require.True(t, ready(), stderr.String())

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(30 * time.Second):
		t.Fatal("operator did not stop")
	}
}
