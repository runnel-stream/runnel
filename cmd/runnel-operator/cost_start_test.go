package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// TestStartsWithoutCostAccess: an operator whose identity has every right
// it had before the cost meter and none of the meter's (nodes and
// pricelists cluster-wide, pods in runnel-system: deploy/base not applied
// yet) becomes ready, reconciles Runs, says in its log why the cost meter
// does not run, and stays ready. As the rights are granted one by one the
// log names the next one missing, a right to list without one to watch
// included, and the operator stays ready; once all are there the meter starts in
// the same process, its caches sync, and the operator stays ready and
// keeps reconciling Runs.
func TestStartsWithoutCostAccess(t *testing.T) {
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
	read := []string{"get", "list", "watch"}
	subject := []rbacv1.Subject{{Kind: rbacv1.UserKind, Name: user, APIGroup: rbacv1.GroupName}}
	clusterRole := func(name string, rules ...rbacv1.PolicyRule) {
		t.Helper()
		require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}))
		require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}, Subjects: subject}))
	}
	role := func(ns, name string, rules ...rbacv1.PolicyRule) {
		t.Helper()
		require.NoError(t, admin.Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Rules: rules}))
		require.NoError(t, admin.Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}, Subjects: subject}))
	}
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	const ns = "team-a"
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns,
		Labels: map[string]string{names.LabelEnvironment: names.EnvironmentEnabled}}}))

	// Before the cost meter: no nodes, no pricelists, and pods only in the
	// environment namespace.
	clusterRole("before-cost",
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"namespaces", "configmaps", "secrets", "events"}, Verbs: all},
		rbacv1.PolicyRule{APIGroups: []string{"coordination.k8s.io", "events.k8s.io", "authorization.k8s.io"}, Resources: all, Verbs: all},
		rbacv1.PolicyRule{APIGroups: []string{names.APIGroup}, Verbs: all, Resources: []string{
			"runs", "runs/status", "runs/finalizers", "pipelines", "pipelines/status", "queues", "queues/status", "queues/finalizers",
			"schedules", "schedules/status", "notifiers", "notifiers/status",
			"nodeclasses", "rills", "rillregistries", "credentials"}},
	)
	role(ns, "environment", rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: all})

	srv, _ := fakeDispatch(t)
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
			"--kubeconfig", envtest.WriteKubeconfig(t, cfg),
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
	failedRun := func(name string) {
		t.Helper()
		require.NoError(t, admin.Create(ctx, &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "missing"}}}))
		require.Eventually(t, func() bool {
			var r v1alpha1.Run
			return admin.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &r) == nil && r.Status.Phase == v1alpha1.RunFailed
		}, 20*time.Second, 50*time.Millisecond, "run %s: %s", name, stderr.String())
	}
	logged := func(line string) {
		t.Helper()
		require.Eventually(t, func() bool { return strings.Contains(stderr.String(), line) },
			10*time.Second, 50*time.Millisecond, stderr.String())
	}

	// (i) Ready, Runs reconciled, the reason logged, and still ready past
	// the cache sync timeout.
	require.Eventually(t, ready, 20*time.Second, 50*time.Millisecond, stderr.String())
	failedRun("r1")
	logged("the cost meter does not run: the operator may not list nodes (its ClusterRole lacks nodes); apply deploy/base")
	time.Sleep(cacheSyncTimeout + time.Second)
	alive("without the cost meter's rights")
	require.True(t, ready(), stderr.String())

	// (ii) Each right granted names the next one missing. Nodes may be
	// listed but not watched at first: an informer of them would never
	// sync, so the meter must not start yet.
	clusterRole("cost-nodes-list", rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"get", "list"}})
	logged("the cost meter does not run: the operator may not watch nodes (its ClusterRole lacks nodes); apply deploy/base")
	time.Sleep(cacheSyncTimeout + time.Second)
	alive("with nodes listed but not watched")
	require.True(t, ready(), stderr.String())
	require.NotContains(t, stderr.String(), "the cost meter starts")
	clusterRole("cost-nodes", rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: read})
	logged("the cost meter does not run: the operator may not list pricelists (its ClusterRole lacks pricelists); apply deploy/base")
	clusterRole("cost-prices", rbacv1.PolicyRule{APIGroups: []string{names.APIGroup}, Resources: []string{"pricelists"}, Verbs: read})
	logged("the cost meter does not run: the operator may not list pods in " + names.SystemNamespace +
		" (its Role there lacks pods); apply deploy/base")
	require.True(t, ready(), stderr.String())

	// (iii) All granted: the meter starts in the same process; its caches
	// sync and the operator stays ready.
	role(names.SystemNamespace, "cost-pods", rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: read})
	logged("the cost meter may read nodes, pricelists and the pods of " + names.SystemNamespace + ": the cost meter starts")
	time.Sleep(cacheSyncTimeout + time.Second)
	alive("with the cost meter running")
	require.True(t, ready(), stderr.String())
	require.NotContains(t, stderr.String(), "the cost meter did not start")
	failedRun("r2")

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(30 * time.Second):
		t.Fatal("operator did not stop")
	}
}
