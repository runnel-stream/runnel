package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

func TestDefaults(t *testing.T) {
	t.Setenv(envNamespace, "cinelabs-dev")
	c, err := parseFlags(nil, io.Discard)
	require.NoError(t, err)
	require.Equal(t, config{namespace: "cinelabs-dev", bindAddr: ":8080", kubeQPS: kube.DefaultQPS, kubeBurst: kube.DefaultBurst}, c)

	c, err = parseFlags([]string{"--namespace", "other-prod"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "other-prod", c.namespace, "the flag overrides $"+envNamespace)
}

// TestPortIsTheConsoles ties the binary to the Deployment the console makes
// (internal/console/projects): its default bind address listens on
// names.ApplierPort, where the Deployment's container port is, and serves
// the probes at the paths the Deployment probes.
func TestPortIsTheConsoles(t *testing.T) {
	t.Setenv(envNamespace, "cinelabs-dev")
	c, err := parseFlags(nil, io.Discard)
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(c.bindAddr)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(names.ApplierPort), port)
	opts := managerOptions(c, runtime.NewScheme(), nil)
	require.Contains(t, opts.Metrics.ExtraHandlers, names.ApplierHealthzPath)
	require.Contains(t, opts.Metrics.ExtraHandlers, names.ApplierReadyzPath)
}

func TestManagerOptions(t *testing.T) {
	t.Setenv(envNamespace, "cinelabs-dev")
	c, err := parseFlags(nil, io.Discard)
	require.NoError(t, err)
	opts := managerOptions(c, runtime.NewScheme(), nil)
	require.False(t, opts.LeaderElection)
	require.Equal(t, []string{"cinelabs-dev"}, keys(opts.Cache.DefaultNamespaces), "the cache holds the namespace only")
	require.Equal(t, ":8080", opts.Metrics.BindAddress)
	require.Contains(t, opts.Metrics.ExtraHandlers, "/healthz")
	require.Contains(t, opts.Metrics.ExtraHandlers, "/readyz")
	require.Equal(t, "0", opts.HealthProbeBindAddress, "the probes are served beside the metrics")
}

func keys[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestFlagErrorsExitUsage(t *testing.T) {
	t.Setenv(envNamespace, "")
	for name, args := range map[string][]string{
		"no namespace":     nil,
		"bad namespace":    {"--namespace", "Not_A_Namespace"},
		"no bind address":  {"--namespace", "a", "--bind-address", "0"},
		"bad qps":          {"--namespace", "a", "--kube-api-qps", "0"},
		"bad burst":        {"--namespace", "a", "--kube-api-burst", "0"},
		"extra arguments":  {"--namespace", "a", "extra"},
		"unknown flag":     {"--namespace", "a", "--leader-elect"},
		"help exits usage": {"--help"},
	} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), args, &stderr), name)
	}
}

func TestNoClusterConfigExitsError(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	var stderr bytes.Buffer
	require.Equal(t, exitError, run(context.Background(), []string{"--namespace", "a"}, &stderr))
	require.Contains(t, stderr.String(), "in-cluster")
}

// syncBuffer is a goroutine-safe bytes.Buffer.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestRunsAgainstAPIServer starts the applier against a test API server:
// it becomes healthy and ready on its one address, applies its namespace's
// Bundle and no other namespace's, and stops with exit 0 when its context
// ends.
func TestRunsAgainstAPIServer(t *testing.T) {
	cfg, c := envtest.Start(t)
	ctx := t.Context()
	for _, ns := range []string{"cinelabs-dev", "cinelabs-prod"} {
		require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	}
	addr := freeAddr(t)
	var stderr syncBuffer
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- run(runCtx, []string{"--kubeconfig", envtest.WriteKubeconfig(t, cfg), "--namespace", "cinelabs-dev",
			"--bind-address", addr}, &stderr)
	}()
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		require.Eventually(t, func() bool {
			resp, err := http.Get("http://" + addr + path)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 10*time.Second, 50*time.Millisecond, "%s: %s", path, stderr.String())
	}

	pipeline, err := json.Marshal(map[string]any{
		"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": map[string]any{"name": "p1"},
		"spec": map[string]any{"nodes": []any{map[string]any{"id": "fetch", "image": "example.com/fetch:1"}}},
	})
	require.NoError(t, err)
	for _, ns := range []string{"cinelabs-dev", "cinelabs-prod"} {
		require.NoError(t, c.Create(ctx, &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName},
			Spec: v1alpha1.BundleSpec{Revision: 1, Objects: []runtime.RawExtension{{Raw: pipeline}}}}))
	}
	require.Eventually(t, func() bool {
		return c.Get(ctx, client.ObjectKey{Namespace: "cinelabs-dev", Name: "p1"}, &v1alpha1.Pipeline{}) == nil
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	var other v1alpha1.Bundle
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "cinelabs-prod", Name: names.BundleName}, &other))
	require.Zero(t, other.Status.AppliedRevision, "another namespace's Bundle is not applied")
	require.Error(t, c.Get(ctx, client.ObjectKey{Namespace: "cinelabs-prod", Name: "p1"}, &v1alpha1.Pipeline{}))

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("applier did not stop")
	}
}

// freeAddr returns a loopback address with a port free a moment ago.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}
