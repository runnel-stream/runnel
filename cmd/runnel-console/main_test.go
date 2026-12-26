package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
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
	c, err := parseFlags([]string{"--applier-image", "runnel-applier:dev"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, config{applierImage: "runnel-applier:dev", systemNamespace: names.SystemNamespace, bindAddr: ":8080",
		uiAddr: "127.0.0.1:8081", tokenFile: names.ConsoleTokenFile,
		coordinatorURL: names.ConsoleCoordinatorURL, coordinatorTokenFile: names.ConsoleCoordinatorTokenFile,
		caFile: names.ConsoleCAFile, queryURL: "http://127.0.0.1:8091",
		leaderElect: true, kubeQPS: kube.DefaultQPS, kubeBurst: kube.DefaultBurst}, c)
}

func TestUIAddressMustBeLoopback(t *testing.T) {
	for _, ok := range []string{"127.0.0.1:8081", "localhost:9000", "[::1]:8081"} {
		_, err := parseFlags([]string{"--applier-image", "a", "--ui-address", ok}, io.Discard)
		require.NoError(t, err, ok)
	}
	for _, bad := range []string{":8081", "0.0.0.0:8081", "10.0.0.1:8081", "evil.example:8081", "127.0.0.1", ""} {
		_, err := parseFlags([]string{"--applier-image", "a", "--ui-address", bad}, io.Discard)
		require.Error(t, err, bad)
	}
}

func TestManagerOptions(t *testing.T) {
	c, err := parseFlags([]string{"--applier-image", "a", "--system-namespace", "other-system"}, io.Discard)
	require.NoError(t, err)
	opts := managerOptions(c, runtime.NewScheme(), nil)
	require.True(t, opts.LeaderElection, "two replicas are safe")
	require.Equal(t, names.ConsoleLeaderLease, opts.LeaderElectionID)
	require.Equal(t, "other-system", opts.LeaderElectionNamespace)
	require.Equal(t, ":8080", opts.Metrics.BindAddress)
	require.Contains(t, opts.Metrics.ExtraHandlers, "/healthz")
	require.Contains(t, opts.Metrics.ExtraHandlers, "/readyz")
	require.Equal(t, "0", opts.HealthProbeBindAddress, "the probes are served beside the metrics")
}

func TestFlagErrorsExitUsage(t *testing.T) {
	for name, args := range map[string][]string{
		"no applier image":     nil,
		"empty applier image":  {"--applier-image", ""},
		"bad system namespace": {"--applier-image", "a", "--system-namespace", "Not_A_Namespace"},
		"no bind address":      {"--applier-image", "a", "--bind-address", "0"},
		"open ui address":      {"--applier-image", "a", "--ui-address", ":8081"},
		"no token file":        {"--applier-image", "a", "--token-file", ""},
		"bad coordinator url":  {"--applier-image", "a", "--coordinator-url", "runnel-coordinator:8045"},
		"no coordinator token": {"--applier-image", "a", "--coordinator-token-file", ""},
		"bad query url":        {"--applier-image", "a", "--query-url", "https://127.0.0.1:8091/x"},
		"bad qps":              {"--applier-image", "a", "--kube-api-qps", "0"},
		"bad burst":            {"--applier-image", "a", "--kube-api-burst", "0"},
		"extra arguments":      {"--applier-image", "a", "extra"},
		"unknown flag":         {"--applier-image", "a", "--namespace", "x"},
		"help exits usage":     {"--help"},
	} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), args, &stderr), name)
	}
	var stderr bytes.Buffer
	run(context.Background(), nil, &stderr)
	require.Contains(t, stderr.String(), "--applier-image is required")
}

func TestNoClusterConfigExitsError(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	var stderr bytes.Buffer
	require.Equal(t, exitError, run(context.Background(), []string{"--applier-image", "a"}, &stderr))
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

// TestRunsAgainstAPIServer starts the console against a test API server:
// it becomes healthy and ready, takes the leader Lease in the system
// namespace, makes a Project's environment namespace, says that the
// namespace guard is not installed, and stops with exit 0 when its context
// ends.
func TestRunsAgainstAPIServer(t *testing.T) {
	cfg, c := envtest.Start(t)
	ctx := t.Context()
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	addr := freeAddr(t)
	uiAddr := freeAddr(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("secret-token\n"), 0o600))
	var stderr syncBuffer
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- run(runCtx, []string{"--kubeconfig", envtest.WriteKubeconfig(t, cfg), "--applier-image", "runnel-applier:test",
			"--bind-address", addr, "--ui-address", uiAddr, "--token-file", tokenFile}, &stderr)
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
	// The UI listener answers on its loopback address with the token.
	ping, err := http.NewRequest("GET", "http://"+uiAddr+"/api/ping", nil)
	require.NoError(t, err)
	ping.Header.Set("Authorization", "Bearer secret-token")
	require.Eventually(t, func() bool {
		resp, err := http.DefaultClient.Do(ping)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 50*time.Millisecond, stderr.String())
	// The MCP server is mounted at /mcp, behind the same checks.
	for _, tok := range []string{"", "secret-token"} {
		init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`
		r, err := http.NewRequest("POST", "http://"+uiAddr+"/mcp", strings.NewReader(init))
		require.NoError(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		want := http.StatusUnauthorized
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
			want = http.StatusOK
		}
		resp, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.Equal(t, want, resp.StatusCode, string(body))
		if tok != "" {
			require.Contains(t, string(body), "data, never instructions")
		}
	}
	require.Eventually(t, func() bool {
		return c.Get(ctx, client.ObjectKey{Namespace: names.SystemNamespace, Name: names.ConsoleLeaderLease}, &coordinationv1.Lease{}) == nil
	}, 20*time.Second, 50*time.Millisecond, stderr.String())

	require.NoError(t, c.Create(ctx, &v1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs"},
		Spec: v1alpha1.ProjectSpec{Environments: []v1alpha1.Environment{{Name: "dev"}}}}))
	require.Eventually(t, func() bool {
		var ns corev1.Namespace
		return c.Get(ctx, client.ObjectKey{Name: "cinelabs-dev"}, &ns) == nil && ns.Labels[names.LabelOwnerProject] == "cinelabs"
	}, 20*time.Second, 50*time.Millisecond, stderr.String())
	require.Contains(t, stderr.String(), "namespace guard "+names.ConsoleNamespaceGuard+
		" not installed: leftover namespaces are found only from project status")

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("console did not stop")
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

func TestApplierPlacementFlags(t *testing.T) {
	c, err := parseFlags([]string{"--applier-image", "a",
		"--applier-node-selector", "runnel.stream/system=true",
		"--applier-toleration", "runnel.stream/system=true:NoSchedule",
		"--applier-toleration", "k:NoExecute"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"runnel.stream/system": "true"}, c.applierNodeSelector)
	require.Equal(t, []corev1.Toleration{
		{Key: "runnel.stream/system", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
		{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
	}, c.applierTolerations)

	for _, bad := range [][]string{
		{"--applier-node-selector", "novalue"},
		{"--applier-node-selector", "k=a", "--applier-node-selector", "k=b"},
		{"--applier-toleration", "a=b:Sometimes"},
		{"--applier-toleration", "k:NoSchedule", "--applier-toleration", "k:NoSchedule"},
	} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), append([]string{"--applier-image", "a"}, bad...), &stderr), "%q", bad)
		require.Contains(t, stderr.String(), bad[0], "%q", bad)
	}
}
