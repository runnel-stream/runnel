package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/operator"
	"runnel.stream/runnel/test/envtest"
)

var required = []string{
	"--shim-image", "runnel-shim:dev",
	"--coordinator-addr", "runnel-coordinator.runnel-system.svc:8044",
	"--coordinator-url", "https://runnel-coordinator.runnel-system.svc:8045",
}

func TestDefaults(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "/var/run/secrets/"+names.Product+"/token", c.tokenFile)
	require.Equal(t, 16, c.concurrency)
	require.Equal(t, ":8080", c.metricsAddr)
	require.Equal(t, ":8081", c.healthAddr)
	require.True(t, c.leaderElect)
	require.Empty(t, c.kubeconfig)
	require.Empty(t, c.allowHosts)
	require.Equal(t, operator.Config{
		ShimImage:        "runnel-shim:dev",
		CoordinatorAddr:  "runnel-coordinator.runnel-system.svc:8044",
		BackoffMin:       operator.DefaultBackoffMin,
		BackoffMax:       operator.DefaultBackoffMax,
		ProgressSettle:   operator.DefaultProgressSettle,
		ProgressTimeout:  operator.DefaultProgressTimeout,
		PullDeadline:     operator.DefaultPullDeadline,
		KeepFinishedPods: operator.DefaultKeepFinishedPods,
		ScaleDownDelay:   operator.DefaultScaleDownDelay,
		KeepEndedRuns:    operator.DefaultKeepEndedRuns,
		DeniedNamespaces: []string{names.SystemNamespace, "kube-system", "kube-public", "kube-node-lease"},
		BrokerAddr:       "https://runnel-broker.runnel-system.svc:8443",
	}, c.operator)
	require.Empty(t, c.leaderElectionNamespace)
	require.True(t, c.tls)
	require.Equal(t, 8760*time.Hour, c.caValidity)
	require.Equal(t, 720*time.Hour, c.certValidity)
	require.Equal(t, time.Hour, c.caPropagation)
	require.Equal(t, 2*time.Second, c.queuePoll)
	require.Equal(t, 4, c.queueConcurrency)
}

// TestQueueFlags: --queue-poll is at least 100ms, --queue-concurrency at
// least 1.
func TestQueueFlags(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--queue-poll", "500ms", "--queue-concurrency", "8"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, 500*time.Millisecond, c.queuePoll)
	require.Equal(t, 8, c.queueConcurrency)
	c, err = parseFlags(append(slices.Clone(required), "--queue-poll", "100ms"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, 100*time.Millisecond, c.queuePoll)
	for flag, bad := range map[string]string{"--queue-poll": "99ms", "--queue-concurrency": "0"} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), flag, bad), &stderr), flag)
		require.Contains(t, stderr.String(), flag)
	}
}

// TestBrokerAddrFlag: --broker-addr is an http(s) URL.
func TestBrokerAddrFlag(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--broker-addr", "https://broker.test:9443"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, "https://broker.test:9443", c.operator.BrokerAddr)
	for _, bad := range []string{"", "broker:8443", "ftp://broker"} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--broker-addr", bad), &stderr), bad)
		require.Contains(t, stderr.String(), "--broker-addr", bad)
	}
}

// TestBrokerAddrFollowsTLS: like --coordinator-url, --broker-addr is https
// with --tls and http with --tls=false; left unset it defaults to the
// broker's Service in the scheme --tls asks for, so that pods of nodes
// with credentials are never pointed at a TLS broker without a CA bundle.
func TestBrokerAddrFollowsTLS(t *testing.T) {
	plain := []string{"--shim-image", "runnel-shim:dev", "--coordinator-addr", "coordinator:8044",
		"--coordinator-url", "http://coordinator:8045", "--tls=false"}
	c, err := parseFlags(plain, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "http://runnel-broker.runnel-system.svc:8443", c.operator.BrokerAddr)
	c, err = parseFlags(append(slices.Clone(plain), "--broker-addr", "http://broker.test:8080"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, "http://broker.test:8080", c.operator.BrokerAddr)

	for name, args := range map[string][]string{
		"https without tls": append(slices.Clone(plain), "--broker-addr", "https://broker.test:8443"),
		"http with tls":     append(slices.Clone(required), "--broker-addr", "http://broker.test:8443"),
	} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), args, &stderr), name)
		require.Contains(t, stderr.String(), "--broker-addr", name)
	}
}

// TestPKIOptions: the operator issues the coordinator's serving
// certificate for its Service, and the broker's, apart, for the broker's.
func TestPKIOptions(t *testing.T) {
	c, err := parseFlags(slices.Clone(required), io.Discard)
	require.NoError(t, err)
	o := pkiOptions(c)
	require.Contains(t, o.DNSNames, names.CoordinatorServerName)
	require.NotContains(t, o.DNSNames, "runnel-broker.runnel-system.svc", "the broker has a certificate of its own")
	require.Equal(t, []string{"runnel-broker", "runnel-broker.runnel-system", "runnel-broker.runnel-system.svc",
		"runnel-broker.runnel-system.svc.cluster.local"}, o.BrokerDNSNames)
	require.Equal(t, c.caValidity, o.CAValidity)
	require.Equal(t, c.certValidity, o.LeafValidity)
	require.Equal(t, c.caPropagation, o.Propagation)
}

func TestTLSFlags(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--ca-validity", "100h", "--cert-validity", "10h",
		"--ca-propagation", "2h", "--redirect-allow", "example.com,.corp.example"), io.Discard)
	require.NoError(t, err)
	require.True(t, c.tls)
	require.Equal(t, 100*time.Hour, c.caValidity)
	require.Equal(t, 10*time.Hour, c.certValidity)
	require.Equal(t, 2*time.Hour, c.caPropagation)
	require.Equal(t, "example.com,.corp.example", c.operator.RedirectAllow)

	plain := []string{"--shim-image", "runnel-shim:dev", "--coordinator-addr", "coordinator:8044",
		"--coordinator-url", "http://coordinator:8045", "--tls=false"}
	c, err = parseFlags(plain, io.Discard)
	require.NoError(t, err)
	require.False(t, c.tls)
}

func TestTLSFlagErrorsExitUsage(t *testing.T) {
	base := []string{"--shim-image", "runnel-shim:dev", "--coordinator-addr", "coordinator:8044"}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"tls with an http url":       {append(slices.Clone(base), "--coordinator-url", "http://coordinator:8045"), "https"},
		"tls=true with an http url":  {append(slices.Clone(base), "--tls=true", "--coordinator-url", "http://coordinator:8045"), "https"},
		"no tls with an https url":   {append(slices.Clone(base), "--tls=false", "--coordinator-url", "https://coordinator:8045"), "http"},
		"zero ca validity":           {append(slices.Clone(required), "--ca-validity", "0s"), "--ca-validity"},
		"zero cert validity":         {append(slices.Clone(required), "--cert-validity", "0s"), "--cert-validity"},
		"zero propagation":           {append(slices.Clone(required), "--ca-propagation", "0s"), "--ca-propagation"},
		"redirect entry with a port": {append(slices.Clone(required), "--redirect-allow", "example.com:443"), "--redirect-allow"},
		"propagation past half life": {append(slices.Clone(required), "--ca-validity", "10h", "--ca-propagation", "5h"), "--ca-propagation"},
	} {
		var stderr bytes.Buffer
		code := run(context.Background(), tc.args, &stderr)
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

func TestTuningFlags(t *testing.T) {
	c, err := parseFlags(append(required,
		"--backoff-min", "2s", "--backoff-max", "1m", "--pull-deadline", "90s",
		"--progress-settle", "10s", "--keep-finished-pods", "5", "--progress-timeout", "500ms",
		"--registry-allow-host", "ghcr.io", "--registry-allow-host", ".corp.example",
		"--concurrency", "4", "--leader-elect=false", "--kubeconfig", "/tmp/kc"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, c.operator.BackoffMin)
	require.Equal(t, time.Minute, c.operator.BackoffMax)
	require.Equal(t, 90*time.Second, c.operator.PullDeadline)
	require.Equal(t, 10*time.Second, c.operator.ProgressSettle)
	require.Equal(t, 500*time.Millisecond, c.operator.ProgressTimeout)
	require.Equal(t, 5, c.operator.KeepFinishedPods)
	require.Equal(t, []string{"ghcr.io", ".corp.example"}, c.allowHosts)
	require.Equal(t, 4, c.concurrency)
	require.False(t, c.leaderElect)
	require.Equal(t, "/tmp/kc", c.kubeconfig)
}

func TestScaleDownDelayFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, time.Minute, c.operator.ScaleDownDelay)
	c, err = parseFlags(append(slices.Clone(required), "--scale-down-delay", "5m"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, 5*time.Minute, c.operator.ScaleDownDelay)
	c, err = parseFlags(append(slices.Clone(required), "--scale-down-delay", "0s"), io.Discard)
	require.NoError(t, err)
	require.Zero(t, c.operator.ScaleDownDelay, "zero: scale down at once")

	var stderr bytes.Buffer
	require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--scale-down-delay", "-1s"), &stderr))
	require.Contains(t, stderr.String(), "--scale-down-delay")
}

func TestKeepEndedRunsFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, c.operator.KeepEndedRuns)
	c, err = parseFlags(append(slices.Clone(required), "--keep-ended-runs", "0"), io.Discard)
	require.NoError(t, err)
	require.Zero(t, c.operator.KeepEndedRuns, "zero: never deleted")

	var stderr bytes.Buffer
	require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--keep-ended-runs", "-1h"), &stderr))
	require.Contains(t, stderr.String(), "--keep-ended-runs")
}

// TestImageMirrorFlag: --image-mirror repeats, and a bad value stops the
// operator at start.
func TestImageMirrorFlag(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--image-mirror=ghcr.io/runnel-stream=mirror.test/rills",
		"--image-mirror", "docker.io=mirror.test/hub"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, imagemirror.Mirrors{
		{From: "ghcr.io/runnel-stream", To: "mirror.test/rills"}, {From: "docker.io", To: "mirror.test/hub"},
	}, c.operator.ImageMirrors)

	for _, bad := range [][]string{{""}, {"ghcr.io/a"}, {"ghcr.io/a:1=mirror.test/a"}, {"https://ghcr.io/a=mirror.test/a"},
		{"ghcr.io/a=mirror.test/a/"}, {"ghcr.io/a=mirror.test/a", "ghcr.io/a=mirror.test/b"}} {
		args := slices.Clone(required)
		for _, v := range bad {
			args = append(args, "--image-mirror", v)
		}
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), args, &stderr), bad)
		require.Contains(t, stderr.String(), "-image-mirror", bad)
	}
}

func TestFlagErrorsExitUsage(t *testing.T) {
	without := func(flag string) []string {
		var out []string
		for i := 0; i < len(required); i += 2 {
			if required[i] != flag {
				out = append(out, required[i], required[i+1])
			}
		}
		return out
	}
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no shim image":           {without("--shim-image"), "--shim-image"},
		"no coordinator addr":     {without("--coordinator-addr"), "--coordinator-addr"},
		"no coordinator url":      {without("--coordinator-url"), "--coordinator-url"},
		"addr without port":       {append(without("--coordinator-addr"), "--coordinator-addr", "coordinator"), "--coordinator-addr"},
		"url without scheme":      {append(without("--coordinator-url"), "--coordinator-url", "coordinator:8045"), "--coordinator-url"},
		"zero concurrency":        {append(required, "--concurrency", "0"), "--concurrency"},
		"zero backoff":            {append(required, "--backoff-min", "0s"), "--backoff-min"},
		"max below min":           {append(required, "--backoff-min", "1m", "--backoff-max", "1s"), "--backoff-max"},
		"zero pull deadline":      {append(required, "--pull-deadline", "0s"), "--pull-deadline"},
		"zero settle":             {append(required, "--progress-settle", "0s"), "--progress-settle"},
		"zero progress timeout":   {append(required, "--progress-timeout", "0s"), "--progress-timeout"},
		"zero kept pods":          {append(required, "--keep-finished-pods", "0"), "--keep-finished-pods"},
		"empty allowed host":      {append(required, "--registry-allow-host", ""), "registry-allow-host"},
		"unknown flag":            {append(required, "--nope"), "nope"},
		"unexpected argument":     {append(required, "extra"), "unexpected"},
		"empty token file":        {append(required, "--coordinator-token-file", ""), "--coordinator-token-file"},
		"coordinator url no host": {append(without("--coordinator-url"), "--coordinator-url", "http://"), "--coordinator-url"},
	} {
		var stderr bytes.Buffer
		code := run(context.Background(), tc.args, &stderr)
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

func TestDeniedNamespaces(t *testing.T) {
	c, err := parseFlags(append(required, "--deny-namespace", "a", "--deny-namespace", "b"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, c.operator.DeniedNamespaces, "an explicit list replaces the default")

	c, err = parseFlags(append(required, "--deny-namespace="), io.Discard)
	require.NoError(t, err)
	require.Empty(t, c.operator.DeniedNamespaces, "an explicit empty value denies none")
}

func TestLeaderElectionNamespace(t *testing.T) {
	opts := func(args ...string) ctrl.Options {
		t.Helper()
		c, err := parseFlags(append(required, args...), io.Discard)
		require.NoError(t, err)
		return managerOptions(c, nil)
	}
	o := opts()
	require.True(t, o.LeaderElection)
	require.Equal(t, names.OperatorName, o.LeaderElectionID)
	require.Empty(t, o.LeaderElectionNamespace, "in-cluster: the operator's own namespace")
	require.Equal(t, names.SystemNamespace, opts("--kubeconfig", "kc").LeaderElectionNamespace,
		"out of cluster there is no own namespace")
	require.Equal(t, "ops", opts("--kubeconfig", "kc", "--leader-election-namespace", "ops").LeaderElectionNamespace)
	require.Equal(t, "ops", opts("--leader-election-namespace", "ops").LeaderElectionNamespace)
	require.False(t, opts("--leader-elect=false").LeaderElection)
}

// TestCostMeterFlag: the cost meter runs unless --cost-meter=false; the
// manager caches pods of the operator's own namespace only, which the
// meter reads.
func TestCostMeterFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.True(t, c.costMeter)
	c, err = parseFlags(append(slices.Clone(required), "--cost-meter=false"), io.Discard)
	require.NoError(t, err)
	require.False(t, c.costMeter)

	var pods *cache.ByObject
	for obj, by := range managerOptions(c, nil).Cache.ByObject {
		if _, ok := obj.(*corev1.Pod); ok {
			pods = &by
		}
	}
	require.NotNil(t, pods, "pods are cached")
	require.Equal(t, map[string]cache.Config{names.SystemNamespace: {}}, pods.Namespaces)
	require.Nil(t, pods.Label)
}

func TestHelpExitsUsage(t *testing.T) {
	var stderr bytes.Buffer
	require.Equal(t, exitUsage, run(context.Background(), []string{"--help"}, &stderr))
	require.Contains(t, stderr.String(), "-registry-allow-host")
	require.Contains(t, stderr.String(), "address guard")
}

func TestNoClusterConfigExitsError(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	var stderr bytes.Buffer
	require.Equal(t, exitError, run(context.Background(), append(required, "--leader-elect=false"), &stderr))
	require.Contains(t, stderr.String(), "in-cluster")
}

func TestFileTokenReadsEveryCall(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	tok := fileToken(path)
	_, err := tok()
	require.Error(t, err)
	require.NoError(t, os.WriteFile(path, []byte("one\n"), 0o600))
	got, err := tok()
	require.NoError(t, err)
	require.Equal(t, "one", got)
	require.NoError(t, os.WriteFile(path, []byte("two"), 0o600))
	got, err = tok()
	require.NoError(t, err)
	require.Equal(t, "two", got)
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

// TestRunsAgainstAPIServer starts the operator against a test API server:
// it becomes healthy and ready, and stops with exit 0 when its context
// ends.
func TestRunsAgainstAPIServer(t *testing.T) {
	cfg, c := envtest.Start(t)
	health := freeAddr(t)
	var stderr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, append(required, "--kubeconfig", envtest.WriteKubeconfig(t, cfg), "--leader-elect=false",
			"--metrics-bind-address", "0", "--health-probe-bind-address", health), &stderr)
	}()
	for _, path := range []string{"/healthz", "/readyz"} {
		require.Eventually(t, func() bool {
			resp, err := http.Get("http://" + health + path)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 20*time.Second, 50*time.Millisecond, "%s: %s", path, stderr.String())
	}

	// The Pipeline controller is wired: a Pipeline gets its Valid condition.
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}))
	p := &v1alpha1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "team-a"},
		Spec:       v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "fetch", Image: "example.com/fetch:1"}}},
	}
	require.NoError(t, c.Create(t.Context(), p))
	require.Eventually(t, func() bool {
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(p), p); err != nil {
			return false
		}
		return meta.FindStatusCondition(p.Status.Conditions, v1alpha1.ConditionValid) != nil
	}, 20*time.Second, 50*time.Millisecond, stderr.String())

	// The certificate authority is wired: it writes its Secret in the
	// system namespace.
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	require.Eventually(t, func() bool {
		var s corev1.Secret
		return c.Get(t.Context(), client.ObjectKey{Namespace: names.SystemNamespace, Name: names.CASecret}, &s) == nil
	}, 20*time.Second, 50*time.Millisecond, stderr.String())

	cancel()
	select {
	case code := <-done:
		require.Equal(t, exitOK, code, stderr.String())
	case <-time.After(20 * time.Second):
		t.Fatal("operator did not stop")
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

// TestKubeAPILimits: the client-side limit of Kubernetes API requests
// defaults far above client-go's 5/s, and is set by flags.
func TestKubeAPILimits(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, float64(100), c.kubeQPS)
	require.Equal(t, 200, c.kubeBurst)

	c, err = parseFlags(append(slices.Clone(required), "--kube-api-qps", "50", "--kube-api-burst", "75"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, float64(50), c.kubeQPS)
	require.Equal(t, 75, c.kubeBurst)

	for _, bad := range [][]string{{"--kube-api-qps", "-1"}, {"--kube-api-burst", "0"}} {
		_, err = parseFlags(append(slices.Clone(required), bad...), io.Discard)
		require.Error(t, err, bad)
	}
}

// TestTraceRatioFlag: --trace-ratio defaults to 1 and must lie within 0..1.
func TestTraceRatioFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 1.0, c.traceRatio)
	for _, v := range []string{"0", "0.25", "1"} {
		c, err = parseFlags(append(slices.Clone(required), "--trace-ratio", v), io.Discard)
		require.NoError(t, err, v)
	}
	require.Equal(t, 1.0, c.traceRatio)
	for _, bad := range []string{"-0.1", "1.5", "NaN"} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--trace-ratio", bad), &stderr), bad)
		require.Contains(t, stderr.String(), "--trace-ratio", bad)
	}
}

// TestSeriesLimitFlag: --metrics-series-limit defaults to the SDK's 2000
// and is at least 100.
func TestSeriesLimitFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Equal(t, 2000, c.seriesLimit)
	c, err = parseFlags(append(slices.Clone(required), "--metrics-series-limit", "100"), io.Discard)
	require.NoError(t, err)
	require.Equal(t, 100, c.seriesLimit)
	var stderr bytes.Buffer
	require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--metrics-series-limit", "99"), &stderr))
	require.Contains(t, stderr.String(), "--metrics-series-limit")
}

// oneEndedSpan is one ended SDK span.
func oneEndedSpan(t *testing.T) []sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	_, sp := tp.Tracer("test").Start(context.Background(), "run")
	sp.End()
	require.NoError(t, tp.Shutdown(context.Background()))
	return rec.Ended()
}

// TestSpanExporterFromFlags: the history exporter posts the operator's
// spans to the coordinator of --coordinator-url with the token of
// --coordinator-token-file, read for each request; with --tls, it
// connects only once newManager has handed it the CA bundle's TLS config.
func TestSpanExporterFromFlags(t *testing.T) {
	var mu sync.Mutex
	var got []string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.URL.Path+" "+r.Header.Get("Authorization"))
		mu.Unlock()
	})
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok-1\n"), 0o600))

	plain := httptest.NewServer(h)
	t.Cleanup(plain.Close)
	c, err := parseFlags([]string{"--shim-image", "s", "--coordinator-addr", "c:8044", "--tls=false",
		"--coordinator-url", plain.URL, "--coordinator-token-file", tokenFile}, io.Discard)
	require.NoError(t, err)
	exp, err := spanExporter(t.Context(), &c)
	require.NoError(t, err)
	require.Nil(t, c.coordTLS, "no TLS to wait for")
	require.NoError(t, exp.ExportSpans(t.Context(), oneEndedSpan(t)))
	require.NoError(t, os.WriteFile(tokenFile, []byte("tok-2\n"), 0o600))
	require.NoError(t, exp.ExportSpans(t.Context(), oneEndedSpan(t)))
	require.NoError(t, exp.Shutdown(t.Context()))
	require.Equal(t, []string{coordapi.HistorySpansPath + " Bearer tok-1", coordapi.HistorySpansPath + " Bearer tok-2"}, got)

	secure := httptest.NewTLSServer(h)
	t.Cleanup(secure.Close)
	c, err = parseFlags([]string{"--shim-image", "s", "--coordinator-addr", "c:8044",
		"--coordinator-url", secure.URL, "--coordinator-token-file", tokenFile}, io.Discard)
	require.NoError(t, err)
	exp, err = spanExporter(t.Context(), &c)
	require.NoError(t, err)
	t.Cleanup(func() { _ = exp.Shutdown(context.Background()) })
	require.NotNil(t, c.coordTLS)
	require.Equal(t, 5*time.Second, c.coordTLS.wait)
	c.coordTLS.wait = 50 * time.Millisecond
	require.Error(t, exp.ExportSpans(t.Context(), oneEndedSpan(t)), "no CA bundle yet")
	pool := x509.NewCertPool()
	pool.AddCert(secure.Certificate())
	c.coordTLS.set(func() (*tls.Config, error) { return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}, nil })
	require.NoError(t, exp.ExportSpans(t.Context(), oneEndedSpan(t)))
	require.Len(t, got, 3)
}

// TestLaterTLSWaits: a dial before the TLS config func is set waits for
// it, up to its wait or the dial's context, and never goes on without it.
func TestLaterTLSWaits(t *testing.T) {
	want := &tls.Config{MinVersion: tls.VersionTLS13}
	l := newLaterTLS()
	got := make(chan *tls.Config, 1)
	go func() {
		cfg, err := l.config(context.Background())
		if err != nil {
			cfg = nil
		}
		got <- cfg
	}()
	time.Sleep(20 * time.Millisecond)
	l.set(func() (*tls.Config, error) { return want, nil })
	require.Same(t, want, <-got, "the dial waited for the config")
	cfg, err := l.config(context.Background())
	require.NoError(t, err)
	require.Same(t, want, cfg)

	l = newLaterTLS()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = l.config(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second, "bounded by the dial's context")

	l.wait = 30 * time.Millisecond
	_, err = l.config(context.Background())
	require.Error(t, err, "bounded by its wait")
}

// TestNotifyTestFlag: --notify-allow-any-address-for-tests is off by
// default; set, it is on and start logs one TEST ONLY line naming it.
func TestNotifyTestFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.False(t, c.notifyAnyAddress)
	require.Empty(t, testOnlyWarnings(c))
	require.False(t, notifyOptions(c).AllowAnyAddress)

	c, err = parseFlags(append(slices.Clone(required), "--"+names.NotifyAnyAddressFlag), io.Discard)
	require.NoError(t, err)
	require.True(t, c.notifyAnyAddress)
	require.True(t, notifyOptions(c).AllowAnyAddress)
	w := testOnlyWarnings(c)
	require.Len(t, w, 1)
	require.True(t, strings.HasPrefix(w[0], "TEST ONLY:"), w[0])
	require.Contains(t, w[0], "--"+names.NotifyAnyAddressFlag)
}

// TestNotifyBothFlagsWarn: --notify-refuse-cidr with the test-only flag
// adds a warning that the ranges have no effect; alone, it warns nothing.
func TestNotifyBothFlagsWarn(t *testing.T) {
	c, err := parseFlags(append(slices.Clone(required), "--notify-refuse-cidr", "34.118.224.0/20"), io.Discard)
	require.NoError(t, err)
	require.Empty(t, testOnlyWarnings(c))

	c, err = parseFlags(append(slices.Clone(required), "--notify-refuse-cidr", "34.118.224.0/20", "--"+names.NotifyAnyAddressFlag), io.Discard)
	require.NoError(t, err)
	w := testOnlyWarnings(c)
	require.Len(t, w, 2)
	require.Equal(t, "TEST ONLY: --notify-refuse-cidr has no effect while --"+names.NotifyAnyAddressFlag+" is set", w[1])
}

// TestNotifyRefuseCIDRFlag: --notify-refuse-cidr is repeatable, empty by
// default, each value a CIDR kept masked and in plain IPv4 form when it
// is IPv4-mapped; the prefixes reach the delivery client's options; a bad
// value fails the start with the flag's name.
func TestNotifyRefuseCIDRFlag(t *testing.T) {
	c, err := parseFlags(required, io.Discard)
	require.NoError(t, err)
	require.Empty(t, c.notifyRefuse)
	require.Empty(t, notifyOptions(c).Refuse)

	c, err = parseFlags(append(slices.Clone(required),
		"--notify-refuse-cidr", "2600:1900:4000::/44",
		"--notify-refuse-cidr", "34.118.224.0/20",
		"--notify-refuse-cidr", "::ffff:35.1.2.3/112",
		"--notify-refuse-cidr", "35.9.9.9/16"), io.Discard)
	require.NoError(t, err)
	want := []netip.Prefix{
		netip.MustParsePrefix("2600:1900:4000::/44"),
		netip.MustParsePrefix("34.118.224.0/20"),
		netip.MustParsePrefix("35.1.0.0/16"),
		netip.MustParsePrefix("35.9.0.0/16"),
	}
	require.Equal(t, want, c.notifyRefuse)
	require.Equal(t, want, notifyOptions(c).Refuse)
	require.False(t, notifyOptions(c).AllowAnyAddress)

	// An IPv4-mapped range shorter than /96 means no IPv4 range: refused.
	_, err = parseFlags(append(slices.Clone(required), "--notify-refuse-cidr", "::ffff:0:0/80"), io.Discard)
	require.ErrorContains(t, err, "IPv4-mapped")
	for _, bad := range []string{"", "10.0.0.1", "nope", "10.0.0.0/33", "fe80::/10%eth0", "::ffff:0:0/95"} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), append(slices.Clone(required), "--notify-refuse-cidr", bad), &stderr), bad)
		require.Contains(t, stderr.String(), "notify-refuse-cidr", bad)
	}
}

// TestNotifyTestFlagLogged: with the test-only flag, the start logs the
// TEST ONLY line at error level, before anything else can fail; without
// it, nothing of the kind.
func TestNotifyTestFlagLogged(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	var stderr bytes.Buffer
	require.Equal(t, exitError, run(context.Background(),
		append(slices.Clone(required), "--leader-elect=false", "--"+names.NotifyAnyAddressFlag), &stderr))
	require.Contains(t, stderr.String(), "level=ERROR msg=\"TEST ONLY: --"+names.NotifyAnyAddressFlag)
	stderr.Reset()
	require.Equal(t, exitError, run(context.Background(), append(slices.Clone(required), "--leader-elect=false"), &stderr))
	require.NotContains(t, stderr.String(), "TEST ONLY")
}
