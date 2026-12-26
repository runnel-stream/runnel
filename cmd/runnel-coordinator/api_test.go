package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/readapi"
	"runnel.stream/runnel/test/envtest"
)

func TestFlagRules(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"kube refuses auth file":         {[]string{"--s3-bucket", "b", "--plaintext", "--kube", "--auth-file", "a"}, "--auth-file"},
		"kube refuses topology dir":      {[]string{"--s3-bucket", "b", "--plaintext", "--kube", "--topology-dir", "d"}, "--topology-dir"},
		"files required without kube":    {[]string{"--s3-bucket", "b", "--plaintext", "--topology-dir", "d"}, "--auth-file"},
		"api needs a token without kube": {append(baseArgs, "--api-listen", "127.0.0.1:0"), "--api-token-file"},
		"kubeconfig without kube":        {append(baseArgs, "--kubeconfig", "kc"), "--kubeconfig"},
		"operator user without kube":     {append(baseArgs, "--operator-user", "u"), "--operator-user"},
		"broker user without kube":       {append(baseArgs, "--broker-user", "u"), "--broker-user"},
		"negative store wait":            {append(baseArgs, "--store-wait", "-1s"), "--store-wait"},
		"negative idle evict":            {append(baseArgs, "--idle-evict", "-1s"), "--idle-evict"},
		"unexpected argument":            {append(baseArgs, "extra"), "unexpected"},
	} {
		var stderr syncBuffer
		code := run(context.Background(), tc.args, noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

func TestAPIListenDefaults(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Empty(t, c.apiListen, "API off without --kube")
	require.Equal(t, 10*time.Minute, c.idleEvict)

	c, err = parseFlags([]string{"--s3-bucket", "b", "--plaintext", "--kube"}, kubeEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, ":8045", c.apiListen)
	require.Equal(t, "system:serviceaccount:"+names.SystemNamespace+":"+names.OperatorName, c.operatorUser)

	// Other replicas redirect API requests here: with --kube it cannot be
	// off.
	_, err = parseFlags([]string{"--s3-bucket", "b", "--plaintext", "--kube", "--api-listen", ""}, kubeEnv, io.Discard)
	require.ErrorContains(t, err, "--api-listen")
}

// startCoordinator runs the coordinator with args until the test ends and
// returns the API address it logs.
func startCoordinator(t *testing.T, args []string) (apiAddr string, stderr *syncBuffer) {
	t.Helper()
	return startCoordinatorEnv(t, args, noEnv)
}

// startCoordinatorEnv is startCoordinator with the environment getenv.
func startCoordinatorEnv(t *testing.T, args []string, getenv func(string) string) (apiAddr string, stderr *syncBuffer) {
	t.Helper()
	return startCoordinatorWith(t, args, getenv, objstore.NewMem())
}

// startCoordinatorWith is startCoordinatorEnv on store.
func startCoordinatorWith(t *testing.T, args []string, getenv func(string) string, store objstore.Store) (apiAddr string, stderr *syncBuffer) {
	t.Helper()
	stderr = &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- run(ctx, args, getenv, stderr, storeOf(store)) }()
	t.Cleanup(func() {
		cancel()
		select {
		case code := <-done:
			require.Equal(t, exitOK, code, stderr.String())
		case <-time.After(15 * time.Second):
			t.Error("coordinator did not shut down")
		}
	})
	apiLine := regexp.MustCompile(`api on (\S+)`)
	require.Eventually(t, func() bool {
		select {
		case code := <-done:
			done <- code
			return true
		default:
		}
		return apiLine.MatchString(stderr.String())
	}, 15*time.Second, 5*time.Millisecond)
	m := apiLine.FindStringSubmatch(stderr.String())
	require.NotNil(t, m, stderr.String())
	return m[1], stderr
}

// get sends GET path to addr with token (none when empty) and returns the
// status code.
func get(t *testing.T, addr, path, token string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://"+addr+path, nil)
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp.StatusCode
}

const runPath = "/v1/namespaces/ns/runs/r1"

func TestStaticTokenAPI(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("first\n"), 0o600))
	addr, _ := startCoordinator(t, append(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", tokenFile))

	require.Equal(t, http.StatusOK, get(t, addr, "/readyz", ""))
	require.Equal(t, http.StatusNotFound, get(t, addr, runPath, "first"), "authorised; run not held")
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, "wrong"))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, ""))

	// A replaced token file takes effect without a restart.
	require.NoError(t, os.WriteFile(tokenFile, []byte("second"), 0o600))
	require.Equal(t, http.StatusNotFound, get(t, addr, runPath, "second"))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, "first"))

	// Without --kube the read API is not served.
	require.Equal(t, http.StatusNotFound, get(t, addr, readPath, "second"))
}

const readPath = names.ReadAPIPrefix + "/namespaces/ns/runs/r1/streams"

func TestStaticTokenFileMustBeReadable(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))
	for _, f := range []string{empty, filepath.Join(t.TempDir(), "missing")} {
		var stderr syncBuffer
		code := run(context.Background(), append(baseArgs, "--api-listen", "127.0.0.1:0", "--api-token-file", f),
			noEnv, &stderr, storeOf(objstore.NewMem()))
		require.Equal(t, exitUsage, code, f)
		require.Contains(t, stderr.String(), "--api-token-file", f)
	}
}

// TestKubeMode runs the coordinator against a test API server: the API
// becomes ready once the Run cache has synced and the replica's Lease is
// written, and accepts only the operator's service account. The Lease is
// deleted when the coordinator exits.
func TestKubeMode(t *testing.T) {
	cfg, c := envtest.Start(t)
	ctx := t.Context()
	operatorSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: names.OperatorName, Namespace: names.SystemNamespace}}
	other := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: names.SystemNamespace}}
	brokerSA := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: names.BrokerName, Namespace: names.SystemNamespace}}
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	require.NoError(t, c.Create(ctx, operatorSA))
	require.NoError(t, c.Create(ctx, other))
	require.NoError(t, c.Create(ctx, brokerSA))

	leaseKey := types.NamespacedName{Namespace: names.SystemNamespace, Name: "coordinator-0"}
	t.Cleanup(func() { // after the coordinator has exited
		err := c.Get(context.Background(), leaseKey, &coordinationv1.Lease{})
		require.True(t, apierrors.IsNotFound(err), "Lease left behind: %v", err)
	})
	addr, stderr := startCoordinatorEnv(t, []string{"--kube", "--kubeconfig", envtest.WriteKubeconfig(t, cfg),
		"--listen", "127.0.0.1:0", "--api-listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0", "--s3-bucket", "b", "--plaintext"}, kubeEnv)
	require.Eventually(t, func() bool { return get(t, addr, "/readyz", "") == http.StatusOK },
		15*time.Second, 20*time.Millisecond, stderr.String())
	var lease coordinationv1.Lease
	require.NoError(t, c.Get(ctx, leaseKey, &lease))
	require.Equal(t, "10.1.2.3:0", lease.Annotations[names.AnnotationShimAddr], "POD_IP and the port of --listen")
	require.Equal(t, "10.1.2.3:0", lease.Annotations[names.AnnotationAPIAddr])
	require.Equal(t, types.UID("uid-0"), lease.OwnerReferences[0].UID)

	require.Equal(t, http.StatusNotFound, get(t, addr, runPath, saToken(t, c, operatorSA)))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, saToken(t, c, other)))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, runPath, "garbage"))

	// The read API is served beside it; RBAC grants the operator no
	// streams.
	require.Equal(t, http.StatusForbidden, get(t, addr, readPath, saToken(t, c, operatorSA)))
	require.Equal(t, http.StatusUnauthorized, get(t, addr, readPath, "garbage"))
	require.Equal(t, http.StatusBadRequest, get(t, addr, names.ReadAPIPrefix+"/namespaces/a%2fb/runs/r1/streams", ""))

	// History: run records from the operator alone, mints from the
	// broker alone.
	const mints = `[{"ts":"2026-12-10T08:00:00Z","run":"r","outcome":"ok"}]`
	require.Equal(t, http.StatusNoContent, postBody(t, addr, coordapi.HistoryRunsPath, saToken(t, c, operatorSA), testRecord))
	require.Equal(t, http.StatusForbidden, postBody(t, addr, coordapi.HistoryMintsPath, saToken(t, c, operatorSA), mints))
	require.Equal(t, http.StatusNoContent, postBody(t, addr, coordapi.HistoryMintsPath, saToken(t, c, brokerSA), mints))
	require.Equal(t, http.StatusForbidden, postBody(t, addr, coordapi.HistoryRunsPath, saToken(t, c, brokerSA), testRecord))
	require.Equal(t, http.StatusForbidden, postBody(t, addr, coordapi.HistoryRunsPath, saToken(t, c, other), testRecord))
	require.Equal(t, http.StatusUnauthorized, postBody(t, addr, coordapi.HistoryMintsPath, "garbage", mints))
}

// saToken issues a token of sa for the coordinator's audience.
func saToken(t *testing.T, c client.Client, sa *corev1.ServiceAccount) string {
	t.Helper()
	tr := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
		Audiences: []string{names.TokenAudience}, ExpirationSeconds: ptr.To[int64](3600),
	}}
	require.NoError(t, c.SubResource("token").Create(t.Context(), sa, tr))
	return tr.Status.Token
}

// TestKubeAPILimits: the client-side limit of Kubernetes API requests
// defaults far above client-go's 5/s, and is set by flags.
func TestKubeAPILimits(t *testing.T) {
	c, err := parseFlags(baseArgs, noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, float64(100), c.kubeQPS)
	require.Equal(t, 200, c.kubeBurst)

	c, err = parseFlags(append(slices.Clone(baseArgs), "--kube-api-qps", "50", "--kube-api-burst", "75"), noEnv, io.Discard)
	require.NoError(t, err)
	require.Equal(t, float64(50), c.kubeQPS)
	require.Equal(t, 75, c.kubeBurst)

	for _, bad := range [][]string{{"--kube-api-qps", "0"}, {"--kube-api-burst", "0"}} {
		_, err = parseFlags(append(slices.Clone(baseArgs), bad...), noEnv, io.Discard)
		require.Error(t, err, bad)
	}
}

// TestLeaseClientHasItsOwnLimiter: the config the HELLO clients are made
// from carries a rate limiter that is used up (one token per 1000 s, taken
// here); every client made from that config waits on that very limiter
// (rest.Config.RateLimiter is shared, not copied, by the clients made
// from it). The membership still renews every time: its client does not
// wait on that limiter.
func TestLeaseClientHasItsOwnLimiter(t *testing.T) {
	cfg, c := envtest.Start(t)
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	conf, err := parseFlags([]string{"--kube", "--s3-bucket", "b", "--plaintext"}, kubeEnv, io.Discard)
	require.NoError(t, err)

	shared := rest.CopyConfig(cfg)
	shared.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(0.001, 1)
	require.True(t, shared.RateLimiter.TryAccept(), "the only token")

	members, err := leaseMembers(shared, envtest.Scheme, conf)
	require.NoError(t, err)
	start := time.Now()
	for range 5 {
		require.NoError(t, members.Tick(t.Context()))
	}
	require.Less(t, time.Since(start), 5*time.Second)
	require.NotEmpty(t, members.View().Members())
	require.False(t, shared.RateLimiter.TryAccept(), "the shared limiter was not refilled")
}

// TestReadAuthorizerHasItsOwnLimiter: the stream authorizer of the read
// API reviews tokens through a client and a rate limiter of its own
// (kube.ReadAccessConfig: 20/s, burst 40). With the limiter of the HELLO
// clients used up it still answers, and it leaves that limiter alone: a
// flood of readers cannot queue the HELLO authentication of any tenant.
func TestReadAuthorizerHasItsOwnLimiter(t *testing.T) {
	cfg, _ := envtest.Start(t)
	shared := rest.CopyConfig(cfg)
	shared.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(0.001, 1)
	require.True(t, shared.RateLimiter.TryAccept(), "the only token")

	own := kube.ReadAccessConfig(shared)
	require.NotSame(t, shared.RateLimiter, own.RateLimiter)
	require.Equal(t, float32(20), own.QPS)
	require.Equal(t, 40, own.Burst)
	require.Equal(t, float32(20), own.RateLimiter.QPS())

	access, err := newAccess(shared, envtest.Scheme)
	require.NoError(t, err)
	authz := access.Streams()
	start := time.Now()
	for i := range 5 {
		require.ErrorIs(t, authz(t.Context(), fmt.Sprintf("garbage-%d", i), "team-a", "r1"), readapi.ErrUnauthenticated)
	}
	require.Less(t, time.Since(start), 5*time.Second)
	require.False(t, shared.RateLimiter.TryAccept(), "the shared limiter was not used or refilled")
}
