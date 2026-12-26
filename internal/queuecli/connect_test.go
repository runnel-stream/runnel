package queuecli

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/test/envtest"
)

// selfSigned is a PEM certificate.
func selfSigned(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// podSys is a sys inside a pod whose token file, under root, holds tok.
func podSys(t *testing.T, tok string, env map[string]string) (*sys, string) {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, filepath.FromSlash(names.TokenFile))
	writeFile(t, path, tok+"\n")
	s := testSys(newFakeClock(), "", env)
	s.root, s.exists = root, fileExists
	return s, path
}

func TestInPodDiscovery(t *testing.T) {
	ca := filepath.Join(t.TempDir(), "ca.crt")
	writeFile(t, ca, selfSigned(t))
	env := map[string]string{names.EnvServerName: "runnel-coordinator.runnel-system.svc", names.EnvCAFile: ca,
		names.EnvCoordinatorAddr: "10.0.0.1:7000"}
	tok := jwt(map[string]any{"sub": "system:serviceaccount:other:sa", "kubernetes.io": map[string]any{"namespace": "team-b"}})
	s, path := podSys(t, tok, env)

	tg, err := s.resolve(context.Background(), &connFlags{})
	require.NoError(t, err)
	require.Equal(t, "https://runnel-coordinator.runnel-system.svc:8045", tg.baseURL)
	require.Equal(t, "team-b", tg.namespace)
	got, err := tg.token()
	require.NoError(t, err)
	require.Equal(t, tok, got)
	// The token rotates: it is read again for every request.
	writeFile(t, path, "rotated")
	got, err = tg.token()
	require.NoError(t, err)
	require.Equal(t, "rotated", got)
	cfg, err := tg.tlsConfig()
	require.NoError(t, err)
	require.Equal(t, "runnel-coordinator.runnel-system.svc", cfg.ServerName)
	require.NotNil(t, cfg.RootCAs)

	// --namespace names another namespace; the rest still comes from the pod.
	writeFile(t, path, tok)
	tg, err = s.resolve(context.Background(), &connFlags{namespace: "team-c"})
	require.NoError(t, err)
	require.Equal(t, "team-c", tg.namespace)
	require.Equal(t, "https://runnel-coordinator.runnel-system.svc:8045", tg.baseURL)

	// A token naming its namespace only in its subject.
	writeFile(t, path, jwt(map[string]any{"sub": "system:serviceaccount:team-d:pusher"}))
	tg, err = s.resolve(context.Background(), &connFlags{})
	require.NoError(t, err)
	require.Equal(t, "team-d", tg.namespace)

	// A connection flag turns the pod off.
	_, err = s.resolve(context.Background(), &connFlags{tokenFile: path})
	require.ErrorContains(t, err, "no coordinator")
}

func TestInPodPlaintext(t *testing.T) {
	tok := jwt(map[string]any{"kubernetes.io": map[string]any{"namespace": "team-a"}})
	s, _ := podSys(t, tok, map[string]string{names.EnvCoordinatorAddr: "runnel-coordinator.runnel-system.svc:7000"})
	tg, err := s.resolve(context.Background(), &connFlags{})
	require.NoError(t, err)
	require.Equal(t, "http://runnel-coordinator.runnel-system.svc:8045", tg.baseURL)
	require.Equal(t, "team-a", tg.namespace)
	require.Nil(t, tg.tlsConfig)

	// Without the coordinator's address there is nothing to reach.
	s, _ = podSys(t, tok, nil)
	_, err = s.resolve(context.Background(), &connFlags{})
	require.ErrorContains(t, err, names.EnvCoordinatorAddr)
}

func TestMintedTokenNeedsBothFlags(t *testing.T) {
	var mu sync.Mutex
	var opened []string
	s := testSys(newFakeClock(), "{}\n", nil)
	s.readFile = func(p string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		opened = append(opened, p)
		return nil, nil
	}
	s.exists = func(p string) bool {
		mu.Lock()
		defer mu.Unlock()
		opened = append(opened, p)
		return true
	}
	for _, flags := range [][]string{
		{"--kubeconfig", "kc", "--service-account", "sa"},
		{"--context", "c", "--service-account", "sa"},
		{"--kubeconfig", "kc", "--context", "c"},
		{"--service-account", "sa"},
		{"--kubeconfig", "kc", "--context", "c", "--service-account", "sa", "--token-file", "t"},
	} {
		for _, cmd := range [][]string{{"queue", "push", "q1", "-f", "-"}, {"queue", "stats", "q1"}, {"queue", "drop", "q1", queue.ItemID("x")}} {
			args := append(append(append([]string{}, cmd...), flags...), "--namespace", "team-a", "--coordinator", "http://127.0.0.1:1")
			code, _, errOut := run(s, args...)
			require.Equal(t, exitUsage, code, "%v: %s", args, errOut)
		}
	}
	require.Empty(t, opened)
}

// claims are the claims of a JWT, unverified.
func claims(t *testing.T, tok string) map[string]any {
	t.Helper()
	parts := strings.Split(tok, ".")
	require.Len(t, parts, 3)
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	var c map[string]any
	require.NoError(t, json.Unmarshal(b, &c))
	return c
}

func TestMintsTokenThroughNamedContext(t *testing.T) {
	cfg, k := envtest.Start(t)
	ctx := context.Background()
	const ns, sa = "team-a", "queue-user"
	require.NoError(t, k.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	require.NoError(t, k.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: sa, Namespace: ns}}))
	kubeconfig := envtest.WriteKubeconfig(t, cfg)
	// The file's current context points at nothing: only the named
	// context may be used.
	kc, err := clientcmd.LoadFromFile(kubeconfig)
	require.NoError(t, err)
	kc.Clusters["bogus"] = &clientcmdapi.Cluster{Server: "https://127.0.0.1:1", InsecureSkipTLSVerify: true}
	kc.AuthInfos["bogus"] = &clientcmdapi.AuthInfo{Token: "bogus"}
	kc.Contexts["bogus"] = &clientcmdapi.Context{Cluster: "bogus", AuthInfo: "bogus"}
	kc.CurrentContext = "bogus"
	require.NoError(t, clientcmd.WriteToFile(*kc, kubeconfig))

	// A context the file does not have is refused before anything is
	// asked of a cluster.
	s := testSys(newFakeClock(), "", nil)
	_, err = s.newMinter(ctx, kubeconfig, "elsewhere", ns, sa)
	require.ErrorContains(t, err, `no context "elsewhere"`)
	// The current context is truly bogus.
	bogus, err := s.newMinter(ctx, kubeconfig, "bogus", ns, sa)
	require.NoError(t, err)
	_, err = bogus.token()
	require.Error(t, err)

	// The whole way: the token minted through the named context reaches
	// the queue API, which sees the coordinator's audience.
	e := newRealEnv(t)
	var mu sync.Mutex
	var seen []map[string]any
	e.mu.Lock()
	e.authz = func(tok, namespace, q, verb string) error {
		mu.Lock()
		defer mu.Unlock()
		c := claims(t, tok)
		seen = append(seen, c)
		if c["sub"] != "system:serviceaccount:"+ns+":"+sa {
			return queueapi.ErrUnauthenticated
		}
		return nil
	}
	e.mu.Unlock()
	args := []string{"queue", "push", "q1", "-f", "-", "--coordinator", e.srv.URL, "--namespace", ns,
		"--kubeconfig", kubeconfig, "--context", "envtest", "--service-account", sa}
	code, out, errOut := run(testSys(e.clk, "{\"n\":1}\n", nil), args...)
	require.Equal(t, exitOK, code, errOut)
	require.Equal(t, "pushed 1: 1 created, 0 already there, 0 refused, 0 bad lines\n", out)
	mu.Lock()
	require.Len(t, seen, 1)
	require.Equal(t, []any{names.TokenAudience}, seen[0]["aud"])
	require.Equal(t, "runnel-coordinator", names.TokenAudience)
	mu.Unlock()

	// A token near its end is minted again.
	m, err := s.newMinter(ctx, kubeconfig, "envtest", ns, sa)
	require.NoError(t, err)
	first, err := m.token()
	require.NoError(t, err)
	again, err := m.token()
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.NoError(t, s.clock.Sleep(ctx, mintLifetime-mintMargin))
	renewed, err := m.token()
	require.NoError(t, err)
	require.NotEqual(t, first, renewed)
}
