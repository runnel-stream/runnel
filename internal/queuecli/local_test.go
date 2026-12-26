package queuecli

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/names"
)

// fakeOpener hands out forwards to addrs in turn, the last one again.
type fakeOpener struct {
	mu    sync.Mutex
	addrs []string
	err   error
	done  []chan struct{} // of the forwards opened
	stops int
	host  string // the API server of the config it was made with
}

func (f *fakeOpener) Open(context.Context) (consolecli.Forward, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return consolecli.Forward{}, f.err
	}
	done := make(chan struct{})
	addr := f.addrs[min(len(f.done), len(f.addrs)-1)]
	f.done = append(f.done, done)
	return consolecli.Forward{Addr: addr, Done: done, Stop: func() { f.mu.Lock(); f.stops++; f.mu.Unlock() }}, nil
}

// localWorld is a home of the test's own with a local kubeconfig, whose API
// server publishes the coordinator's CA and mints tokens, and a coordinator
// serving the queue API of realEnv over TLS.
type localWorld struct {
	*realEnv
	kubeconfig string
	kube       string // the API server's URL
	coord      *httptest.Server
	opener     *fakeOpener
	mu         sync.Mutex
	calls      []string // method path of each request of the API server
	minted     []string // the TokenRequests, encoded
	bundle     string
}

func newLocalWorld(t *testing.T) *localWorld {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "xdg"))
	t.Setenv("KUBECONFIG", filepath.Join(home, "absent"))
	w := &localWorld{realEnv: newRealEnv(t)}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{names.CoordinatorServerName},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	w.bundle = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	w.coord = httptest.NewUnstartedServer(w.srv.Config.Handler)
	w.coord.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	w.coord.StartTLS()
	t.Cleanup(w.coord.Close)
	w.opener = &fakeOpener{addrs: []string{w.coord.Listener.Addr().String()}}

	kube := httptest.NewServer(http.HandlerFunc(w.api))
	t.Cleanup(kube.Close)
	w.kube = kube.URL
	w.kubeconfig, err = local.KubeconfigPath()
	require.NoError(t, err)
	require.Contains(t, w.kubeconfig, home)
	w.write(t, w.kube)
	return w
}

func (w *localWorld) write(t *testing.T, server string) {
	writeFile(t, w.kubeconfig, `apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "`+server+`"}}]
contexts: [{name: `+local.KubeContext+`, context: {cluster: c}}]
current-context: `+local.KubeContext+`
`)
}

func (w *localWorld) api(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls = append(w.calls, r.Method+" "+r.URL.Path)
	rw.Header().Set("Content-Type", "application/json")
	switch r.Method + " " + r.URL.Path {
	case "GET /api/v1/namespaces/runnel-system/configmaps/runnel-ca":
		_ = json.NewEncoder(rw).Encode(map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "data": map[string]string{"ca.crt": w.bundle}})
	case "POST /api/v1/namespaces/team-a/serviceaccounts/queue-user/token":
		b, _ := io.ReadAll(r.Body) // JSON or protobuf, as client-go likes
		w.minted = append(w.minted, string(b))
		_ = json.NewEncoder(rw).Encode(map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
			"status": map[string]any{"token": testToken}})
	default:
		rw.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(rw).Encode(map[string]any{"apiVersion": "v1", "kind": "Status", "status": "Failure",
			"reason": "NotFound", "message": "not found", "code": 404})
	}
}

func (w *localWorld) sys(stdin string) *sys {
	s := testSys(w.clk, stdin, nil)
	s.forwarder = func(cfg *rest.Config) consolecli.Opener {
		w.opener.host = cfg.Host
		return w.opener
	}
	return s
}

func (w *localWorld) untouched(t *testing.T) {
	t.Helper()
	require.Empty(t, w.calls, "the API server was asked")
	require.Empty(t, w.opener.done, "a forward was opened")
}

var localFlags = []string{"--local", "--namespace", "team-a", "--service-account", "queue-user"}

func TestLocalUsageErrors(t *testing.T) {
	w := newLocalWorld(t)
	for _, c := range []struct {
		flags []string
		want  string
	}{
		{[]string{"--kubeconfig", "kc"}, "--local cannot be combined with --kubeconfig, --context or --coordinator"},
		{[]string{"--context", "c"}, "--local cannot be combined with --kubeconfig, --context or --coordinator"},
		{[]string{"--kubeconfig", "kc", "--context", "c"}, "--local cannot be combined with --kubeconfig, --context or --coordinator"},
		{[]string{"--coordinator", "https://127.0.0.1:1"}, "--local cannot be combined with --kubeconfig, --context or --coordinator"},
		{[]string{"--ca-file", "f"}, "--local gives the coordinator's CA and name"},
		{[]string{"--server-name", "n"}, "--local gives the coordinator's CA and name"},
		{[]string{"--token-file", "f"}, "--token-file"},
	} {
		code, _, errOut := run(w.sys(""), append(append([]string{"queue", "stats", "q1"}, localFlags...), c.flags...)...)
		require.Equal(t, exitUsage, code, "%v: %s", c.flags, errOut)
		require.Contains(t, errOut, c.want)
	}
	code, _, errOut := run(w.sys(""), "queue", "stats", "q1", "--local", "--namespace", "team-a")
	require.Equal(t, exitUsage, code, errOut)
	require.Contains(t, errOut, "give --service-account")
	require.Contains(t, errOut, `"Access" in docs/guide/queues.md`)
	code, _, errOut = run(w.sys(""), "queue", "stats", "q1", "--local", "--service-account", "queue-user")
	require.Equal(t, exitUsage, code, errOut)
	require.Contains(t, errOut, "give --namespace")
	w.untouched(t)
}

func TestLocalKubeconfigRefused(t *testing.T) {
	w := newLocalWorld(t)
	w.write(t, "https://10.0.0.1:6443")
	_, err := w.sys("").resolve(context.Background(), &connFlags{local: true, namespace: "team-a", serviceAccount: "queue-user"})
	require.ErrorContains(t, err, w.kubeconfig)
	require.ErrorContains(t, err, "is not a loopback address")
	code, _, errOut := run(w.sys(""), append([]string{"queue", "stats", "q1"}, localFlags...)...)
	require.Equal(t, exitFailed, code, errOut)
	require.Contains(t, errOut, "loopback")
	w.untouched(t)
}

func TestLocalResolve(t *testing.T) {
	w := newLocalWorld(t)
	s := w.sys("")
	s.root = t.TempDir()
	s.exists = func(string) bool { return true } // --local turns the pod off
	tg, err := s.resolve(context.Background(), &connFlags{local: true, namespace: "team-a", serviceAccount: "queue-user"})
	require.NoError(t, err)
	require.Equal(t, "https://"+w.coord.Listener.Addr().String(), tg.baseURL)
	require.Equal(t, "team-a", tg.namespace)
	require.False(t, tg.fixedToken)
	tok, err := tg.token()
	require.NoError(t, err)
	require.Equal(t, testToken, tok)
	require.Equal(t, w.kube, w.opener.host)
	require.Len(t, w.minted, 1)
	require.Contains(t, w.minted[0], names.TokenAudience)
}

func TestLocalCommand(t *testing.T) {
	w := newLocalWorld(t)
	code, out, errOut := run(w.sys("{\"n\":1}\n"), append([]string{"queue", "push", "q1", "-f", "-"}, localFlags...)...)
	require.Equal(t, exitOK, code, errOut)
	require.Contains(t, out, "pushed 1: 1 created")
	require.Len(t, w.opener.done, 1)
	require.Equal(t, 1, w.opener.stops, "the forward outlived the command")
}

// A forward that ended (the coordinator's pod restarted) is opened again by
// the next connection.
func TestLocalForwardReopens(t *testing.T) {
	w := newLocalWorld(t)
	gone := httptest.NewServer(http.NotFoundHandler())
	w.opener.addrs = []string{gone.Listener.Addr().String(), w.coord.Listener.Addr().String()}
	gone.Close()

	s := w.sys("")
	cf := &connFlags{local: true, namespace: "team-a", serviceAccount: "queue-user"}
	c, _, err := s.connectTo(context.Background(), cf, "q1", nil)
	require.NoError(t, err)
	close(w.opener.done[0])
	_, err = c.cl.Stats(context.Background())
	require.NoError(t, err)
	require.Len(t, w.opener.done, 2)

	// One that does not say it ended, but does not connect, is given up.
	w.opener.done = nil
	c, _, err = s.connectTo(context.Background(), cf, "q1", nil)
	require.NoError(t, err)
	_, err = c.cl.Stats(context.Background())
	require.Error(t, err)
	_, err = c.cl.Stats(context.Background())
	require.NoError(t, err)
}

func TestLocalFailures(t *testing.T) {
	args := append([]string{"queue", "stats", "q1"}, localFlags...)
	t.Run("no forward", func(t *testing.T) {
		w := newLocalWorld(t)
		w.opener.err = errors.New("no ready coordinator pod")
		code, _, errOut := run(w.sys(""), args...)
		require.Equal(t, exitUnreachable, code, errOut)
		require.Contains(t, errOut, "no ready coordinator pod")
	})
	t.Run("no CA", func(t *testing.T) {
		w := newLocalWorld(t)
		w.bundle = ""
		code, _, errOut := run(w.sys(""), args...)
		require.Equal(t, exitUnreachable, code, errOut)
		require.Contains(t, errOut, "runnel-system/runnel-ca")
	})
	t.Run("no service account", func(t *testing.T) {
		w := newLocalWorld(t)
		code, _, errOut := run(w.sys(""), "queue", "stats", "q1", "--local", "--namespace", "team-a", "--service-account", "nobody")
		require.Equal(t, exitUnreachable, code, errOut)
		require.Contains(t, errOut, "team-a/nobody")
		require.Contains(t, errOut, `"Access" in docs/guide/queues.md`)
		require.Equal(t, len(w.opener.done), w.opener.stops)
	})
	t.Run("another certificate", func(t *testing.T) {
		w := newLocalWorld(t)
		w.bundle = selfSigned(t)
		code, _, errOut := run(w.sys(""), args...)
		require.Equal(t, exitUnreachable, code, errOut)
		require.Contains(t, strings.ToLower(errOut), "certificate")
	})
}
