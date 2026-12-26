package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/test/envtest"
)

// syncBuffer is a bytes.Buffer safe for the server's goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestFlagDefaults(t *testing.T) {
	c, err := parseFlags([]string{"--tls-dir", "/tls"}, io.Discard)
	require.NoError(t, err)
	require.Equal(t, ":8443", c.listen)
	require.Equal(t, ":9090", c.metrics)
	require.Equal(t, "/tls", c.tlsDir)
	require.False(t, c.plaintext)
	require.Empty(t, c.kubeconfig)
	require.Equal(t, 64, c.maxInFlight)
	require.Empty(t, c.coordinatorURL, "no run history unless asked")
	require.Equal(t, names.BrokerCoordinatorTokenFile, c.coordinatorTokenFile)
	require.Equal(t, names.BrokerCAFile, c.caFile)

	c, err = parseFlags([]string{"--plaintext", "--listen", "127.0.0.1:0", "--metrics", "", "--max-in-flight", "8"}, io.Discard)
	require.NoError(t, err)
	require.True(t, c.plaintext)
	require.Equal(t, "127.0.0.1:0", c.listen)
	require.Empty(t, c.metrics)
	require.Equal(t, 8, c.maxInFlight)
}

func TestFlagErrorsExitUsage(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"neither tls nor plaintext": {nil, "--tls-dir"},
		"both":                      {[]string{"--tls-dir", "/tls", "--plaintext"}, "--plaintext"},
		"no listen":                 {[]string{"--plaintext", "--listen", ""}, "--listen"},
		"zero in flight":            {[]string{"--plaintext", "--max-in-flight", "0"}, "--max-in-flight"},
		"bad qps":                   {[]string{"--plaintext", "--kube-api-qps", "0"}, "--kube-api-qps"},
		"arguments":                 {[]string{"--plaintext", "extra"}, "unexpected"},
		"tls dir without a pair":    {[]string{"--tls-dir", "/nonexistent"}, "--tls-dir"},
		"coordinator not a URL":     {[]string{"--plaintext", "--coordinator-url", "runnel-coordinator:8045"}, "--coordinator-url"},
		"coordinator with a path":   {[]string{"--plaintext", "--coordinator-url", "https://c:8045/v1"}, "--coordinator-url"},
		"coordinator without token": {[]string{"--plaintext", "--coordinator-url", "https://c:8045", "--coordinator-token-file", ""}, "--coordinator-token-file"},
	} {
		var stderr bytes.Buffer
		require.Equal(t, exitUsage, run(context.Background(), tc.args, &stderr), name)
		require.Contains(t, stderr.String(), tc.want, name)
	}
}

// The server bounds what a slow or hostile client can hold: headers, the
// whole request, the response (beyond the 30 s a source may take), idle
// connections and header size.
func TestServerHardening(t *testing.T) {
	s := newServer(http.NotFoundHandler())
	require.Equal(t, 10*time.Second, s.ReadHeaderTimeout)
	require.Equal(t, 15*time.Second, s.ReadTimeout)
	require.Equal(t, 45*time.Second, s.WriteTimeout)
	require.Greater(t, s.WriteTimeout, mintTimeout)
	require.Greater(t, mintTimeout, 30*time.Second)
	require.Equal(t, 2*time.Minute, s.IdleTimeout)
	require.Equal(t, 16<<10, s.MaxHeaderBytes)
}

// At most n mints are served at once (each unauthenticated request costs a
// TokenReview); more are answered 503 at once. /healthz is not counted.
func TestInFlightLimit(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 4)
	h := limitInFlight(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/mint" {
			entered <- struct{}{}
			<-release
		}
		w.WriteHeader(http.StatusOK)
	}), 2)
	srv := &http.Server{Handler: h}
	addr := listen(t, srv)
	post := func() int {
		resp, err := http.Post("http://"+addr+"/v1/mint", "application/json", strings.NewReader(`{"kind":"aws"}`))
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	codes := make(chan int, 2)
	for range 2 {
		go func() { codes <- post() }()
	}
	<-entered
	<-entered
	resp, err := http.Post("http://"+addr+"/v1/mint", "application/json", strings.NewReader(`{"kind":"aws"}`))
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("Retry-After"))
	require.Contains(t, string(body), "busy")
	hz, err := http.Get("http://" + addr + "/healthz")
	require.NoError(t, err)
	_ = hz.Body.Close()
	require.Equal(t, http.StatusOK, hz.StatusCode, "healthz is not held back")
	close(release)
	require.Equal(t, http.StatusOK, <-codes)
	require.Equal(t, http.StatusOK, <-codes)
	require.Equal(t, http.StatusOK, post(), "a slot is free again")
}

func listen(t *testing.T, srv *http.Server) string {
	t.Helper()
	l, err := netListen("127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return l.Addr().String()
}

// start runs the broker against an envtest API server and returns the
// addresses it serves mints and metrics on, and its stderr.
func start(t *testing.T, args []string) (mintAddr, metricsAddr string, stderr *syncBuffer) {
	t.Helper()
	cfg, _ := envtest.Start(t)
	restConfig = func(string, float32, int) (*rest.Config, error) { return rest.CopyConfig(cfg), nil }
	t.Cleanup(func() { restConfig = defaultRESTConfig })
	stderr = &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- run(ctx, args, stderr) }()
	t.Cleanup(func() {
		cancel()
		select {
		case code := <-done:
			require.Equal(t, exitOK, code, stderr.String())
		case <-time.After(15 * time.Second):
			t.Error("broker did not shut down")
		}
	})
	mintLine := regexp.MustCompile(`serving mints on (\S+)`)
	metricsLine := regexp.MustCompile(`metrics on (\S+)`)
	require.Eventually(t, func() bool {
		select {
		case code := <-done:
			done <- code
			return true
		default:
		}
		return mintLine.MatchString(stderr.String()) && metricsLine.MatchString(stderr.String())
	}, 15*time.Second, 5*time.Millisecond)
	m := mintLine.FindStringSubmatch(stderr.String())
	require.NotNil(t, m, stderr.String())
	mm := metricsLine.FindStringSubmatch(stderr.String())
	require.NotNil(t, mm, stderr.String())
	return m[1], mm[1], stderr
}

// The broker starts with the serving certificate the operator issues and
// serves /healthz over TLS under the broker's Service name; a mint with a
// token the API server does not accept is refused 401 and counted on the
// metrics endpoint.
func TestStartsServesHealthzOverTLS(t *testing.T) {
	st, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames(), BrokerDNSNames: pki.BrokerDNSNames()})
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSCertKey), st.BrokerLeaf.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, names.TLSKeyKey), st.BrokerLeaf.KeyPEM, 0o600))

	addr, metrics, stderr := start(t, []string{"--tls-dir", dir, "--listen", "127.0.0.1:0", "--metrics", "127.0.0.1:0"})
	pool, err := pki.Pool(st.Bundle())
	require.NoError(t, err)
	c := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.BrokerName + "." + names.SystemNamespace + ".svc"}}}
	resp, err := c.Get("https://" + addr + "/healthz")
	require.NoError(t, err, stderr.String())
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "ok\n", string(body))

	req, err := http.NewRequest(http.MethodPost, "https://"+addr+"/v1/mint", strings.NewReader(`{"kind":"aws"}`))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer not-a-token")
	resp, err = c.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode, stderr.String())

	mresp, err := http.Get("http://" + metrics + names.MetricsPath)
	require.NoError(t, err)
	mbody, _ := io.ReadAll(mresp.Body)
	_ = mresp.Body.Close()
	require.Contains(t, string(mbody), `runnel_broker_mints_total{`)
	require.Contains(t, string(mbody), `outcome="refused"`)
	require.Contains(t, stderr.String(), "credential mint run=- node=- credential=- kind=aws")
}

// With --plaintext the broker serves HTTP (tests only, with the operator's
// --tls=false).
func TestStartsPlaintext(t *testing.T) {
	addr, _, stderr := start(t, []string{"--plaintext", "--listen", "127.0.0.1:0", "--metrics", "127.0.0.1:0"})
	resp, err := http.Get("http://" + addr + "/healthz")
	require.NoError(t, err, stderr.String())
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// The coordinator's certificate is checked under the URL's host; http
// has no TLS.
func TestCoordinatorTLS(t *testing.T) {
	require.Nil(t, coordinatorTLS("http://runnel-coordinator.runnel-system.svc:8045", names.BrokerCAFile))
	cfg, err := coordinatorTLS("https://runnel-coordinator.runnel-system.svc:8045", "")()
	require.NoError(t, err)
	require.Equal(t, "runnel-coordinator.runnel-system.svc", cfg.ServerName)
	require.Nil(t, cfg.RootCAs, "the system's roots")
	_, err = coordinatorTLS("https://runnel-coordinator.runnel-system.svc:8045", "/nonexistent/ca.crt")()
	require.ErrorContains(t, err, "CA bundle")
}
