package coordapi

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/wire"
)

const testToken = "s3cret"

// staticAuthz accepts one fixed token.
func staticAuthz(want string) func(context.Context, string) error {
	return func(_ context.Context, tok string) error {
		if subtle.ConstantTimeCompare([]byte(tok), []byte(want)) != 1 {
			return errors.New("invalid token")
		}
		return nil
	}
}

// fakeBackend holds runs keyed "<ns>/<uid>" and records evictions and
// replica failures.
type fakeBackend struct {
	mu       sync.Mutex
	runs     map[string]map[string]coord.NodeStatus
	evicted  []string
	evictErr error          // returned by Release instead of evicting
	ended    []*coord.Ended // the body of each release, nil without one
	failures []replicaFailure
	waiting  map[string]string // why a run keyed like runs waits
}

// replicaFailure is one ReplicaFailed call.
type replicaFailure struct {
	NS, UID, Node           string
	Slot, Attempt, ExitCode int
	Message                 string
	Start                   bool
}

// ReplicaFailed charges every call on a held run's node "par"; node "busy"
// is still connected, slot 99 is out of range, any other node is unknown.
func (b *fakeBackend) ReplicaFailed(_ context.Context, ns, uid, node string, slot, attempt, exitCode int, message string, start bool) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.runs[ns+"/"+uid]; !ok {
		return false, fmt.Errorf("run %s/%s: %w", ns, uid, coord.ErrNotFound)
	}
	switch {
	case node == "full":
		return false, fmt.Errorf("run %s/%s: %w", ns, uid, coord.ErrNoRoom)
	case node == "busy":
		return false, fmt.Errorf("slot %d: %w", slot, coord.ErrReplicaConnected)
	case node != "par":
		return false, fmt.Errorf("node %s: %w", node, coord.ErrNotFound)
	case slot == 99:
		return false, fmt.Errorf("slot %d: %w", slot, coord.ErrInvalid)
	}
	b.failures = append(b.failures, replicaFailure{ns, uid, node, slot, attempt, exitCode, message, start})
	return exitCode != 0, nil
}

func (b *fakeBackend) replicaFailures() []replicaFailure {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]replicaFailure(nil), b.failures...)
}

func (b *fakeBackend) RunStatus(ns, uid string) (map[string]coord.NodeStatus, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	nodes, ok := b.runs[ns+"/"+uid]
	return nodes, ok
}

func (b *fakeBackend) RunWaiting(ns, uid string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.waiting[ns+"/"+uid]
}

func (b *fakeBackend) Release(_ context.Context, ns, uid string, e *coord.Ended) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.evictErr != nil {
		return b.evictErr
	}
	b.evicted = append(b.evicted, ns+"/"+uid)
	b.ended = append(b.ended, e)
	delete(b.runs, ns+"/"+uid)
	return nil
}

var sampleNodes = map[string]coord.NodeStatus{
	"src": {
		Attempt: 2, Connected: true, InputPosition: 7,
		LastError:      &wire.ErrorMsg{Kind: wire.KindExit, ExitCode: 3},
		Ports:          []coord.PortStatus{{Name: "output", Durable: 10, Released: 4, Sealed: true, Trimmed: 2}},
		LastCheckpoint: time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC),
	},
	"sink": {Attempt: 1, Done: true, InputError: "boom"},
}

func newServer(t *testing.T, authz func(context.Context, string) error) (*httptest.Server, *fakeBackend) {
	t.Helper()
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	srv := httptest.NewServer(NewHandler(b, authz, nil))
	t.Cleanup(srv.Close)
	return srv, b
}

func do(t *testing.T, method, url, token string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	require.NoError(t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, string(body)
}

func TestGetRunStatus(t *testing.T) {
	srv, _ := newServer(t, staticAuthz(testToken))
	resp, body := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))

	var raw map[string]map[string]map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &raw))
	src := raw["nodes"]["src"]
	for _, k := range []string{"attempt", "connected", "done", "lastError", "ports", "inputPosition", "inputError", "lastCheckpoint"} {
		require.Contains(t, src, k)
	}
	port := src["ports"].([]any)[0].(map[string]any)
	for _, k := range []string{"name", "durable", "released", "sealed", "trimmed"} {
		require.Contains(t, port, k)
	}
	require.NotContains(t, raw["nodes"]["sink"], "lastCheckpoint", "omitted when zero")

	var st RunStatus
	require.NoError(t, json.Unmarshal([]byte(body), &st))
	require.Equal(t, sampleNodes, st.Nodes)
}

func TestGetUnknownRun(t *testing.T) {
	srv, _ := newServer(t, staticAuthz(testToken))
	resp, _ := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/other", testToken)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// TestWaitingRun: a run that waits for room is not held, for a caller that
// knows Waiting and for one that reads the status code alone.
func TestWaitingRun(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	b.waiting = map[string]string{"ns/w": "waiting for room"}
	resp, _ := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/w", testToken)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	st, found, err := c.RunStatus(context.Background(), "ns", "w")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, RunStatus{Waiting: "waiting for room"}, st)
	st, found, err = c.RunStatus(context.Background(), "ns", "other")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, RunStatus{}, st)
}

func TestDeleteRun(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	resp, _ := do(t, http.MethodDelete, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	resp, _ = do(t, http.MethodDelete, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusNoContent, resp.StatusCode, "idempotent")
	require.Equal(t, []string{"ns/r1", "ns/r1"}, b.evicted)
}

func TestDeleteUnfinished(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	b.evictErr = context.DeadlineExceeded
	resp, _ := do(t, http.MethodDelete, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	err := c.Evict(context.Background(), "ns", "r1", nil)
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

func TestUnauthorized(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	for _, tc := range []struct {
		name, method, header string
	}{
		{"missing", http.MethodGet, ""},
		{"wrong", http.MethodGet, "Bearer nope"},
		{"not bearer", http.MethodGet, "Basic " + testToken},
		{"empty bearer", http.MethodGet, "Bearer "},
		{"delete wrong", http.MethodDelete, "Bearer nope"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, srv.URL+"/v1/namespaces/ns/runs/r1", nil)
			require.NoError(t, err)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
		})
	}
	require.Empty(t, b.evicted)
}

func TestAuthzUnavailable(t *testing.T) {
	srv, b := newServer(t, func(context.Context, string) error {
		return fmt.Errorf("token review: %w", coord.ErrUnavailable)
	})
	resp, _ := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	resp, _ = do(t, http.MethodDelete, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Empty(t, b.evicted)

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	_, _, err := c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorIs(t, err, coord.ErrUnavailable)
	require.ErrorIs(t, c.Evict(context.Background(), "ns", "r1", nil), coord.ErrUnavailable)
}

func TestUnknownRoute(t *testing.T) {
	srv, _ := newServer(t, staticAuthz(testToken))
	resp, _ := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs", testToken)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = do(t, http.MethodPost, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestClientRoundTrip(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	var reads int
	c := NewClient(srv.URL, func() (string, error) { reads++; return testToken, nil }, nil)
	ctx := context.Background()

	st, found, err := c.RunStatus(ctx, "ns", "r1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, sampleNodes, st.Nodes)

	_, found, err = c.RunStatus(ctx, "ns", "other")
	require.NoError(t, err)
	require.False(t, found)

	require.NoError(t, c.Evict(ctx, "ns", "r1", nil))
	require.Equal(t, []string{"ns/r1"}, b.evicted)
	_, found, err = c.RunStatus(ctx, "ns", "r1")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, 4, reads, "token read per request")
}

func TestClientErrors(t *testing.T) {
	srv, _ := newServer(t, staticAuthz(testToken))
	ctx := context.Background()

	bad := NewClient(srv.URL, func() (string, error) { return "nope", nil }, nil)
	_, _, err := bad.RunStatus(ctx, "ns", "r1")
	require.ErrorContains(t, err, "401")
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	require.ErrorContains(t, bad.Evict(ctx, "ns", "r1", nil), "401")

	noToken := NewClient(srv.URL, func() (string, error) { return "", errors.New("no token file") }, nil)
	_, _, err = noToken.RunStatus(ctx, "ns", "r1")
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	require.ErrorContains(t, err, "no token file")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	good := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	_, _, err = good.RunStatus(canceled, "ns", "r1")
	require.ErrorIs(t, err, context.Canceled)
}

func TestClientBoundsResponse(t *testing.T) {
	huge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"nodes":{"a":{"inputError":"`))
		chunk := []byte(strings.Repeat("x", 1<<20))
		for range 9 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
		_, _ = w.Write([]byte(`"}}}`))
	}))
	t.Cleanup(huge.Close)
	c := NewClient(huge.URL, func() (string, error) { return testToken, nil }, nil)
	_, _, err := c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorContains(t, err, "exceeds")
}

func TestClientEscapesPath(t *testing.T) {
	var got string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.EscapedPath()
		http.NotFound(w, r)
	}))
	t.Cleanup(s.Close)
	c := NewClient(s.URL+"/", func() (string, error) { return testToken, nil }, nil)
	_, found, err := c.RunStatus(context.Background(), "n/s", "r 1")
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, "/v1/namespaces/n%2Fs/runs/r%201", got)
}

// blockingBackend's Release waits for its context and records the deadline.
type blockingBackend struct {
	fakeBackend
	deadline chan time.Time
}

func (b *blockingBackend) Release(ctx context.Context, _, _ string, _ *coord.Ended) error {
	d, _ := ctx.Deadline()
	b.deadline <- d
	<-ctx.Done()
	return ctx.Err()
}

// The server bounds the eviction wait below the client's request timeout,
// so the client receives the 503 instead of timing out itself.
func TestDeleteBoundedBelowClientTimeout(t *testing.T) {
	b := &blockingBackend{deadline: make(chan time.Time, 1)}
	srv := httptest.NewServer(NewHandler(b, staticAuthz(testToken), nil))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	began := time.Now()
	go func() {
		done <- NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil).Evict(ctx, "ns", "r1", nil)
	}()
	d := <-b.deadline
	require.False(t, d.IsZero(), "the eviction wait must be bounded")
	require.LessOrEqual(t, d.Sub(began), evictWait+time.Second)
	require.Less(t, evictWait, requestTimeout-time.Second)
	cancel()
	<-done
}

// tlsServer starts the API on 127.0.0.1 over TLS with a serving certificate
// of a fresh pki state, and returns the server and that state's bundle.
func tlsServer(t *testing.T) (*httptest.Server, []byte) {
	t.Helper()
	st := newPKI(t)
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	return serveTLS(t, st, NewHandler(b, staticAuthz(testToken), nil)), st.Bundle()
}

// newPKI returns a fresh pki state whose leaf names the coordinator.
func newPKI(t *testing.T) pki.State {
	t.Helper()
	st, _, err := pki.Step(pki.State{}, pki.Options{DNSNames: pki.CoordinatorDNSNames()})
	require.NoError(t, err)
	return st
}

// serveTLS serves h on 127.0.0.1 over TLS with st's leaf.
func serveTLS(t *testing.T, st pki.State, h http.Handler) *httptest.Server {
	t.Helper()
	cert, err := tls.X509KeyPair(st.Leaf.CertPEM, st.Leaf.KeyPEM)
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	srv.Config.ErrorLog = log.New(io.Discard, "", 0) // refused handshakes are expected
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// trusting returns a tlsConfig for NewClient that trusts bundle under the
// coordinator's server name.
func trusting(t *testing.T, bundle []byte) func() (*tls.Config, error) {
	t.Helper()
	pool, err := pki.Pool(bundle)
	require.NoError(t, err)
	return func() (*tls.Config, error) {
		return &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.CoordinatorServerName}, nil
	}
}

func TestClientOverTLS(t *testing.T) {
	srv, bundle := tlsServer(t)
	require.True(t, strings.HasPrefix(srv.URL, "https://127.0.0.1:"), srv.URL)
	token := func() (string, error) { return testToken, nil }

	// The certificate names the coordinator's Service, not 127.0.0.1: the
	// client verifies it under the fixed server name.
	st, found, err := NewClient(srv.URL, token, trusting(t, bundle)).RunStatus(context.Background(), "ns", "r1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, sampleNodes, st.Nodes)

	// A server whose certificate another CA signed is refused.
	_, otherBundle := tlsServer(t)
	_, _, err = NewClient(srv.URL, token, trusting(t, otherBundle)).RunStatus(context.Background(), "ns", "r1")
	require.Error(t, err)
	require.Contains(t, err.Error(), "certificate")

	// No configuration yet: the request fails, nothing is sent in clear.
	noConfig := func() (*tls.Config, error) { return nil, errors.New("no CA bundle yet") }
	_, _, err = NewClient(srv.URL, token, noConfig).RunStatus(context.Background(), "ns", "r1")
	require.ErrorContains(t, err, "no CA bundle yet")
}

// ownedBy returns an Owner that places every run at apiAddr.
func ownedBy(apiAddr string) Owner {
	return func(string, string) (string, bool, bool) { return apiAddr, false, true }
}

// recordingAuthz accepts testToken and records every token it is given.
type recordingAuthz struct {
	mu   sync.Mutex
	seen []string
}

func (a *recordingAuthz) authz(ctx context.Context, tok string) error {
	a.mu.Lock()
	a.seen = append(a.seen, tok)
	a.mu.Unlock()
	return staticAuthz(testToken)(ctx, tok)
}

func (a *recordingAuthz) tokens() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.seen...)
}

// hostOf returns the host:port of a test server.
func hostOf(srv *httptest.Server) string {
	return strings.TrimPrefix(strings.TrimPrefix(srv.URL, "https://"), "http://")
}

// noFollow sends a request without following redirects.
func noFollow(t *testing.T, method, url, token string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp
}

func TestNonOwnerRedirects(t *testing.T) {
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	// owner runs on the server's goroutines.
	var mu sync.Mutex
	var asked []string
	owner := func(ns, uid string) (string, bool, bool) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, ns+"/"+uid)
		return "10.0.0.7:8045", false, true
	}
	srv := httptest.NewServer(NewHandler(b, staticAuthz(testToken), owner))
	t.Cleanup(srv.Close)

	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		resp := noFollow(t, method, srv.URL+"/v1/namespaces/ns/runs/r1?x=1", testToken)
		require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode, method)
		require.Equal(t, "http://10.0.0.7:8045/v1/namespaces/ns/runs/r1?x=1", resp.Header.Get("Location"), method)
	}
	mu.Lock()
	require.Equal(t, []string{"ns/r1", "ns/r1"}, asked)
	mu.Unlock()
	require.Empty(t, b.evicted, "the backend was used")

	// Ownership is not revealed to a caller who is not authorised.
	resp := noFollow(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/r1", "nope")
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// The owner itself serves.
	self := httptest.NewServer(NewHandler(b, staticAuthz(testToken),
		func(string, string) (string, bool, bool) { return "10.0.0.8:8045", true, true }))
	t.Cleanup(self.Close)
	resp = noFollow(t, http.MethodGet, self.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestMembershipUnknownIs503(t *testing.T) {
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	srv := httptest.NewServer(NewHandler(b, staticAuthz(testToken),
		func(string, string) (string, bool, bool) { return "", false, false }))
	t.Cleanup(srv.Close)
	for _, method := range []string{http.MethodGet, http.MethodDelete} {
		resp := noFollow(t, method, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
		require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, method)
	}
	require.Empty(t, b.evicted)
	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	_, _, err := c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorIs(t, err, coord.ErrUnavailable)
}

func TestClientFollowsOneRedirectUnderTLS(t *testing.T) {
	st := newPKI(t)
	owner := &recordingAuthz{}
	ob := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	ownerSrv := serveTLS(t, st, NewHandler(ob, owner.authz, nil))
	first := &recordingAuthz{}
	firstSrv := serveTLS(t, st, NewHandler(&fakeBackend{}, first.authz, ownedBy(hostOf(ownerSrv))))

	c := NewClient(firstSrv.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	got, found, err := c.RunStatus(context.Background(), "ns", "r1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, sampleNodes, got.Nodes)
	require.NoError(t, c.Evict(context.Background(), "ns", "r1", nil))
	require.Equal(t, []string{"ns/r1"}, ob.evicted, "DELETE followed as DELETE")
	require.Equal(t, []string{testToken, testToken}, first.tokens())
	require.Equal(t, []string{testToken, testToken}, owner.tokens(), "the token arrives at the owner")

	// The Location uses the scheme of the request.
	hc := &http.Client{
		Transport: &http.Transport{TLSClientConfig: mustTLS(t, trusting(t, st.Bundle()))},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	req, err := http.NewRequest(http.MethodGet, firstSrv.URL+"/v1/namespaces/ns/runs/r1", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := hc.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
	require.Equal(t, "https://"+hostOf(ownerSrv)+"/v1/namespaces/ns/runs/r1", resp.Header.Get("Location"))

	// A second redirect is not followed.
	loopSrv := serveTLS(t, st, NewHandler(&fakeBackend{}, staticAuthz(testToken), ownedBy(hostOf(firstSrv))))
	c = NewClient(loopSrv.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	_, _, err = c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorContains(t, err, "redirect")
}

func mustTLS(t *testing.T, f func() (*tls.Config, error)) *tls.Config {
	t.Helper()
	cfg, err := f()
	require.NoError(t, err)
	return cfg
}

func TestClientRefusesRedirectWithoutTLS(t *testing.T) {
	target := &recordingAuthz{}
	targetSrv := httptest.NewServer(NewHandler(&fakeBackend{}, target.authz, nil))
	t.Cleanup(targetSrv.Close)
	srv := httptest.NewServer(NewHandler(&fakeBackend{}, staticAuthz(testToken), ownedBy(hostOf(targetSrv))))
	t.Cleanup(srv.Close)

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	_, _, err := c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorContains(t, err, "redirect")
	require.ErrorContains(t, c.Evict(context.Background(), "ns", "r1", nil), "redirect")
	require.Empty(t, target.tokens(), "the token was sent to the redirect target")
}

func TestClientRefusesNamedHostRedirect(t *testing.T) {
	st := newPKI(t)
	target := &recordingAuthz{}
	targetSrv := serveTLS(t, st, NewHandler(&fakeBackend{}, target.authz, nil))
	_, port, _ := strings.Cut(hostOf(targetSrv), ":")
	srv := serveTLS(t, st, NewHandler(&fakeBackend{}, staticAuthz(testToken), ownedBy("localhost:"+port)))

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	_, _, err := c.RunStatus(context.Background(), "ns", "r1")
	require.ErrorContains(t, err, "redirect")
	require.Empty(t, target.tokens(), "the token was sent to the redirect target")
}

const parFailures = "/v1/namespaces/ns/runs/r1/nodes/par/replica-failures"

// post sends body to url with token, without following redirects.
func post(t *testing.T, url, token, body string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, string(data)
}

func TestReplicaFailedRoute(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	resp, body := post(t, srv.URL+parFailures, testToken, `{"slot":1,"attempt":2,"exitCode":137,"message":"OOMKilled"}`)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	require.JSONEq(t, `{"charged":true}`, body)
	resp, body = post(t, srv.URL+parFailures, testToken, `{"slot":0,"attempt":1,"exitCode":0,"message":""}`)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.JSONEq(t, `{"charged":false}`, body)
	require.Equal(t, []replicaFailure{
		{"ns", "r1", "par", 1, 2, 137, "OOMKilled", false},
		{"ns", "r1", "par", 0, 1, 0, "", false},
	}, b.replicaFailures())
}

func TestReplicaFailedRouteErrors(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	good := `{"slot":0,"attempt":1,"exitCode":137,"message":"OOMKilled"}`
	for name, tc := range map[string]struct {
		path, token, body string
		want              int
	}{
		"wrong token":       {parFailures, "nope", good, http.StatusUnauthorized},
		"no token":          {parFailures, "", good, http.StatusUnauthorized},
		"unknown node":      {"/v1/namespaces/ns/runs/r1/nodes/nope/replica-failures", testToken, good, http.StatusNotFound},
		"unknown run":       {"/v1/namespaces/ns/runs/other/nodes/par/replica-failures", testToken, good, http.StatusNotFound},
		"still connected":   {"/v1/namespaces/ns/runs/r1/nodes/busy/replica-failures", testToken, good, http.StatusConflict},
		"slot out of range": {parFailures, testToken, `{"slot":99,"attempt":1,"exitCode":1}`, http.StatusBadRequest},
		"negative slot":     {parFailures, testToken, `{"slot":-1,"attempt":1,"exitCode":1}`, http.StatusBadRequest},
		"attempt 0":         {parFailures, testToken, `{"slot":0,"attempt":0,"exitCode":1}`, http.StatusBadRequest},
		"malformed":         {parFailures, testToken, `{"slot":`, http.StatusBadRequest},
		"unknown field":     {parFailures, testToken, `{"slot":0,"attempt":1,"pod":"x"}`, http.StatusBadRequest},
		"trailing data":     {parFailures, testToken, good + `{}`, http.StatusBadRequest},
		"too large":         {parFailures, testToken, `{"slot":0,"attempt":1,"message":"` + strings.Repeat("x", 16<<10) + `"}`, http.StatusBadRequest},
	} {
		resp, body := post(t, srv.URL+tc.path, tc.token, tc.body)
		require.Equal(t, tc.want, resp.StatusCode, "%s: %s", name, body)
	}
	require.Empty(t, b.replicaFailures())
	resp, _ := do(t, http.MethodGet, srv.URL+parFailures, testToken)
	require.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

func TestReplicaFailedRouteRedirects(t *testing.T) {
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	srv := httptest.NewServer(NewHandler(b, staticAuthz(testToken), ownedBy("10.0.0.7:8045")))
	t.Cleanup(srv.Close)
	resp, _ := post(t, srv.URL+parFailures, testToken, `{"slot":0,"attempt":1,"exitCode":137}`)
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
	require.Equal(t, "http://10.0.0.7:8045"+parFailures, resp.Header.Get("Location"))
	require.Empty(t, b.replicaFailures())

	unknown := httptest.NewServer(NewHandler(b, staticAuthz(testToken),
		func(string, string) (string, bool, bool) { return "", false, false }))
	t.Cleanup(unknown.Close)
	resp, _ = post(t, unknown.URL+parFailures, testToken, `{"slot":0,"attempt":1,"exitCode":137}`)
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Empty(t, b.replicaFailures())
}

func TestClientReplicaFailed(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	ctx := context.Background()
	charged, err := c.ReplicaFailed(ctx, "ns", "r1", "par", 1, 2, 137, "OOMKilled", false)
	require.NoError(t, err)
	require.True(t, charged)
	charged, err = c.ReplicaFailed(ctx, "ns", "r1", "par", 1, 3, 0, "", false)
	require.NoError(t, err)
	require.False(t, charged)
	require.Equal(t, []replicaFailure{{"ns", "r1", "par", 1, 2, 137, "OOMKilled", false}, {"ns", "r1", "par", 1, 3, 0, "", false}}, b.replicaFailures())

	_, err = c.ReplicaFailed(ctx, "ns", "r1", "nope", 0, 1, 1, "", false)
	require.ErrorContains(t, err, "404")
	_, err = c.ReplicaFailed(ctx, "ns", "r1", "busy", 0, 1, 1, "", false)
	require.ErrorContains(t, err, "409")
	require.ErrorIs(t, err, coord.ErrReplicaConnected)
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	_, err = c.ReplicaFailed(ctx, "ns", "r1", "full", 0, 1, 1, "", false)
	require.ErrorContains(t, err, "429")
	require.ErrorIs(t, err, coord.ErrNoRoom)
	require.ErrorIs(t, err, ErrRejected, "not a sign of a sick coordinator")
	require.NotErrorIs(t, err, coord.ErrUnavailable)
	_, err = c.ReplicaFailed(ctx, "ns", "r1", "par", 0, 0, 1, "", false)
	require.ErrorContains(t, err, "400")
	require.NotErrorIs(t, err, coord.ErrReplicaConnected)
}

// TestClientResendsBodyOnRedirect: the one redirect the client follows
// carries the request body again, and the owner acts on it.
func TestClientResendsBodyOnRedirect(t *testing.T) {
	st := newPKI(t)
	ob := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	ownerSrv := serveTLS(t, st, NewHandler(ob, staticAuthz(testToken), nil))
	fb := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": sampleNodes}}
	firstSrv := serveTLS(t, st, NewHandler(fb, staticAuthz(testToken), ownedBy(hostOf(ownerSrv))))
	c := NewClient(firstSrv.URL, func() (string, error) { return testToken, nil }, trusting(t, st.Bundle()))
	charged, err := c.ReplicaFailed(context.Background(), "ns", "r1", "par", 3, 4, 137, "OOMKilled", false)
	require.NoError(t, err)
	require.True(t, charged)
	require.Equal(t, []replicaFailure{{"ns", "r1", "par", 3, 4, 137, "OOMKilled", false}}, ob.replicaFailures())
	require.Empty(t, fb.replicaFailures())
}

// TestReplicaFailedStart: the start field reaches the backend; a body
// without it (an older operator) means start false, and the client leaves
// it out when false, so an older coordinator reads what it read before.
func TestReplicaFailedStart(t *testing.T) {
	srv, b := newServer(t, staticAuthz(testToken))
	resp, body := post(t, srv.URL+parFailures, testToken, `{"slot":1,"attempt":2,"exitCode":93,"message":"exit 93","start":true}`)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	resp, body = post(t, srv.URL+parFailures, testToken, `{"slot":1,"attempt":3,"exitCode":1,"message":"exit 1"}`)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.Equal(t, []replicaFailure{
		{"ns", "r1", "par", 1, 2, 93, "exit 93", true},
		{"ns", "r1", "par", 1, 3, 1, "exit 1", false},
	}, b.replicaFailures())

	var bodies []string
	rec := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		bodies = append(bodies, string(data))
		_, _ = w.Write([]byte(`{"charged":false}`))
	}))
	t.Cleanup(rec.Close)
	c := NewClient(rec.URL, func() (string, error) { return testToken, nil }, nil)
	for _, start := range []bool{true, false} {
		_, err := c.ReplicaFailed(context.Background(), "ns", "r1", "par", 0, 1, 93, "m", start)
		require.NoError(t, err)
	}
	require.Len(t, bodies, 2)
	require.JSONEq(t, `{"slot":0,"attempt":1,"exitCode":93,"message":"m","start":true}`, bodies[0])
	require.JSONEq(t, `{"slot":0,"attempt":1,"exitCode":93,"message":"m"}`, bodies[1])
}

// TestStartReportFallsBackOnOldCoordinator: a coordinator that predates the
// start field decodes the report strictly and answers 400; the client then
// sends it again without start, and the old coordinator's answer (its own
// rules: the batch the pod held is charged) is the answer. A 400 is
// ErrRejected; a report without start is never sent twice.
func TestStartReportFallsBackOnOldCoordinator(t *testing.T) {
	// oldReport is the body a pre-plan-5 coordinator decoded.
	type oldReport struct {
		Slot     int    `json:"slot"`
		Attempt  int    `json:"attempt"`
		ExitCode int    `json:"exitCode"`
		Message  string `json:"message"`
	}
	var (
		mu     sync.Mutex
		bodies []string
	)
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		mu.Lock()
		bodies = append(bodies, string(data))
		mu.Unlock()
		var f oldReport
		if err := decodeStrict(data, &f); err != nil {
			http.Error(w, "malformed body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if f.Attempt < 1 {
			http.Error(w, "slot must be at least 0 and attempt at least 1", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"charged":true}`))
	}))
	t.Cleanup(old.Close)
	c := NewClient(old.URL, func() (string, error) { return testToken, nil }, nil)
	ctx := context.Background()

	charged, err := c.ReplicaFailed(ctx, "ns", "r1", "par", 0, 1, 93, "m", true)
	require.NoError(t, err)
	require.True(t, charged, "the old coordinator's answer")
	require.Len(t, bodies, 2)
	require.JSONEq(t, `{"slot":0,"attempt":1,"exitCode":93,"message":"m","start":true}`, bodies[0])
	require.JSONEq(t, `{"slot":0,"attempt":1,"exitCode":93,"message":"m"}`, bodies[1])

	// A report the old coordinator refuses either way: two requests, the
	// refusal returned.
	bodies = nil
	_, err = c.ReplicaFailed(ctx, "ns", "r1", "par", 0, 0, 93, "m", true)
	require.ErrorIs(t, err, ErrRejected)
	require.ErrorContains(t, err, "400")
	require.Len(t, bodies, 2)

	// Without start, a 400 is not sent again.
	bodies = nil
	_, err = c.ReplicaFailed(ctx, "ns", "r1", "par", 0, 0, 1, "m", false)
	require.ErrorIs(t, err, ErrRejected)
	require.Len(t, bodies, 1)
}

// TestRunStatusNodeMetrics: the program metrics of a run's nodes come in
// RunStatus.NodeMetrics, by node; a node without any has no entry.
func TestRunStatusNodeMetrics(t *testing.T) {
	nodes := map[string]coord.NodeStatus{
		"src":  {Attempt: 1, Metrics: map[string]float64{"rows": 20812, "depth": 3}},
		"sink": {Attempt: 1},
	}
	b := &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"ns/r1": nodes}}
	srv := httptest.NewServer(NewHandler(b, staticAuthz(testToken), nil))
	t.Cleanup(srv.Close)
	resp, body := do(t, http.MethodGet, srv.URL+"/v1/namespaces/ns/runs/r1", testToken)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, body, `"nodeMetrics":{"src":{"depth":3,"rows":20812}}`)
	require.NotContains(t, body, `"metrics"`, "not repeated in the nodes")

	c := NewClient(srv.URL, func() (string, error) { return testToken, nil }, nil)
	st, found, err := c.RunStatus(context.Background(), "ns", "r1")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, map[string]map[string]float64{"src": {"rows": 20812, "depth": 3}}, st.NodeMetrics)
}
