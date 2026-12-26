package coordapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/coord"
)

const progressRoute = "/v1/namespaces/n/runs/u/progress"

// progressUsers identifies each token as the user of the same name;
// "blank" is a user with an empty name, "down" is unavailable.
var progressUsers = tokenUsers(map[string]string{"op": "op", "console": "console", "other": "other", "blank": ""})

var progressCallers = []string{"op", "console"}

// progressNodes carries metrics, so the body has nodeMetrics too.
var progressNodes = map[string]coord.NodeStatus{
	"src":  {Attempt: 1, Connected: true, Ports: []coord.PortStatus{{Name: "output", Durable: 10, Released: 4}}, Metrics: map[string]float64{"rows": 3}},
	"sink": {Attempt: 1, Done: true},
}

func progressBackend() *fakeBackend {
	return &fakeBackend{runs: map[string]map[string]coord.NodeStatus{"n/u": progressNodes}}
}

func progressServer(t *testing.T, b Backend, callers []string, owner Owner) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(NewProgressHandler(b, progressUsers, callers, owner))
	t.Cleanup(srv.Close)
	return srv
}

// TestProgressBody: the progress route answers the very body of the
// operator's status route.
func TestProgressBody(t *testing.T) {
	b := progressBackend()
	status := httptest.NewServer(NewHandler(b, staticAuthz(testToken), nil))
	t.Cleanup(status.Close)
	want, wantBody := do(t, http.MethodGet, status.URL+"/v1/namespaces/n/runs/u", testToken)
	require.Equal(t, http.StatusOK, want.StatusCode)

	srv := progressServer(t, b, progressCallers, nil)
	resp, body := do(t, http.MethodGet, srv.URL+progressRoute, "console")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	require.Equal(t, wantBody, body)
	require.Contains(t, body, `"nodeMetrics"`)
}

// TestProgressCallers: only the listed users may call; a missing token is
// 401, an unavailable identity 503, an empty caller matches nobody.
func TestProgressCallers(t *testing.T) {
	srv := progressServer(t, progressBackend(), progressCallers, nil)
	for tok, want := range map[string]int{
		"op":      http.StatusOK,
		"console": http.StatusOK,
		"other":   http.StatusForbidden,
		"garbage": http.StatusUnauthorized,
		"down":    http.StatusServiceUnavailable,
	} {
		resp, _ := do(t, http.MethodGet, srv.URL+progressRoute, tok)
		require.Equal(t, want, resp.StatusCode, tok)
	}
	resp, _ := do(t, http.MethodGet, srv.URL+progressRoute, "")
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Equal(t, "Bearer", resp.Header.Get("WWW-Authenticate"))

	// An unset user in the list lets nobody in, not a user without a name.
	unset := progressServer(t, progressBackend(), []string{"", "op"}, nil)
	resp, _ = do(t, http.MethodGet, unset.URL+progressRoute, "blank")
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp, _ = do(t, http.MethodGet, unset.URL+progressRoute, "op")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Ownership is not revealed to a caller who may not ask.
	elsewhere := progressServer(t, progressBackend(), progressCallers, ownedBy("10.0.0.7:8045"))
	require.Equal(t, http.StatusForbidden, noFollow(t, http.MethodGet, elsewhere.URL+progressRoute, "other").StatusCode)
}

func TestProgressNotHeld(t *testing.T) {
	srv := progressServer(t, &fakeBackend{}, progressCallers, nil)
	resp, _ := do(t, http.MethodGet, srv.URL+progressRoute, "console")
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// TestProgressRedirect: a run another replica owns is redirected to the
// same route there; while the membership is unknown the answer is 503.
func TestProgressRedirect(t *testing.T) {
	srv := progressServer(t, progressBackend(), progressCallers, ownedBy("10.0.0.7:8045"))
	resp := noFollow(t, http.MethodGet, srv.URL+progressRoute, "console")
	require.Equal(t, http.StatusTemporaryRedirect, resp.StatusCode)
	require.True(t, strings.HasSuffix(resp.Header.Get("Location"), progressRoute), resp.Header.Get("Location"))
	require.Equal(t, "http://10.0.0.7:8045"+progressRoute, resp.Header.Get("Location"))

	unknown := progressServer(t, progressBackend(), progressCallers,
		func(string, string) (string, bool, bool) { return "", false, false })
	resp = noFollow(t, http.MethodGet, unknown.URL+progressRoute, "console")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

// TestProgressClient: 404 is not found, 200 decodes, 500 is an error; one
// redirect to an https IP literal is followed, a second is not.
func TestProgressClient(t *testing.T) {
	token := func() (string, error) { return "console", nil }
	srv := progressServer(t, progressBackend(), progressCallers, nil)
	c := NewProgressClient(srv.URL, token, nil)

	st, found, err := c.Progress(context.Background(), "n", "u")
	require.NoError(t, err)
	require.True(t, found)
	// A node's metrics travel as nodeMetrics, not inside the node.
	require.Equal(t, map[string]map[string]float64{"src": {"rows": 3}}, st.NodeMetrics)
	require.Equal(t, progressNodes["src"].Ports, st.Nodes["src"].Ports)
	require.True(t, st.Nodes["sink"].Done)

	_, found, err = c.Progress(context.Background(), "n", "missing")
	require.NoError(t, err)
	require.False(t, found)

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(broken.Close)
	_, _, err = NewProgressClient(broken.URL, token, nil).Progress(context.Background(), "n", "u")
	require.ErrorContains(t, err, "500")

	// Redirects, under TLS: the owner answers, reached through first.
	pk := newPKI(t)
	ownerSrv := serveTLS(t, pk, NewProgressHandler(progressBackend(), progressUsers, progressCallers, nil))
	firstSrv := serveTLS(t, pk, NewProgressHandler(&fakeBackend{}, progressUsers, progressCallers, ownedBy(hostOf(ownerSrv))))
	c = NewProgressClient(firstSrv.URL, token, trusting(t, pk.Bundle()))
	st, found, err = c.Progress(context.Background(), "n", "u")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, progressNodes["src"].Ports, st.Nodes["src"].Ports)

	loopSrv := serveTLS(t, pk, NewProgressHandler(&fakeBackend{}, progressUsers, progressCallers, ownedBy(hostOf(firstSrv))))
	_, _, err = NewProgressClient(loopSrv.URL, token, trusting(t, pk.Bundle())).Progress(context.Background(), "n", "u")
	require.ErrorContains(t, err, "redirect")

	// Without TLS no redirect is followed.
	plain := progressServer(t, progressBackend(), progressCallers, ownedBy("10.0.0.7:8045"))
	_, _, err = NewProgressClient(plain.URL, token, nil).Progress(context.Background(), "n", "u")
	require.ErrorContains(t, err, "redirect")
}

// countingUsers is progressUsers that counts the calls per token.
type countingUsers struct {
	mu    sync.Mutex
	calls map[string]int
}

func (c *countingUsers) identify(ctx context.Context, tok string) (string, error) {
	c.mu.Lock()
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[tok]++
	c.mu.Unlock()
	return progressUsers(ctx, tok)
}

func (c *countingUsers) count(tok string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[tok]
}

// fakeClock is a clock the test moves.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) add(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

// TestProgressIdentityCache: a token's acceptance is remembered for 30 s;
// a refusal never is; another token is identified on its own.
func TestProgressIdentityCache(t *testing.T) {
	users := &countingUsers{}
	clock := &fakeClock{t: time.Unix(1000, 0)}
	srv := httptest.NewServer(newProgressHandler(progressBackend(), users.identify, progressCallers, nil, clock.now))
	t.Cleanup(srv.Close)
	get := func(tok string) int {
		resp, _ := do(t, http.MethodGet, srv.URL+progressRoute, tok)
		return resp.StatusCode
	}

	require.Equal(t, http.StatusOK, get("console"))
	clock.add(29 * time.Second)
	require.Equal(t, http.StatusOK, get("console"))
	require.Equal(t, 1, users.count("console"), "a second request within 30 s is not reviewed")
	clock.add(time.Second)
	require.Equal(t, http.StatusOK, get("console"))
	require.Equal(t, 2, users.count("console"), "after 30 s the token is reviewed again")

	require.Equal(t, http.StatusOK, get("op"))
	require.Equal(t, 1, users.count("op"), "another token is identified separately")

	for range 2 {
		require.Equal(t, http.StatusUnauthorized, get("garbage"))
		require.Equal(t, http.StatusServiceUnavailable, get("down"))
		require.Equal(t, http.StatusForbidden, get("blank"))
	}
	require.Equal(t, 2, users.count("garbage"), "an identify error is not cached")
	require.Equal(t, 2, users.count("down"), "an unavailable review is not cached")
	require.Equal(t, 2, users.count("blank"), "an empty user is not cached")
}

// TestIdentityCacheBound: the 65th distinct token does not grow the cache
// past 64; the oldest goes when none has expired, expired ones first.
func TestIdentityCacheBound(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1000, 0)}
	calls := map[string]int{}
	c := newIdentityCache(func(_ context.Context, tok string) (string, error) {
		calls[tok]++
		return "u-" + tok, nil
	}, clock.now)
	ctx := context.Background()
	for i := range identityCacheSize {
		_, err := c.Identify(ctx, fmt.Sprint(i))
		require.NoError(t, err)
		clock.add(time.Millisecond)
	}
	require.Equal(t, identityCacheSize, c.size())
	user, err := c.Identify(ctx, "65th")
	require.NoError(t, err)
	require.Equal(t, "u-65th", user)
	require.Equal(t, identityCacheSize, c.size())
	// The oldest, token "0", went; token "1" is still remembered.
	_, _ = c.Identify(ctx, "1")
	require.Equal(t, 1, calls["1"])
	_, _ = c.Identify(ctx, "0")
	require.Equal(t, 2, calls["0"])

	// Once all have expired, a new token drops them all.
	clock.add(identityTTL)
	_, _ = c.Identify(ctx, "fresh")
	require.Equal(t, 1, c.size())
}
