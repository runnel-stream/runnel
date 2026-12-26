package shim

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/stretchr/testify/require"
	testingclock "k8s.io/utils/clock/testing"
)

// credStart is the fake clock's start: whole seconds, as RFC 3339 keeps.
var credStart = time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)

// fakeBroker answers POST /v1/mint as the broker does, minting
// credentials that expire lifetime after its clock's now.
type fakeBroker struct {
	t        *testing.T
	clk      *testingclock.FakeClock
	lifetime time.Duration
	srv      *httptest.Server

	mu     sync.Mutex
	calls  map[string]int
	status int    // non-zero: answer every mint with it
	errMsg string // the {error} of such an answer
	accept string // the projected token accepted; "" any
	n      int
}

func newFakeBroker(t *testing.T, clk *testingclock.FakeClock, tlsServer bool) *fakeBroker {
	fb := &fakeBroker{t: t, clk: clk, lifetime: time.Hour, calls: map[string]int{}}
	h := http.HandlerFunc(fb.serve)
	if tlsServer {
		fb.srv = httptest.NewTLSServer(h)
	} else {
		fb.srv = httptest.NewServer(h)
	}
	t.Cleanup(fb.srv.Close)
	return fb
}

func (fb *fakeBroker) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/mint" {
		http.NotFound(w, r)
		return
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 4096))
	dec.DisallowUnknownFields()
	var body struct {
		Kind string `json:"kind"`
	}
	if err := dec.Decode(&body); err != nil {
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": "bad body"})
		return
	}
	fb.mu.Lock()
	defer fb.mu.Unlock()
	fb.calls[body.Kind]++
	if fb.status != 0 {
		writeTestJSON(w, fb.status, map[string]string{"error": fb.errMsg})
		return
	}
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" || (fb.accept != "" && tok != fb.accept) {
		writeTestJSON(w, http.StatusUnauthorized, map[string]string{"error": "the token is not accepted"})
		return
	}
	fb.n++
	exp := fb.clk.Now().Add(fb.lifetime)
	var m map[string]any
	switch body.Kind {
	case kindAWS:
		m = map[string]any{"accessKeyId": fmt.Sprintf("ASIA%d", fb.n), "secretAccessKey": fmt.Sprintf("secret-%d", fb.n),
			"sessionToken": fmt.Sprintf("session-%d", fb.n), "expiry": exp}
	case kindGCP:
		m = map[string]any{"token": fmt.Sprintf("ya29.%d", fb.n), "serviceAccountEmail": "reader@p1.iam.gserviceaccount.com",
			"projectId": "p1", "expiry": exp}
	case kindStatic:
		m = map[string]any{"values": map[string]string{"user": "u1", "password": "pw1"}}
	}
	writeTestJSON(w, http.StatusOK, m)
}

func writeTestJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (fb *fakeBroker) setDown(status int, msg string) {
	fb.mu.Lock()
	fb.status, fb.errMsg = status, msg
	fb.mu.Unlock()
}

func (fb *fakeBroker) setAccept(tok string) {
	fb.mu.Lock()
	fb.accept = tok
	fb.mu.Unlock()
}

func (fb *fakeBroker) callsOf(kind string) int {
	fb.mu.Lock()
	defer fb.mu.Unlock()
	return fb.calls[kind]
}

// count is how many lines of the log are line.
func (s *syncBuffer) count(line string) int {
	n := 0
	for _, l := range strings.Split(s.String(), "\n") {
		if l == line {
			n++
		}
	}
	return n
}

type credTest struct {
	t         *testing.T
	clk       *testingclock.FakeClock
	fb        *fakeBroker
	cs        *credServer
	log       *syncBuffer
	dir       string // holds tokens/, credentials/ and broker-token
	tokenFile string
}

// credOpts are the Options of a credential server for refs against fb,
// with its files under dir.
func credOpts(dir string, clk *testingclock.FakeClock, addr string, log io.Writer, refs ...CredentialRef) Options {
	o := Options{Credentials: refs, BrokerAddr: addr, Stderr: log}
	o.credClock = clk
	o.brokerTokenFile = filepath.Join(dir, "broker-token")
	o.tokensDir = filepath.Join(dir, "tokens")
	o.credentialsDir = filepath.Join(dir, "credentials")
	return o.withDefaults()
}

func newCredTest(t *testing.T, refs ...CredentialRef) *credTest {
	t.Helper()
	ct := &credTest{t: t, clk: testingclock.NewFakeClock(credStart), log: &syncBuffer{}, dir: t.TempDir()}
	ct.fb = newFakeBroker(t, ct.clk, false)
	ct.tokenFile = filepath.Join(ct.dir, "broker-token")
	require.NoError(t, os.WriteFile(ct.tokenFile, []byte("pod-token-1\n"), 0o600))
	ct.start(credOpts(ct.dir, ct.clk, ct.fb.srv.URL, ct.log, refs...))
	return ct
}

func (ct *credTest) start(o Options) {
	cs, err := newCredServer(o)
	require.NoError(ct.t, err)
	require.NotNil(ct.t, cs)
	ct.t.Cleanup(cs.close)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	cs.waitFirst(ctx)
	ct.cs = cs
}

// idle waits until the refresh loops wait on the fake clock (n timers).
func (ct *credTest) idle(n int) {
	ct.t.Helper()
	require.Eventually(ct.t, func() bool { return ct.clk.Waiters() == n }, waitFor, time.Millisecond,
		"%d refresh loops waiting on the clock", n)
}

// advance steps the fake clock by d in steps of step, letting the one
// refresh loop act after each.
func (ct *credTest) advance(d, step time.Duration) {
	ct.t.Helper()
	for end := ct.clk.Now().Add(d); ct.clk.Now().Before(end); {
		ct.idle(1)
		ct.clk.Step(min(step, end.Sub(ct.clk.Now())))
	}
	ct.idle(1)
}

func (ct *credTest) get(path string, header map[string]string) (int, http.Header, string) {
	ct.t.Helper()
	req, err := http.NewRequest(http.MethodGet, "http://"+ct.cs.addr+path, nil)
	require.NoError(ct.t, err)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(ct.t, err)
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	require.NoError(ct.t, err)
	return resp.StatusCode, resp.Header, string(b)
}

type awsCreds struct {
	AccessKeyId, SecretAccessKey, Token, Expiration string
}

func (ct *credTest) getAWS() (int, awsCreds, string) {
	ct.t.Helper()
	code, _, body := ct.get("/aws", map[string]string{"Authorization": ct.cs.bearer})
	var c awsCreds
	if code == http.StatusOK {
		require.NoError(ct.t, json.Unmarshal([]byte(body), &c))
	}
	return code, c, body
}

func envValue(env []string, key string) (string, bool) {
	for _, kv := range env {
		if k, v, _ := strings.Cut(kv, "="); k == key {
			return v, true
		}
	}
	return "", false
}

func TestShimAWSEndpoint(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3-reader"})
	env := ct.cs.env()
	uri, _ := envValue(env, "AWS_CONTAINER_CREDENTIALS_FULL_URI")
	require.Equal(t, "http://"+ct.cs.addr+"/aws", uri)
	require.True(t, strings.HasPrefix(ct.cs.addr, "127.0.0.1:"), ct.cs.addr)
	tok, _ := envValue(env, "AWS_CONTAINER_AUTHORIZATION_TOKEN")
	require.Equal(t, ct.cs.bearer, tok)
	require.GreaterOrEqual(t, len(tok), 32)

	code, c, body := ct.getAWS()
	require.Equal(t, http.StatusOK, code, body)
	require.Equal(t, awsCreds{AccessKeyId: "ASIA1", SecretAccessKey: "secret-1", Token: "session-1",
		Expiration: credStart.Add(time.Hour).Format(time.RFC3339)}, c)
	var raw map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &raw))
	require.Len(t, raw, 4, "exactly the four fields: %s", body)

	for _, h := range []map[string]string{nil, {"Authorization": "wrong"}, {"Authorization": "Bearer " + ct.cs.bearer},
		{"Authorization": ct.cs.bearer[:len(ct.cs.bearer)-1]}} {
		code, _, body := ct.get("/aws", h)
		require.Equal(t, http.StatusUnauthorized, code, "%v", h)
		require.NotContains(t, body, "secret-1")
	}
	// Another server's bearer differs.
	other := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3-reader"})
	require.NotEqual(t, ct.cs.bearer, other.cs.bearer)
	require.Equal(t, 1, ct.fb.callsOf(kindAWS), "one mint for any number of requests")
	// No gcp kind: no metadata server.
	code, _, _ = ct.get("/computeMetadata/v1/project/project-id", map[string]string{"Metadata-Flavor": "Google"})
	require.Equal(t, http.StatusNotFound, code)
	require.NotContains(t, ct.log.String(), "secret-1")
}

func TestShimGCPMetadata(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindGCP, Name: "bq-reader"})
	env := ct.cs.env()
	host, _ := envValue(env, "GCE_METADATA_HOST")
	ip, _ := envValue(env, "GCE_METADATA_IP")
	require.Equal(t, ct.cs.addr, host)
	require.Equal(t, ct.cs.addr, ip)
	// gcloud reads the metadata server's address from GCE_METADATA_ROOT.
	root, _ := envValue(env, "GCE_METADATA_ROOT")
	require.Equal(t, ct.cs.addr, root)
	_, hasAWS := envValue(env, "AWS_CONTAINER_CREDENTIALS_FULL_URI")
	require.False(t, hasAWS)

	flavor := map[string]string{"Metadata-Flavor": "Google"}
	const sa = "/computeMetadata/v1/instance/service-accounts/default/"

	code, h, _ := ct.get("/", nil)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "Google", h.Get("Metadata-Flavor"))

	code, h, body := ct.get(sa+"token", flavor)
	require.Equal(t, http.StatusOK, code, body)
	require.Equal(t, "Google", h.Get("Metadata-Flavor"))
	var tok struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
		TokenType   string `json:"token_type"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &tok))
	require.Equal(t, "ya29.1", tok.AccessToken)
	require.Equal(t, 3600, tok.ExpiresIn)
	require.Equal(t, "Bearer", tok.TokenType)

	code, _, body = ct.get(sa+"email", flavor)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "reader@p1.iam.gserviceaccount.com", body)
	code, _, body = ct.get(sa+"scopes", flavor)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "https://www.googleapis.com/auth/cloud-platform\n", body)
	code, _, body = ct.get("/computeMetadata/v1/project/project-id", flavor)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "p1", body)
	// gcloud checks it is on GCE by a numeric project id: a placeholder.
	code, h, body = ct.get("/computeMetadata/v1/project/numeric-project-id", flavor)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "Google", h.Get("Metadata-Flavor"))
	require.Equal(t, "0", body)
	code, _, body = ct.get(sa+"?recursive=true", flavor)
	require.Equal(t, http.StatusOK, code)
	var info struct {
		Aliases []string `json:"aliases"`
		Email   string   `json:"email"`
		Scopes  []string `json:"scopes"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &info), body)
	require.Equal(t, []string{"default"}, info.Aliases)
	require.Equal(t, "reader@p1.iam.gserviceaccount.com", info.Email)
	require.Equal(t, []string{"https://www.googleapis.com/auth/cloud-platform"}, info.Scopes)
	// The service account by its email, as some clients ask.
	code, _, body = ct.get("/computeMetadata/v1/instance/service-accounts/reader@p1.iam.gserviceaccount.com/token", flavor)
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, body, "ya29.1")

	// The header is required; a forwarded request is refused.
	for _, p := range []string{sa + "token", sa + "email", "/computeMetadata/v1/project/project-id", "/computeMetadata/v1/project/numeric-project-id"} {
		code, h, body := ct.get(p, nil)
		require.Equal(t, http.StatusForbidden, code, p)
		require.Equal(t, "Google", h.Get("Metadata-Flavor"))
		require.NotContains(t, body, "ya29")
		code, _, _ = ct.get(p, map[string]string{"Metadata-Flavor": "google-ish"})
		require.Equal(t, http.StatusForbidden, code, p)
	}
	code, _, body = ct.get(sa+"token", map[string]string{"Metadata-Flavor": "Google", "X-Forwarded-For": "10.0.0.1"})
	require.Equal(t, http.StatusForbidden, code)
	require.NotContains(t, body, "ya29")
	code, _, _ = ct.get("/computeMetadata/v1/instance/zone", flavor)
	require.Equal(t, http.StatusNotFound, code)
	code, _, _ = ct.get("/computeMetadata/v1/instance/service-accounts/someone-else@x/token", flavor)
	require.Equal(t, http.StatusNotFound, code)
	code, _, _ = ct.get("/aws", map[string]string{"Authorization": ct.cs.bearer})
	require.Equal(t, http.StatusNotFound, code, "no aws kind: no aws endpoint")
	require.Equal(t, 1, ct.fb.callsOf(kindGCP))
}

func TestShimStaticFiles(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindStatic, Name: "api-login"})
	for key, want := range map[string]string{"user": "u1", "password": "pw1"} {
		p := filepath.Join(ct.dir, "credentials", "api-login", key)
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		require.Equal(t, want, string(b))
		st, err := os.Stat(p)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o400), st.Mode().Perm(), p)
	}
	_, err := os.Stat(filepath.Join(ct.dir, "tokens", kindStatic))
	require.True(t, os.IsNotExist(err), "no token file for static values")
	require.Empty(t, ct.cs.env(), "static values are files, not endpoints")
	// Values do not expire: no refresh loop, no more mints.
	require.Never(t, func() bool { return ct.clk.HasWaiters() }, 100*time.Millisecond, 10*time.Millisecond)
	ct.clk.Step(3 * time.Hour)
	require.Never(t, func() bool { return ct.fb.callsOf(kindStatic) != 1 }, 100*time.Millisecond, 10*time.Millisecond)
	require.NotContains(t, ct.log.String(), "pw1")
}

func TestShimStaticRetriesUntilFirstSuccess(t *testing.T) {
	ct := &credTest{t: t, clk: testingclock.NewFakeClock(credStart), log: &syncBuffer{}, dir: t.TempDir()}
	ct.fb = newFakeBroker(t, ct.clk, false)
	require.NoError(t, os.WriteFile(filepath.Join(ct.dir, "broker-token"), []byte("tok"), 0o600))
	ct.fb.setDown(http.StatusServiceUnavailable, "starting")
	ct.start(credOpts(ct.dir, ct.clk, ct.fb.srv.URL, ct.log, CredentialRef{Kind: kindStatic, Name: "api-login"}))
	require.Equal(t, 1, ct.log.count("credential static: the broker is unavailable: starting"))
	ct.fb.setDown(0, "")
	ct.idle(1)
	ct.clk.Step(time.Second)
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(ct.dir, "credentials", "api-login", "user"))
		return err == nil
	}, waitFor, time.Millisecond)
	ct.idle(0)
	require.Equal(t, 2, ct.fb.callsOf(kindStatic))
}

func TestShimRefreshesAcrossExpiries(t *testing.T) {
	clearAWSEnv(t) // each one set would be named in the log
	ct := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3-reader"}, CredentialRef{Kind: kindGCP, Name: "bq-reader"})
	flavor := map[string]string{"Metadata-Flavor": "Google"}
	seen := map[string]bool{}
	for end := credStart.Add(3 * time.Hour); ct.clk.Now().Before(end); {
		ct.idle(2)
		ct.clk.Step(time.Minute)
		ct.idle(2)
		now := ct.clk.Now()
		code, c, body := ct.getAWS()
		require.Equal(t, http.StatusOK, code, "at %v: %s", now.Sub(credStart), body)
		exp, err := time.Parse(time.RFC3339, c.Expiration)
		require.NoError(t, err)
		require.True(t, exp.After(now), "served an expired aws credential at %v", now.Sub(credStart))
		seen[c.AccessKeyId] = true

		code, _, body = ct.get("/computeMetadata/v1/instance/service-accounts/default/token", flavor)
		require.Equal(t, http.StatusOK, code, body)
		var tok struct {
			ExpiresIn int `json:"expires_in"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &tok))
		require.Greater(t, tok.ExpiresIn, 0)
		// Refreshed 5 minutes before expiry: never less left.
		require.GreaterOrEqual(t, exp.Sub(now), 5*time.Minute)
	}
	// Minted at 0, then refreshed at 55, 110 and 165 minutes.
	require.Equal(t, 4, ct.fb.callsOf(kindAWS))
	require.Equal(t, 4, ct.fb.callsOf(kindGCP))
	require.Len(t, seen, 4)
	require.Empty(t, ct.log.String(), "nothing to report")
}

func TestShimRefreshShortLifetime(t *testing.T) {
	ct := &credTest{t: t, clk: testingclock.NewFakeClock(credStart), log: &syncBuffer{}, dir: t.TempDir()}
	ct.fb = newFakeBroker(t, ct.clk, false)
	ct.fb.lifetime = 4 * time.Minute // less than twice the margin: refreshed at half its life
	require.NoError(t, os.WriteFile(filepath.Join(ct.dir, "broker-token"), []byte("tok"), 0o600))
	ct.start(credOpts(ct.dir, ct.clk, ct.fb.srv.URL, ct.log, CredentialRef{Kind: kindAWS, Name: "s3"}))
	ct.advance(119*time.Second, time.Second)
	require.Equal(t, 1, ct.fb.callsOf(kindAWS))
	ct.advance(time.Second, time.Second)
	require.Equal(t, 2, ct.fb.callsOf(kindAWS))
}

func TestShimBrokerOutage(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3-reader"})
	tokenPath := filepath.Join(ct.dir, "tokens", kindAWS)
	ct.advance(54*time.Minute, time.Minute)
	require.Equal(t, 1, ct.fb.callsOf(kindAWS))

	// The broker goes away before the refresh at 55 minutes.
	ct.fb.setDown(http.StatusServiceUnavailable, "broker restarting")
	ct.advance(4*time.Minute, 5*time.Second) // 58: two minutes before expiry
	require.Greater(t, ct.fb.callsOf(kindAWS), 3, "retried")
	code, c, body := ct.getAWS()
	require.Equal(t, http.StatusOK, code, "cached served: %s", body)
	require.Equal(t, credStart.Add(time.Hour).Format(time.RFC3339), c.Expiration)
	require.Equal(t, 1, ct.log.count("credential aws: the broker is unavailable: broker restarting"), ct.log.String())
	_, err := os.Stat(tokenPath)
	require.NoError(t, err)

	// Past expiry: nothing served, the reason given; the expired file goes.
	ct.advance(2*time.Minute+5*time.Second, 5*time.Second)
	code, _, body = ct.getAWS()
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.Contains(t, body, "broker restarting")
	require.NotContains(t, body, "secret-1")
	_, err = os.Stat(tokenPath)
	require.True(t, os.IsNotExist(err), "expired token file removed")
	require.Equal(t, 1, ct.log.count("credential aws: the broker is unavailable: broker restarting"), ct.log.String())
	require.Contains(t, ct.log.String(), "credential aws: the cached credential expired")

	// Retries are at most 30 s apart.
	before := ct.fb.callsOf(kindAWS)
	ct.advance(30*time.Second, 5*time.Second)
	require.Greater(t, ct.fb.callsOf(kindAWS), before)

	// It comes back.
	ct.fb.setDown(0, "")
	ct.advance(30*time.Second, 5*time.Second)
	code, c, body = ct.getAWS()
	require.Equal(t, http.StatusOK, code, body)
	exp, err := time.Parse(time.RFC3339, c.Expiration)
	require.NoError(t, err)
	require.True(t, exp.After(ct.clk.Now()))
	require.Equal(t, "ASIA2", c.AccessKeyId)
	b, err := os.ReadFile(tokenPath)
	require.NoError(t, err)
	require.Contains(t, string(b), "ASIA2")
	require.Contains(t, ct.log.String(), "credential aws: minted again")
}

func TestShimBrokerRefusal(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindGCP, Name: "bq-reader"})
	ct.advance(54*time.Minute, time.Minute)
	ct.fb.setDown(http.StatusForbidden, "credential \"bq-reader\" is not granted to project \"a\"")
	ct.advance(time.Minute, time.Minute) // 55: refresh refused
	require.Equal(t, 2, ct.fb.callsOf(kindGCP))
	// Refused: the next try is 30 s later, not 1 s.
	ct.advance(29*time.Second, time.Second)
	require.Equal(t, 2, ct.fb.callsOf(kindGCP))
	ct.advance(time.Second, time.Second)
	require.Equal(t, 3, ct.fb.callsOf(kindGCP))
	ct.advance(2*time.Minute, 10*time.Second)
	line := `credential gcp: refused: credential "bq-reader" is not granted to project "a"`
	require.Equal(t, 1, ct.log.count(line), "logged once per change: %s", ct.log.String())
	// Cached until expiry, though refused.
	code, _, body := ct.get("/computeMetadata/v1/instance/service-accounts/default/token", map[string]string{"Metadata-Flavor": "Google"})
	require.Equal(t, http.StatusOK, code, body)
	ct.advance(3*time.Minute, 10*time.Second) // 60:30, past expiry
	code, _, body = ct.get("/computeMetadata/v1/instance/service-accounts/default/token", map[string]string{"Metadata-Flavor": "Google"})
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.Contains(t, body, "not granted")
	require.NotContains(t, body, "ya29")

	// 401 (the kubelet rotated the token): the file is read again on every call.
	ct.fb.setDown(0, "")
	ct.fb.setAccept("pod-token-2")
	ct.advance(30*time.Second, 10*time.Second)
	require.Equal(t, 1, ct.log.count("credential gcp: the broker did not accept the pod's token: the token is not accepted"), ct.log.String())
	require.NoError(t, os.WriteFile(ct.tokenFile, []byte("pod-token-2\n"), 0o600))
	ct.advance(5*time.Second, time.Second) // a 401 is retried with the short backoff
	code, _, body = ct.get("/computeMetadata/v1/instance/service-accounts/default/token", map[string]string{"Metadata-Flavor": "Google"})
	require.Equal(t, http.StatusOK, code, body)
}

func TestShimBrokerTLS(t *testing.T) {
	clk := testingclock.NewFakeClock(credStart)
	fb := newFakeBroker(t, clk, true)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "broker-token"), []byte("tok"), 0o600))
	caFile := filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: fb.srv.Certificate().Raw}), 0o600))

	ct := &credTest{t: t, clk: clk, fb: fb, log: &syncBuffer{}, dir: dir}
	o := credOpts(dir, clk, fb.srv.URL, ct.log, CredentialRef{Kind: kindAWS, Name: "s3"})
	o.CAFile = caFile
	ct.start(o)
	code, _, body := ct.getAWS()
	require.Equal(t, http.StatusOK, code, body)

	// https without a CA file: refused, said once, never sent.
	ct2 := &credTest{t: t, clk: testingclock.NewFakeClock(credStart), fb: fb, log: &syncBuffer{}, dir: t.TempDir()}
	ct2.start(credOpts(ct2.dir, ct2.clk, fb.srv.URL, ct2.log, CredentialRef{Kind: kindAWS, Name: "s3"}))
	code, _, body = ct2.getAWS()
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.Contains(t, body, "RUNNEL_CA_FILE")
	require.Equal(t, 1, ct2.log.count("credential aws: the broker address "+fb.srv.URL+" is https but RUNNEL_CA_FILE is not set"), ct2.log.String())
	require.Equal(t, 1, fb.callsOf(kindAWS))

	// A CA that did not sign the broker's certificate.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other CA"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	bad := filepath.Join(dir, "other.crt")
	require.NoError(t, os.WriteFile(bad, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	ct3 := &credTest{t: t, clk: testingclock.NewFakeClock(credStart), fb: fb, log: &syncBuffer{}, dir: t.TempDir()}
	require.NoError(t, os.WriteFile(filepath.Join(ct3.dir, "broker-token"), []byte("tok"), 0o600))
	o3 := credOpts(ct3.dir, ct3.clk, fb.srv.URL, ct3.log, CredentialRef{Kind: kindAWS, Name: "s3"})
	o3.CAFile = bad
	ct3.start(o3)
	code, _, _ = ct3.getAWS()
	require.Equal(t, http.StatusServiceUnavailable, code)
	require.Contains(t, ct3.log.String(), "credential aws: cannot reach the broker")
	require.Equal(t, 1, fb.callsOf(kindAWS))
}

func TestShimNoCredentials(t *testing.T) {
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/x")
	t.Setenv("GCE_METADATA_HOST", "169.254.169.254")
	t.Setenv("GCE_METADATA_ROOT", "metadata.example")
	o := credOpts(t.TempDir(), testingclock.NewFakeClock(credStart), "", &syncBuffer{})
	cs, err := newCredServer(o)
	require.NoError(t, err)
	require.Nil(t, cs, "no credentials: no server")
	s := &shim{o: o}
	env := s.childEnv("")
	for _, k := range []string{"AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN", "GCE_METADATA_IP"} {
		_, ok := envValue(env, k)
		require.False(t, ok, k)
	}
	v, _ := envValue(env, "GCE_METADATA_HOST")
	require.Equal(t, "169.254.169.254", v, "the environment left alone")
	_, ok := envValue(env, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
	require.True(t, ok)

	// With credentials, the server's variables replace inherited ones.
	ct := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"}, CredentialRef{Kind: kindGCP, Name: "bq"})
	s = &shim{o: o, creds: ct.cs}
	env = s.childEnv("")
	n := 0
	for _, kv := range env {
		if strings.HasPrefix(kv, "GCE_METADATA_HOST=") {
			n++
		}
	}
	require.Equal(t, 1, n)
	v, _ = envValue(env, "GCE_METADATA_HOST")
	require.Equal(t, ct.cs.addr, v)
	n = 0
	for _, kv := range env {
		if strings.HasPrefix(kv, "GCE_METADATA_ROOT=") {
			n++
		}
	}
	require.Equal(t, 1, n, "the inherited GCE_METADATA_ROOT is dropped")
	v, _ = envValue(env, "GCE_METADATA_ROOT")
	require.Equal(t, ct.cs.addr, v)
	_, ok = envValue(env, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
	require.False(t, ok, "would take precedence over the full URI")
}

// With an aws credential no other AWS identity reaches the program,
// whoever set it, and the log says which variables went, without values.
func TestShimDropsAWSIdentity(t *testing.T) {
	dropped := []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_CREDENTIAL_EXPIRATION",
		"AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SECURITY_TOKEN",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME",
		"AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SHARED_CREDENTIALS_FILE",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
		"AWS_CREDENTIAL_FILE", "BOTO_CONFIG", "AWS_BEARER_TOKEN_BEDROCK"}
	replaced := []string{"AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_CREDENTIALS_FULL_URI"}
	// The last two only look like identities: names match exactly.
	kept := []string{"AWS_REGION", "AWS_DEFAULT_REGION", "AWS_CONFIG_FILE", "AWS_ENDPOINT_URL",
		"GOOGLE_APPLICATION_CREDENTIALS", "aws_profile", "AWS_PROFILE_X"}
	for _, k := range slices.Concat(dropped, replaced, kept) {
		t.Setenv(k, "hush-"+k)
	}
	child := func(cs *credServer) []string { return (&shim{creds: cs}).childEnv("") }

	aws := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	env := child(aws.cs)
	_ = child(aws.cs) // once per batch on a parallel node
	for _, k := range dropped {
		v, ok := envValue(env, k)
		if k == "AWS_SHARED_CREDENTIALS_FILE" || k == "BOTO_CONFIG" {
			require.Equal(t, "/dev/null", v, "%s: or the default files would be read", k)
			continue
		}
		require.False(t, ok, k)
	}
	for _, k := range kept {
		v, _ := envValue(env, k)
		require.Equal(t, "hush-"+k, v)
	}
	for _, k := range append([]string{"AWS_SHARED_CREDENTIALS_FILE", "BOTO_CONFIG"}, replaced...) {
		n := 0
		for _, kv := range env {
			if strings.HasPrefix(kv, k+"=") {
				n++
			}
		}
		require.Equal(t, 1, n, k)
		v, _ := envValue(env, k)
		require.NotContains(t, v, "hush-", k)
	}
	log := aws.log.String()
	sorted := slices.Sorted(slices.Values(dropped))
	require.Equal(t, 1, strings.Count(log, "not passed on to the program"), log)
	require.Contains(t, log, "credential aws: the node's own credential is used; not passed on to the program: "+strings.Join(sorted, ", ")+
		"; replaced: "+strings.Join(replaced, ", ")+"\n")
	require.NotContains(t, log, "hush-")
	require.Equal(t, "hush-AWS_PROFILE", os.Getenv("AWS_PROFILE"), "the shim's own environment is left alone")

	// Without an aws credential the environment is the author's.
	require.Equal(t, os.Environ(), child(nil))
	gcp := newCredTest(t, CredentialRef{Kind: kindGCP, Name: "bq"})
	env = child(gcp.cs)
	for _, k := range slices.Concat(dropped, replaced, kept) {
		v, _ := envValue(env, k)
		require.Equal(t, "hush-"+k, v)
	}
	require.NotContains(t, gcp.log.String(), "credential is used")
}

// clearAWSEnv unsets, for the test, what an aws credential drops or sets.
func clearAWSEnv(t *testing.T) {
	t.Helper()
	for _, k := range childEnvKeys[kindAWS] {
		t.Setenv(k, "") // restored after the test
		require.NoError(t, os.Unsetenv(k))
	}
}

// isolateAWS is the setup of every test that builds an AWS client: no AWS
// identity in the environment, and empty temporary files as the home
// directory's, so that the developer's own ~/.aws is never opened. It
// returns the file that stands for ~/.aws/credentials. The SDK finds the
// home directory when it is loaded, so HOME alone would come too late.
func isolateAWS(t *testing.T) string {
	t.Helper()
	clearAWSEnv(t)
	dir := t.TempDir()
	creds, conf := filepath.Join(dir, "credentials"), filepath.Join(dir, "config")
	for _, f := range []string{creds, conf} {
		require.NoError(t, os.WriteFile(f, nil, 0o600))
	}
	files, configs := config.DefaultSharedCredentialsFiles, config.DefaultSharedConfigFiles
	t.Cleanup(func() { config.DefaultSharedCredentialsFiles, config.DefaultSharedConfigFiles = files, configs })
	config.DefaultSharedCredentialsFiles, config.DefaultSharedConfigFiles = []string{creds}, []string{conf}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", creds)
	t.Setenv("AWS_CONFIG_FILE", conf)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	return creds
}

// The AWS SDK for Go reads /dev/null as an empty credentials file, so
// keys in the image's ~/.aws/credentials do not come before the broker's.
func TestShimHidesImageCredentialsFile(t *testing.T) {
	image := isolateAWS(t)
	require.NoError(t, os.WriteFile(image,
		[]byte("[default]\naws_access_key_id = IMAGE\naws_secret_access_key = x\n"), 0o600))
	ct := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	for _, kv := range (&shim{creds: ct.cs}).childEnv("") {
		if k, v, _ := strings.Cut(kv, "="); slices.Contains(childEnvKeys[kindAWS], k) {
			t.Setenv(k, v)
		}
	}
	// Compared here, so that a failure prints no key.
	uses := func(id string) bool {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		cfg, err := config.LoadDefaultConfig(ctx)
		require.NoError(t, err)
		c, err := cfg.Credentials.Retrieve(ctx)
		require.NoError(t, err)
		return c.AccessKeyID == id
	}
	require.True(t, uses("ASIA1"), "the broker's credential")
	require.NoError(t, os.Unsetenv("AWS_SHARED_CREDENTIALS_FILE"))
	require.True(t, uses("IMAGE"), "what /dev/null prevents")
}

// The log names only the variables that were set, an empty one included,
// and says nothing when none was.
func TestShimNamesOnlySetAWSVariables(t *testing.T) {
	clearAWSEnv(t)
	none := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	require.NotContains(t, none.log.String(), "credential is used")
	for _, k := range []string{"AWS_SHARED_CREDENTIALS_FILE", "BOTO_CONFIG"} {
		v, _ := envValue((&shim{creds: none.cs}).childEnv(""), k)
		require.Equal(t, "/dev/null", v, "%s: set also when nothing was", k)
		t.Setenv(k, "/dev/null")
	}
	same := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	require.NotContains(t, same.log.String(), "credential is used", "nothing changed for the program")
	require.NoError(t, os.Unsetenv("AWS_SHARED_CREDENTIALS_FILE"))
	require.NoError(t, os.Unsetenv("BOTO_CONFIG"))

	// EKS Pod Identity's endpoint, and nothing else.
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://169.254.170.23/v1/hush")
	pod := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	require.Contains(t, pod.log.String(), "credential aws: the node's own credential is used; replaced: AWS_CONTAINER_CREDENTIALS_FULL_URI\n")
	require.NotContains(t, pod.log.String(), "169.254")
	require.NoError(t, os.Unsetenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"))

	t.Setenv("AWS_ACCESS_KEY_ID", "hush")
	one := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	require.Contains(t, one.log.String(), "the program: AWS_ACCESS_KEY_ID\n")

	require.NoError(t, os.Unsetenv("AWS_ACCESS_KEY_ID"))
	t.Setenv("AWS_PROFILE", "")
	empty := newCredTest(t, CredentialRef{Kind: kindAWS, Name: "s3"})
	require.Contains(t, empty.log.String(), "the program: AWS_PROFILE\n")
	_, ok := envValue((&shim{creds: empty.cs}).childEnv(""), "AWS_PROFILE")
	require.False(t, ok)
}

func TestParseCredentials(t *testing.T) {
	refs, err := ParseCredentials(`[{"kind":"gcp","name":"bq-reader"},{"kind":"aws","name":"s3-reader"}]`)
	require.NoError(t, err)
	require.Equal(t, []CredentialRef{{Kind: "gcp", Name: "bq-reader"}, {Kind: "aws", Name: "s3-reader"}}, refs)
	refs, err = ParseCredentials("")
	require.NoError(t, err)
	require.Empty(t, refs)
	for _, bad := range []string{`{`, `[{"kind":"azure","name":"x"}]`, `[{"kind":"gcp","name":""}]`,
		`[{"kind":"gcp","name":"a"},{"kind":"gcp","name":"b"}]`, `[{"kind":"static","name":"../x"}]`, `[{"kind":"static","name":".."}]`} {
		_, err := ParseCredentials(bad)
		require.Error(t, err, bad)
	}
}

func TestShimTokenFileAtomic(t *testing.T) {
	ct := newCredTest(t, CredentialRef{Kind: kindGCP, Name: "bq-reader"}, CredentialRef{Kind: kindAWS, Name: "s3-reader"})
	gcpPath := filepath.Join(ct.dir, "tokens", kindGCP)
	awsPath := filepath.Join(ct.dir, "tokens", kindAWS)
	stop := make(chan struct{})
	bad := make(chan string, 1)
	var wg sync.WaitGroup
	reads := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			b, err := os.ReadFile(gcpPath)
			if err != nil || !strings.HasPrefix(string(b), "ya29.") || len(b) < len("ya29.1") {
				select {
				case bad <- fmt.Sprintf("read %q, %v", b, err):
				default:
				}
				return
			}
			b, err = os.ReadFile(awsPath)
			var c struct {
				Version                                                int
				AccessKeyId, SecretAccessKey, SessionToken, Expiration string
			}
			if err != nil || json.Unmarshal(b, &c) != nil || c.Version != 1 || c.SessionToken == "" {
				select {
				case bad <- fmt.Sprintf("aws read failed: %v", err):
				default:
				}
				return
			}
			reads++
		}
	}()
	for range 6 {
		ct.idle(2)
		ct.clk.Step(55 * time.Minute)
		ct.idle(2)
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	select {
	case msg := <-bad:
		t.Fatal(msg)
	default:
	}
	require.Positive(t, reads)
	require.Equal(t, 7, ct.fb.callsOf(kindGCP))
	b, err := os.ReadFile(gcpPath)
	require.NoError(t, err)
	require.Equal(t, "ya29.", string(b[:5]))
	for _, p := range []string{gcpPath, awsPath} {
		st, err := os.Stat(p)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o400), st.Mode().Perm())
	}
	var c struct {
		Expiration string
	}
	b, err = os.ReadFile(awsPath)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &c))
	require.Equal(t, ct.clk.Now().Add(time.Hour).Format(time.RFC3339), c.Expiration)
	entries, err := os.ReadDir(filepath.Join(ct.dir, "tokens"))
	require.NoError(t, err)
	require.Len(t, entries, 2, "no temporary files left")
}
