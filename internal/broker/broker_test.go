package broker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

const (
	envNS      = "env-a"
	project    = "proj-a"
	runName    = "r1"
	runUID     = "run-uid-1"
	nodeID     = "n1"
	credName   = "aws-a"
	secretKey  = "AKIASECRETVALUE1"
	secretPass = "supersecretpassvalue"
)

var testNow = time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)

// fakeReviewer answers TokenReviews from a map of token to status.
type fakeReviewer struct {
	mu     sync.Mutex
	tokens map[string]authv1.TokenReviewStatus
	err    error
}

func (f *fakeReviewer) Review(_ context.Context, token string) (authv1.TokenReviewStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return authv1.TokenReviewStatus{}, f.err
	}
	return f.tokens[token], nil
}

func (f *fakeReviewer) add(token, ns, pod, uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokens[token] = authv1.TokenReviewStatus{
		Authenticated: true,
		Audiences:     []string{names.BrokerAudience},
		User: authv1.UserInfo{
			Username: "system:serviceaccount:" + ns + ":default",
			Extra: map[string]authv1.ExtraValue{
				extraPodName: {pod},
				extraPodUID:  {uid},
			},
		},
	}
}

// fakeMinter records its requests and returns fixed credentials, or err.
type fakeMinter struct {
	mu      sync.Mutex
	reqs    []MintRequest
	secrets []map[string][]byte
	err     error
	calls   atomic.Int32
}

func (m *fakeMinter) Mint(_ context.Context, _ *v1alpha1.Credential, secret map[string][]byte, req MintRequest) (*Minted, error) {
	m.calls.Add(1)
	m.mu.Lock()
	m.reqs = append(m.reqs, req)
	m.secrets = append(m.secrets, secret)
	err := m.err
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &Minted{AccessKeyID: "ASIATEMP", SecretAccessKey: "temp-secret", SessionToken: "temp-session",
		Expiry: testNow.Add(time.Hour)}, nil
}

// captureHandler keeps the messages logged through it.
type captureHandler struct {
	mu   *sync.Mutex
	msgs *[]string
	all  *bytes.Buffer
}

func newCapture() *captureHandler {
	return &captureHandler{mu: &sync.Mutex{}, msgs: &[]string{}, all: &bytes.Buffer{}}
}
func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.msgs = append(*h.msgs, r.Message)
	fmt.Fprintf(h.all, "%s", r.Message)
	r.Attrs(func(a slog.Attr) bool { fmt.Fprintf(h.all, " %s=%v", a.Key, a.Value); return true })
	h.all.WriteString("\n")
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }
func (h *captureHandler) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), *h.msgs...)
}
func (h *captureHandler) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.all.String()
}

type fixture struct {
	t        *testing.T
	c        client.Client
	reviewer *fakeReviewer
	minter   *fakeMinter
	log      *captureHandler
	reader   *sdkmetric.ManualReader
	h        http.Handler
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func testRun(phase v1alpha1.RunPhase) *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: envNS, UID: runUID},
		Status: v1alpha1.RunStatus{
			Phase: phase,
			Resolved: []v1alpha1.ResolvedNode{{
				ID: nodeID,
				Credentials: []v1alpha1.ResolvedCredential{{
					Kind: "aws", Credential: credName,
					Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}, Resources: []string{"arn:aws:s3:::b/*"}},
				}},
			}},
		},
	}
}

func testPod(name, uid string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: envNS, UID: types.UID(uid),
		Labels: map[string]string{names.LabelRun: runName, names.LabelRunUID: runUID, names.LabelNode: nodeID},
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(
			&v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: runName, UID: runUID}},
			v1alpha1.GroupVersion.WithKind("Run"))},
	}}
}

func testCredential(projects ...string) *v1alpha1.Credential {
	return &v1alpha1.Credential{
		ObjectMeta: metav1.ObjectMeta{Name: credName, UID: credUID},
		Spec: v1alpha1.CredentialSpec{
			Kind:       "aws",
			Source:     v1alpha1.CredentialSource{Type: "aws-assume-role", RoleARN: "arn:aws:iam::1:role/r"},
			Projects:   projects,
			SecretName: credName,
		},
	}
}

// credUID is the UID of the Credential aws-a.
const credUID = "cred-uid-a"

// credSecret is aws-a's material, owned by the Credential of UID owner.
func credSecret(owner types.UID) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: names.CredentialsNamespace,
		OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Credential", Name: credName, UID: owner}}},
		Data: map[string][]byte{"accessKeyId": []byte(secretKey), "secretAccessKey": []byte(secretPass)}}
}

// newFixture is a project proj-a with environment env-a, a Running Run r1
// whose node n1 froze the aws credential aws-a, pod p0 of it with token
// tok-0, and aws-a granted to the projects given (proj-a when none).
func newFixture(t *testing.T, opts ...func(*[]client.Object)) *fixture {
	t.Helper()
	objs := []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: envNS, Labels: map[string]string{
			names.LabelOwnerProject: project, names.LabelEnvironment: names.EnvironmentEnabled}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "env-b", Labels: map[string]string{
			names.LabelOwnerProject: "proj-b", names.LabelEnvironment: names.EnvironmentEnabled}}},
		testRun(v1alpha1.RunRunning),
		testPod("p0", "pod-uid-0"),
		testCredential(project),
		credSecret(credUID),
	}
	for _, o := range opts {
		o(&objs)
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.Credential{}, &v1alpha1.Run{}).Build()
	f := &fixture{t: t, c: c, reviewer: &fakeReviewer{tokens: map[string]authv1.TokenReviewStatus{}},
		minter: &fakeMinter{}, log: newCapture(), reader: sdkmetric.NewManualReader()}
	f.reviewer.add("tok-0", envNS, "p0", "pod-uid-0")
	f.h = New(Config{
		Client:        c,
		Minters:       map[string]Minter{"aws-assume-role": f.minter},
		Reviewer:      f.reviewer,
		Log:           slog.New(f.log),
		Now:           func() time.Time { return testNow },
		MeterProvider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader)),
	})
	return f
}

// replace swaps the object of the same name and type in objs for o.
func replace(o client.Object) func(*[]client.Object) {
	return func(objs *[]client.Object) {
		for i, x := range *objs {
			if fmt.Sprintf("%T", x) == fmt.Sprintf("%T", o) && x.GetName() == o.GetName() && x.GetNamespace() == o.GetNamespace() {
				(*objs)[i] = o
				return
			}
		}
		*objs = append(*objs, o)
	}
}

func (f *fixture) mint(token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/mint", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	return rec
}

func errorOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return body.Error
}

func (f *fixture) credential() *v1alpha1.Credential {
	f.t.Helper()
	var c v1alpha1.Credential
	if err := f.c.Get(context.Background(), types.NamespacedName{Name: credName}, &c); err != nil {
		f.t.Fatal(err)
	}
	return &c
}

// mints is the value of runnel_broker_mints for kind and outcome.
func (f *fixture) mints(kind, outcome string) int64 {
	f.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &rm); err != nil {
		f.t.Fatal(err)
	}
	want := attribute.NewSet(attribute.String(names.MetricLabelKind, kind), attribute.String(names.MetricLabelOutcome, outcome))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != names.BrokerMintsMetric {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Attributes.Equals(&want) {
					return dp.Value
				}
			}
		}
	}
	return 0
}

func (f *fixture) wantAudit(line string) {
	f.t.Helper()
	for _, m := range f.log.messages() {
		if m == line {
			return
		}
	}
	f.t.Fatalf("no audit line %q in\n%s", line, strings.Join(f.log.messages(), "\n"))
}

func (f *fixture) wantNoSecrets(s string) {
	f.t.Helper()
	for _, v := range []string{secretKey, secretPass} {
		if strings.Contains(s, v) {
			f.t.Fatalf("secret value in %q", s)
		}
	}
}

func TestMintOK(t *testing.T) {
	f := newFixture(t)
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"accessKeyId": "ASIATEMP", "secretAccessKey": "temp-secret", "sessionToken": "temp-session",
		"expiry": "2026-12-10T11:00:00Z"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("body %v, want %v (no zero fields)", got, want)
	}
	f.wantAudit("credential mint run=env-a/r1 node=n1 credential=aws-a kind=aws expires=2026-12-10T11:00:00Z outcome=ok")
	if n := f.mints("aws", "ok"); n != 1 {
		t.Fatalf("mints ok = %d", n)
	}
	if len(f.minter.reqs) != 1 {
		t.Fatalf("minter calls %d", len(f.minter.reqs))
	}
	r := f.minter.reqs[0]
	if r.Kind != "aws" || r.SessionName != "r1-n1" || r.Permissions == nil || r.Permissions.Actions[0] != "s3:GetObject" {
		t.Fatalf("mint request %+v", r)
	}
	if string(f.minter.secrets[0]["accessKeyId"]) != secretKey {
		t.Fatalf("minter did not get the secret")
	}
	if lm := f.credential().Status.LastMint; lm == nil || !lm.Time.Equal(testNow) {
		t.Fatalf("lastMint %v", lm)
	}
	f.wantNoSecrets(f.log.text())
}

func TestMintRefusedOtherProject(t *testing.T) {
	f := newFixture(t, replace(testCredential("proj-b")))
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	const reason = `credential "aws-a" is not granted to project "proj-a"`
	if e := errorOf(t, rec); e != reason {
		t.Fatalf("error %q", e)
	}
	f.wantAudit("credential mint run=env-a/r1 node=n1 credential=aws-a kind=aws expires=- outcome=refused:" + reason)
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
	if n := f.mints("aws", "refused"); n != 1 {
		t.Fatalf("mints refused = %d", n)
	}
}

func TestMintRefusedUndeclared(t *testing.T) {
	f := newFixture(t)
	rec := f.mint("tok-0", `{"kind":"gcp"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	const reason = `node "n1" has no gcp credential`
	if e := errorOf(t, rec); e != reason {
		t.Fatalf("error %q", e)
	}
	f.wantAudit("credential mint run=env-a/r1 node=n1 credential=- kind=gcp expires=- outcome=refused:" + reason)
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
}

func TestMintAfterGrantRemoved(t *testing.T) {
	f := newFixture(t)
	if rec := f.mint("tok-0", `{"kind":"aws"}`); rec.Code != http.StatusOK {
		t.Fatalf("first mint: %d %s", rec.Code, rec.Body)
	}
	cred := f.credential()
	cred.Spec.Projects = []string{"proj-b"}
	if err := f.c.Update(context.Background(), cred); err != nil {
		t.Fatal(err)
	}
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if e := errorOf(t, rec); e != `credential "aws-a" is not granted to project "proj-a"` {
		t.Fatalf("error %q", e)
	}
	if f.minter.calls.Load() != 1 {
		t.Fatalf("minter calls %d", f.minter.calls.Load())
	}
}

// A namespace that is not (or no longer) an enrolled environment gets no
// credentials, though its project label names a granted project.
func TestMintRefusedNotEnrolled(t *testing.T) {
	f := newFixture(t, replace(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: envNS,
		Labels: map[string]string{names.LabelOwnerProject: project}}}))
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if e := errorOf(t, rec); e != "namespace env-a is not an enrolled environment" {
		t.Fatalf("error %q", e)
	}
	if f.minter.calls.Load() != 0 {
		t.Fatalf("minter calls %d", f.minter.calls.Load())
	}
}

func TestMintRunEnded(t *testing.T) {
	f := newFixture(t, replace(testRun(v1alpha1.RunSucceeded)))
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if e := errorOf(t, rec); e != "run r1 has ended" {
		t.Fatalf("error %q", e)
	}
	f.wantAudit("credential mint run=env-a/r1 node=n1 credential=- kind=aws expires=- outcome=refused:run r1 has ended")
}

func TestMintBadToken(t *testing.T) {
	f := newFixture(t)
	// A token of another audience: authenticated, but not for the broker.
	f.reviewer.add("tok-api", envNS, "p0", "pod-uid-0")
	st := f.reviewer.tokens["tok-api"]
	st.Audiences = []string{"https://kubernetes.default.svc"}
	f.reviewer.tokens["tok-api"] = st
	// A token of a ServiceAccount, not bound to a pod.
	f.reviewer.tokens["tok-sa"] = authv1.TokenReviewStatus{Authenticated: true, Audiences: []string{names.BrokerAudience},
		User: authv1.UserInfo{Username: "system:serviceaccount:env-a:default"}}
	// Not authenticated, though it names a pod.
	f.reviewer.add("tok-unauth", envNS, "p0", "pod-uid-0")
	st = f.reviewer.tokens["tok-unauth"]
	st.Authenticated = false
	f.reviewer.tokens["tok-unauth"] = st
	// No status.audiences: checked against the API server's audience only.
	f.reviewer.add("tok-noaud", envNS, "p0", "pod-uid-0")
	st = f.reviewer.tokens["tok-noaud"]
	st.Audiences = nil
	f.reviewer.tokens["tok-noaud"] = st
	// Two pod names in the extra claims.
	f.reviewer.add("tok-two", envNS, "p0", "pod-uid-0")
	st = f.reviewer.tokens["tok-two"]
	st.User.Extra[extraPodName] = authv1.ExtraValue{"p0", "p1"}
	f.reviewer.tokens["tok-two"] = st
	toks := []string{"", "nope", "tok-api", "tok-sa", "tok-unauth", "tok-noaud", "tok-two"}
	for _, tok := range toks {
		rec := f.mint(tok, `{"kind":"aws"}`)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("token %q: status %d: %s", tok, rec.Code, rec.Body)
		}
		if errorOf(t, rec) == "" {
			t.Fatalf("token %q: no error", tok)
		}
	}
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
	if n := f.mints("aws", "refused"); n != int64(len(toks)) {
		t.Fatalf("mints refused = %d", n)
	}
}

func TestMintPodUIDMismatch(t *testing.T) {
	f := newFixture(t)
	// The token of a deleted pod p0, reused after a new p0 was made.
	f.reviewer.add("tok-old", envNS, "p0", "old-uid")
	rec := f.mint("tok-old", `{"kind":"aws"}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
	// A token of a pod that is gone.
	f.reviewer.add("tok-gone", envNS, "p9", "uid-9")
	if rec := f.mint("tok-gone", `{"kind":"aws"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("gone pod: status %d: %s", rec.Code, rec.Body)
	}
}

func TestMintForgedPod(t *testing.T) {
	// A pod someone made by hand, with the labels of a node pod copied,
	// and one owned by another Run of the same name (an old UID).
	forged := testPod("forged", "uid-f")
	forged.OwnerReferences = nil
	stale := testPod("stale", "uid-s")
	stale.OwnerReferences[0].UID = "old-run-uid"
	otherNode := testPod("other", "uid-o")
	otherNode.Labels[names.LabelNode] = "n2"
	f := newFixture(t, replace(forged), replace(stale), replace(otherNode))
	f.reviewer.add("tok-f", envNS, "forged", "uid-f")
	f.reviewer.add("tok-s", envNS, "stale", "uid-s")
	f.reviewer.add("tok-o", envNS, "other", "uid-o")
	for tok, want := range map[string]string{
		"tok-f": "pod forged is not a node pod of a run",
		"tok-s": "pod stale is not a node pod of run r1",
		"tok-o": `node "n2" is not in run r1`,
	} {
		rec := f.mint(tok, `{"kind":"aws"}`)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: status %d: %s", tok, rec.Code, rec.Body)
		}
		if e := errorOf(t, rec); e != want {
			t.Fatalf("%s: error %q, want %q", tok, e, want)
		}
	}
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
}

func TestMintConcurrentReplicas(t *testing.T) {
	const n = 8
	var opts []func(*[]client.Object)
	for i := 1; i <= n; i++ {
		opts = append(opts, replace(testPod(fmt.Sprintf("rep-%d", i), fmt.Sprintf("uid-rep-%d", i))))
	}
	f := newFixture(t, opts...)
	for i := 1; i <= n; i++ {
		f.reviewer.add(fmt.Sprintf("tok-rep-%d", i), envNS, fmt.Sprintf("rep-%d", i), fmt.Sprintf("uid-rep-%d", i))
	}
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i] = f.mint(fmt.Sprintf("tok-rep-%d", i+1), `{"kind":"aws"}`).Code
		}()
	}
	wg.Wait()
	for i, c := range codes {
		if c != http.StatusOK {
			t.Fatalf("replica %d: status %d", i+1, c)
		}
	}
	if got := f.minter.calls.Load(); got != n {
		t.Fatalf("minter calls %d", got)
	}
	if got := f.mints("aws", "ok"); got != n {
		t.Fatalf("mints ok = %d", got)
	}
	if f.credential().Status.LastMint == nil {
		t.Fatal("lastMint not set")
	}
}

func TestMintSourceFailureStatus(t *testing.T) {
	f := newFixture(t)
	f.minter.err = errors.New("sts: AccessDenied for key " + secretKey + " with secret " + secretPass)
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	f.wantNoSecrets(rec.Body.String())
	if !strings.Contains(errorOf(t, rec), "AccessDenied") {
		t.Fatalf("error %q does not say why", errorOf(t, rec))
	}
	st := f.credential().Status
	if st.LastFailure == "" || st.LastFailureTime == nil || !st.LastFailureTime.Time.Equal(testNow) {
		t.Fatalf("status %+v", st)
	}
	f.wantNoSecrets(st.LastFailure)
	f.wantNoSecrets(f.log.text())
	if n := f.mints("aws", "error"); n != 1 {
		t.Fatalf("mints error = %d", n)
	}
}

// A source's failure is logged in the minter's own words with the HTTP
// status the source answered, never with its cause's text: an oauth2
// RetrieveError, for one, echoes the response body.
func TestMintSourceFailureLog(t *testing.T) {
	f := newFixture(t)
	const echoed = "BODY-ECHO-of-the-response"
	f.minter.err = &SourceError{Msg: "google token endpoint: invalid_grant", Permanent: true, Code: http.StatusBadRequest,
		Cause: errors.New(`oauth2: "invalid_grant" "` + echoed + `"`)}
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	log := f.log.text()
	if !strings.Contains(log, "broker: source failed") || !strings.Contains(log, "google token endpoint: invalid_grant") ||
		!strings.Contains(log, "status=400") {
		t.Fatalf("log does not say why:\n%s", log)
	}
	if strings.Contains(log, echoed) {
		t.Fatalf("log holds the cause's text:\n%s", log)
	}

	// Without a status (no answer), no status is logged.
	f = newFixture(t)
	f.minter.err = &SourceError{Msg: "aws sts: timed out", Cause: errors.New("dial tcp: " + echoed)}
	f.mint("tok-0", `{"kind":"aws"}`)
	log = f.log.text()
	if !strings.Contains(log, "aws sts: timed out") || strings.Contains(log, "status=") || strings.Contains(log, echoed) {
		t.Fatalf("log:\n%s", log)
	}
}

func TestMintSecretMissing(t *testing.T) {
	f := newFixture(t)
	if err := f.c.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: names.CredentialsNamespace}}); err != nil {
		t.Fatal(err)
	}
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if f.credential().Status.LastFailure == "" {
		t.Fatal("lastFailure not set")
	}
}

// Material left by an earlier Credential of the same name (owned by
// another UID), or made without an owner, is not minted from: the new
// Credential gets nothing until its own material is written.
func TestMintRefusedStaleMaterial(t *testing.T) {
	for name, owner := range map[string]types.UID{"other owner": "cred-uid-old", "no owner": ""} {
		s := credSecret(owner)
		if owner == "" {
			s.OwnerReferences = nil
		}
		f := newFixture(t, replace(s))
		rec := f.mint("tok-0", `{"kind":"aws"}`)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "material was not written for this credential") {
			t.Fatalf("%s: status %d: %s", name, rec.Code, rec.Body)
		}
		if f.minter.calls.Load() != 0 {
			t.Fatalf("%s: minted from stale material", name)
		}
		if strings.Contains(rec.Body.String(), secretPass) || strings.Contains(f.log.text(), secretPass) {
			t.Fatalf("%s: material leaked", name)
		}
		if !strings.Contains(f.credential().Status.LastFailure, "material was not written") {
			t.Fatalf("%s: lastFailure %q", name, f.credential().Status.LastFailure)
		}
	}
}

func TestMintBody(t *testing.T) {
	f := newFixture(t)
	for _, body := range []string{
		``,
		`{"kind":"aws","extra":1}`,
		`{"kind":"aws"} {"kind":"aws"}`,
		`{"kind":"` + strings.Repeat("a", 5000) + `"}`,
		`{"kind":"azure"}`,
	} {
		rec := f.mint("tok-0", body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %.40q: status %d: %s", body, rec.Code, rec.Body)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/mint", nil)
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /v1/mint: %d", rec.Code)
	}
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
}

func TestMintReviewUnavailable(t *testing.T) {
	f := newFixture(t)
	f.reviewer.err = errors.New("connection refused")
	rec := f.mint("tok-0", `{"kind":"aws"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "connection refused") {
		t.Fatalf("cause in the body: %s", rec.Body)
	}
	logs := f.log.text()
	if !strings.Contains(logs, "connection refused") || strings.Contains(logs, "tok-0") {
		t.Fatalf("log should hold the cause and never the token:\n%s", logs)
	}
}

func TestLastMintThrottled(t *testing.T) {
	f := newFixture(t)
	now := testNow
	f.h = New(Config{Client: f.c, Minters: map[string]Minter{"aws-assume-role": f.minter}, Reviewer: f.reviewer,
		Log: slog.New(f.log), Now: func() time.Time { return now }})
	f.mint("tok-0", `{"kind":"aws"}`)
	now = testNow.Add(30 * time.Second)
	f.mint("tok-0", `{"kind":"aws"}`)
	if lm := f.credential().Status.LastMint; !lm.Time.Equal(testNow) {
		t.Fatalf("lastMint %v written again within a minute", lm)
	}
	now = testNow.Add(61 * time.Second)
	f.mint("tok-0", `{"kind":"aws"}`)
	if lm := f.credential().Status.LastMint; !lm.Time.Equal(now) {
		t.Fatalf("lastMint %v, want %v", lm, now)
	}
}

func TestHealthz(t *testing.T) {
	f := newFixture(t)
	rec := httptest.NewRecorder()
	f.h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz %d", rec.Code)
	}
}

func TestMintPodEnded(t *testing.T) {
	done := testPod("done", "uid-done")
	done.Status.Phase = corev1.PodSucceeded
	failed := testPod("failed", "uid-failed")
	failed.Status.Phase = corev1.PodFailed
	going := testPod("going", "uid-going")
	going.DeletionTimestamp = &metav1.Time{Time: testNow}
	going.Finalizers = []string{"test/hold"}
	f := newFixture(t, replace(done), replace(failed), replace(going))
	for _, p := range []*corev1.Pod{done, failed, going} {
		tok := "tok-" + p.Name
		f.reviewer.add(tok, envNS, p.Name, string(p.UID))
		rec := f.mint(tok, `{"kind":"aws"}`)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: status %d: %s", p.Name, rec.Code, rec.Body)
		}
		want := "pod " + p.Name + " has ended"
		if e := errorOf(t, rec); e != want {
			t.Fatalf("%s: error %q", p.Name, e)
		}
		f.wantAudit("credential mint run=- node=n1 credential=- kind=aws expires=- outcome=refused:" + want)
	}
	if f.minter.calls.Load() != 0 {
		t.Fatal("minter called")
	}
}

func TestRedactKeyFile(t *testing.T) {
	const keyBody1 = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj"
	const keyBody2 = "MZsEXAMPLEexampleEXAMPLEexampleEXAMPLEexampleEXAMPLEexample0123ab"
	pem := "-----BEGIN PRIVATE KEY-----\n" + keyBody1 + "\n" + keyBody2 + "\n-----END PRIVATE KEY-----\n"
	keyJSON, err := json.Marshal(map[string]string{
		"type":           "service_account",
		"project_id":     "my-project",
		"private_key_id": "0123456789abcdef0123456789abcdef01234567",
		"private_key":    pem,
		"client_email":   "sa@my-project.iam.gserviceaccount.com",
	})
	if err != nil {
		t.Fatal(err)
	}
	secret := map[string][]byte{"key.json": keyJSON, "token": []byte("static-token-value")}
	escaped, _ := json.Marshal(pem)
	for _, leak := range []string{
		"oauth2: cannot fetch token: key 0123456789abcdef0123456789abcdef01234567 rejected",
		"bad key line " + keyBody1,
		"parse: " + keyBody2 + " at line 3",
		"raw " + string(escaped),
		"whole " + string(keyJSON),
		"b64 " + base64.StdEncoding.EncodeToString([]byte("static-token-value")),
		"plain static-token-value",
	} {
		got := redact(leak, secret)
		for _, v := range []string{"0123456789abcdef0123456789abcdef01234567", keyBody1, keyBody2,
			"static-token-value", base64.StdEncoding.EncodeToString([]byte("static-token-value"))} {
			if strings.Contains(got, v) {
				t.Fatalf("redact(%.40q) = %q still holds %.20q", leak, got, v)
			}
		}
		if !strings.Contains(got, "[redacted]") {
			t.Fatalf("redact(%.40q) = %q", leak, got)
		}
	}
	if got := redact("project my-project denied", secret); got != "project my-project denied" {
		t.Fatalf("short field redacted: %q", got)
	}
}
