package broker

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
)

const (
	gcpKeyEmail   = "minter@proj-x.iam.gserviceaccount.com"
	gcpKeyProject = "proj-x"
	gcpTarget     = "target@proj-y.iam.gserviceaccount.com"
	awsKeyID      = "AKIATESTKEYID00001"
	awsSecret     = "aws/secret+access/key/value0001"
)

var (
	rsaOnce sync.Once
	rsaPEM  []byte
)

// testKeyJSON is a service-account key file whose token_uri is the real
// one: the Sources' GoogleTokenURL must win over it.
func testKeyJSON(t *testing.T) []byte {
	t.Helper()
	rsaOnce.Do(func() {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic(err)
		}
		rsaPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: must(x509.MarshalPKCS8PrivateKey(k))})
	})
	b, err := json.Marshal(map[string]string{
		"type":           "service_account",
		"project_id":     gcpKeyProject,
		"private_key_id": "0123456789abcdef0123456789abcdef01234567",
		"private_key":    string(rsaPEM),
		"client_email":   gcpKeyEmail,
		"client_id":      "123456789012345678901",
		"token_uri":      "https://oauth2.googleapis.com/token",
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// jwtClaims are the claims of a jwt-bearer assertion the fake token
// endpoint received.
func jwtClaims(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	if g := r.PostForm.Get("grant_type"); g != "urn:ietf:params:oauth:grant-type:jwt-bearer" {
		t.Errorf("grant_type %q", g)
	}
	parts := strings.Split(r.PostForm.Get("assertion"), ".")
	if len(parts) != 3 {
		t.Fatalf("assertion has %d parts", len(parts))
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var c map[string]any
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func gcpCred(typ string) *v1alpha1.Credential {
	c := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: "g"}}
	c.Spec.Kind = kindGCP
	c.Spec.Source.Type = typ
	if typ == sourceGCPImpersonate {
		c.Spec.Source.ServiceAccount = gcpTarget
	}
	return c
}

func awsCred(typ, region string) *v1alpha1.Credential {
	c := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: "a"}}
	c.Spec.Kind = kindAWS
	c.Spec.Source.Type = typ
	c.Spec.Source.Region = region
	if typ == sourceAWSAssumeRole {
		c.Spec.Source.RoleARN = "arn:aws:iam::123456789012:role/reader"
		c.Spec.Source.ExternalID = "ext-123"
	}
	return c
}

func awsSecretData() map[string][]byte {
	return map[string][]byte{"accessKeyId": []byte(awsKeyID), "secretAccessKey": []byte(awsSecret)}
}

func TestGCPKeyMint(t *testing.T) {
	var claims map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims = jwtClaims(t, r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"ya29.minted","token_type":"Bearer","expires_in":3599}`)
	}))
	defer srv.Close()

	m := NewMinters(Sources{GoogleTokenURL: srv.URL, HTTPClient: srv.Client()})[sourceGCPKey]
	before := time.Now()
	got, err := m.Mint(context.Background(), gcpCred(sourceGCPKey), map[string][]byte{"key.json": testKeyJSON(t)},
		MintRequest{Kind: kindGCP, Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_only", "https://www.googleapis.com/auth/bigquery"}})
	if err != nil {
		t.Fatal(err)
	}
	if claims["scope"] != "https://www.googleapis.com/auth/devstorage.read_only https://www.googleapis.com/auth/bigquery" {
		t.Errorf("scope claim %v", claims["scope"])
	}
	if claims["iss"] != gcpKeyEmail || claims["aud"] != srv.URL {
		t.Errorf("claims %v", claims)
	}
	if got.Token != "ya29.minted" || got.ServiceAccountEmail != gcpKeyEmail || got.ProjectID != gcpKeyProject {
		t.Errorf("minted %+v", got)
	}
	if lo, hi := before.Add(3599*time.Second), time.Now().Add(3599*time.Second); got.Expiry.Before(lo) || got.Expiry.After(hi) {
		t.Errorf("expiry %v not in [%v, %v]", got.Expiry, lo, hi)
	}
	if got.AccessKeyID != "" || got.SecretAccessKey != "" || got.Values != nil {
		t.Errorf("minted %+v", got)
	}

	// No scopes on the need: cloud-platform.
	if _, err := m.Mint(context.Background(), gcpCred(sourceGCPKey), map[string][]byte{"key.json": testKeyJSON(t)}, MintRequest{Kind: kindGCP}); err != nil {
		t.Fatal(err)
	}
	if claims["scope"] != scopeCloudPlatform {
		t.Errorf("default scope %v", claims["scope"])
	}
}

func TestGCPKeyBadMaterial(t *testing.T) {
	m := NewMinters(Sources{GoogleTokenURL: "http://127.0.0.1:1"})[sourceGCPKey]
	for name, secret := range map[string]map[string][]byte{
		"missing": {},
		"garbage": {"key.json": []byte("not json")},
	} {
		_, err := m.Mint(context.Background(), gcpCred(sourceGCPKey), secret, MintRequest{Kind: kindGCP})
		var se *SourceError
		if !errors.As(err, &se) || !se.Permanent {
			t.Errorf("%s: err %v, want a permanent SourceError", name, err)
		}
	}
}

func TestGCPImpersonate(t *testing.T) {
	var baseScope any
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		baseScope = jwtClaims(t, r)["scope"]
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"base-token","token_type":"Bearer","expires_in":3600}`)
	}))
	defer tokenSrv.Close()
	var path, auth string
	var body map[string]any
	iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, auth = r.URL.Path, r.Header.Get("Authorization")
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"accessToken":"ya29.impersonated","expireTime":"2026-12-10T11:00:00Z"}`)
	}))
	defer iamSrv.Close()

	m := NewMinters(Sources{GoogleTokenURL: tokenSrv.URL, IAMCredentialsEndpoint: iamSrv.URL + "/", HTTPClient: http.DefaultClient})[sourceGCPImpersonate]
	got, err := m.Mint(context.Background(), gcpCred(sourceGCPImpersonate), map[string][]byte{"key.json": testKeyJSON(t)},
		MintRequest{Kind: kindGCP, Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_write"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := "/v1/projects/-/serviceAccounts/" + gcpTarget + ":generateAccessToken"; path != want {
		t.Errorf("path %q, want %q", path, want)
	}
	if auth != "Bearer base-token" {
		t.Errorf("authorization %q", auth)
	}
	if baseScope != scopeCloudPlatform {
		t.Errorf("base scope %v", baseScope)
	}
	if fmt.Sprint(body["scope"]) != "[https://www.googleapis.com/auth/devstorage.read_write]" || body["lifetime"] != "3600s" {
		t.Errorf("body %v", body)
	}
	want := &Minted{Token: "ya29.impersonated", ServiceAccountEmail: gcpTarget, ProjectID: "proj-y",
		Expiry: time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC)}
	if got.Token != want.Token || got.ServiceAccountEmail != want.ServiceAccountEmail || got.ProjectID != want.ProjectID || !got.Expiry.Equal(want.Expiry) {
		t.Errorf("minted %+v, want %+v", got, want)
	}
}

// stsServer is a fake STS: it records the form and Authorization of each
// request and answers with respond.
type stsServer struct {
	*httptest.Server
	mu   sync.Mutex
	form url.Values
	auth string
}

func newSTS(t *testing.T, respond func(w http.ResponseWriter, action string)) *stsServer {
	s := &stsServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		s.mu.Lock()
		s.form, s.auth = r.PostForm, r.Header.Get("Authorization")
		s.mu.Unlock()
		w.Header().Set("Content-Type", "text/xml")
		respond(w, r.PostForm.Get("Action"))
	}))
	t.Cleanup(s.Close)
	return s
}

func stsOK(w http.ResponseWriter, action string) {
	_, _ = fmt.Fprintf(w, `<%[1]sResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <%[1]sResult>
    <Credentials>
      <AccessKeyId>ASIATEMPKEY</AccessKeyId>
      <SecretAccessKey>tempsecret</SecretAccessKey>
      <SessionToken>tempsession</SessionToken>
      <Expiration>2026-12-10T11:00:00Z</Expiration>
    </Credentials>
  </%[1]sResult>
  <ResponseMetadata><RequestId>req-1</RequestId></ResponseMetadata>
</%[1]sResponse>`, action)
}

func wantAWSMinted(t *testing.T, got *Minted) {
	t.Helper()
	if got.AccessKeyID != "ASIATEMPKEY" || got.SecretAccessKey != "tempsecret" || got.SessionToken != "tempsession" ||
		!got.Expiry.Equal(time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC)) || got.Token != "" {
		t.Fatalf("minted %+v", got)
	}
}

func TestAWSSessionToken(t *testing.T) {
	sts := newSTS(t, stsOK)
	m := NewMinters(Sources{STSEndpoint: sts.URL, HTTPClient: sts.Client()})[sourceAWSKeys]
	for _, region := range []string{"", "eu-west-1"} {
		got, err := m.Mint(context.Background(), awsCred(sourceAWSKeys, region), awsSecretData(), MintRequest{Kind: kindAWS, SessionName: "r1-n1"})
		if err != nil {
			t.Fatal(err)
		}
		wantAWSMinted(t, got)
		if sts.form.Get("Action") != "GetSessionToken" || sts.form.Get("DurationSeconds") != "3600" {
			t.Errorf("form %v", sts.form)
		}
		wantRegion := region
		if wantRegion == "" {
			wantRegion = "us-east-1"
		}
		if !strings.Contains(sts.auth, "Credential="+awsKeyID+"/") || !strings.Contains(sts.auth, "/"+wantRegion+"/sts/aws4_request") {
			t.Errorf("region %q: authorization %q", region, sts.auth)
		}
	}
}

// hostRecorder answers every request with an STS success and records the
// hosts asked: the production endpoints, without the network.
type hostRecorder struct {
	mu    sync.Mutex
	hosts []string
}

func (h *hostRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	h.mu.Lock()
	h.hosts = append(h.hosts, r.URL.Host)
	h.mu.Unlock()
	_ = r.ParseForm()
	rec := httptest.NewRecorder()
	stsOK(rec, r.PostForm.Get("Action"))
	return rec.Result(), nil
}

func TestAWSEndpointDefault(t *testing.T) {
	rt := &hostRecorder{}
	m := NewMinters(Sources{HTTPClient: &http.Client{Transport: rt}})[sourceAWSKeys]
	for _, region := range []string{"", "eu-west-1"} {
		if _, err := m.Mint(context.Background(), awsCred(sourceAWSKeys, region), awsSecretData(), MintRequest{Kind: kindAWS}); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"sts.us-east-1.amazonaws.com", "sts.eu-west-1.amazonaws.com"}; fmt.Sprint(rt.hosts) != fmt.Sprint(want) {
		t.Fatalf("hosts %v, want %v", rt.hosts, want)
	}
}

func TestAWSAssumeRolePolicy(t *testing.T) {
	sts := newSTS(t, stsOK)
	m := NewMinters(Sources{STSEndpoint: sts.URL, HTTPClient: sts.Client()})[sourceAWSAssumeRole]
	session := sessionName("nightly-ingest-"+strings.Repeat("x", 40), "load/to:warehouse "+strings.Repeat("y", 30))
	got, err := m.Mint(context.Background(), awsCred(sourceAWSAssumeRole, ""), awsSecretData(), MintRequest{
		Kind:        kindAWS,
		Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject", "s3:ListBucket"}, Resources: []string{"arn:aws:s3:::b", "arn:aws:s3:::b/*"}},
		SessionName: session,
	})
	if err != nil {
		t.Fatal(err)
	}
	wantAWSMinted(t, got)
	f := sts.form
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket"],"Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]}]}`
	if f.Get("Action") != "AssumeRole" || f.Get("RoleArn") != "arn:aws:iam::123456789012:role/reader" ||
		f.Get("ExternalId") != "ext-123" || f.Get("DurationSeconds") != "3600" || f.Get("Policy") != policy {
		t.Errorf("form %v", f)
	}
	sn := f.Get("RoleSessionName")
	if sn != session || len(sn) > 64 || !regexp.MustCompile(`^[\w+=,.@-]{2,64}$`).MatchString(sn) {
		t.Errorf("session name %q", sn)
	}

	// Actions without resources: Resource "*" (the role's own policy still bounds it).
	if _, err := m.Mint(context.Background(), awsCred(sourceAWSAssumeRole, ""), awsSecretData(), MintRequest{
		Kind: kindAWS, Permissions: &v1alpha1.AWSPermissions{Actions: []string{"sqs:SendMessage"}}, SessionName: "r1-n1",
	}); err != nil {
		t.Fatal(err)
	}
	if p := sts.form.Get("Policy"); p != `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sqs:SendMessage"],"Resource":["*"]}]}` {
		t.Errorf("policy %s", p)
	}

	// No permissions: refused, never an unscoped session.
	_, err = m.Mint(context.Background(), awsCred(sourceAWSAssumeRole, ""), awsSecretData(), MintRequest{Kind: kindAWS, SessionName: "r1-n1"})
	var se *SourceError
	if !errors.As(err, &se) || !se.Permanent {
		t.Errorf("no permissions: err %v", err)
	}
}

func TestSessionName(t *testing.T) {
	charset := regexp.MustCompile(`^[\w+=,.@-]+$`)
	for _, c := range [][2]string{
		{"r1", "n1"},
		{"run", "a b/c:d"},
		{strings.Repeat("r", 60), "node-1"},
		{strings.Repeat("r", 60), "node-2"},
		{strings.Repeat("r", 70), "n"},
	} {
		s := sessionName(c[0], c[1])
		if len(s) > 64 || len(s) < 2 || !charset.MatchString(s) {
			t.Errorf("%q: session name %q", c, s)
		}
	}
	if s := sessionName("r1", "n1"); s != "r1-n1" {
		t.Errorf("short name changed: %q", s)
	}
	if s := sessionName("run", "a b/c:d"); s != "run-a_b_c_d" {
		t.Errorf("sanitised %q", s)
	}
	a, b := sessionName(strings.Repeat("r", 60), "node-1"), sessionName(strings.Repeat("r", 60), "node-2")
	if a == b {
		t.Errorf("truncated names collide: %q", a)
	}
}

func TestStaticValues(t *testing.T) {
	m := NewMinters(Sources{})[sourceStatic]
	c := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: "s"}}
	c.Spec.Kind, c.Spec.Source.Type = kindStatic, sourceStatic
	got, err := m.Mint(context.Background(), c, map[string][]byte{"username": []byte("u"), "password": []byte("p w")}, MintRequest{Kind: kindStatic})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Values) != 2 || got.Values["username"] != "u" || got.Values["password"] != "p w" || !got.Expiry.IsZero() || got.Token != "" {
		t.Fatalf("minted %+v", got)
	}
	_, err = m.Mint(context.Background(), c, map[string][]byte{}, MintRequest{Kind: kindStatic})
	var se *SourceError
	if !errors.As(err, &se) || !se.Permanent {
		t.Errorf("empty secret: err %v", err)
	}
}

func TestSourceErrorsRedacted(t *testing.T) {
	keyJSON := testKeyJSON(t)
	var key map[string]string
	_ = json.Unmarshal(keyJSON, &key)
	secrets := []string{awsKeyID, awsSecret, key["private_key_id"], strings.Split(key["private_key"], "\n")[1]}
	noSecrets := func(name, s string) {
		t.Helper()
		for _, v := range secrets {
			if strings.Contains(s, v) {
				t.Errorf("%s: secret %.12q… in %q", name, v, s)
			}
		}
	}

	// STS 403 echoing the key id and secret.
	sts := newSTS(t, func(w http.ResponseWriter, _ string) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>key %s secret %s is not allowed</Message></Error><RequestId>x</RequestId></ErrorResponse>`, awsKeyID, awsSecret)
	})
	for _, typ := range []string{sourceAWSKeys, sourceAWSAssumeRole} {
		_, err := NewMinters(Sources{STSEndpoint: sts.URL})[typ].Mint(context.Background(), awsCred(typ, ""), awsSecretData(), MintRequest{
			Kind: kindAWS, SessionName: "r1-n1", Permissions: &v1alpha1.AWSPermissions{Actions: []string{"s3:GetObject"}}})
		var se *SourceError
		if !errors.As(err, &se) || !se.Permanent || !strings.Contains(err.Error(), "AccessDenied") {
			t.Fatalf("%s: err %v", typ, err)
		}
		noSecrets(typ, err.Error())
	}

	// Google token endpoint 400 echoing the assertion and the key.
	tok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant",
			"error_description": "bad " + key["private_key_id"] + " " + key["private_key"] + " " + r.PostForm.Get("assertion")})
	}))
	defer tok.Close()
	_, err := NewMinters(Sources{GoogleTokenURL: tok.URL})[sourceGCPKey].Mint(context.Background(), gcpCred(sourceGCPKey),
		map[string][]byte{"key.json": keyJSON}, MintRequest{Kind: kindGCP})
	var se *SourceError
	if !errors.As(err, &se) || !se.Permanent || !strings.Contains(err.Error(), "invalid_grant") || strings.Contains(err.Error(), "eyJ") {
		t.Fatalf("gcp-key: err %v", err)
	}
	noSecrets(sourceGCPKey, err.Error())

	// IAM credentials 403.
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"access_token":"base","token_type":"Bearer","expires_in":3600}`)
	}))
	defer ok.Close()
	iam := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"error":{"code":403,"message":"Permission iam.serviceAccounts.getAccessToken denied %s","status":"PERMISSION_DENIED"}}`, key["private_key_id"])
	}))
	defer iam.Close()
	_, err = NewMinters(Sources{GoogleTokenURL: ok.URL, IAMCredentialsEndpoint: iam.URL + "/"})[sourceGCPImpersonate].Mint(context.Background(),
		gcpCred(sourceGCPImpersonate), map[string][]byte{"key.json": keyJSON}, MintRequest{Kind: kindGCP})
	if !errors.As(err, &se) || !se.Permanent || !strings.Contains(err.Error(), "PERMISSION_DENIED") {
		t.Fatalf("gcp-impersonate: err %v", err)
	}
	noSecrets(sourceGCPImpersonate, err.Error())
}

func TestSourceErrorsTransient(t *testing.T) {
	sts := newSTS(t, func(w http.ResponseWriter, _ string) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `<ErrorResponse><Error><Type>Sender</Type><Code>Throttling</Code><Message>Rate exceeded</Message></Error><RequestId>x</RequestId></ErrorResponse>`)
	})
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	cases := map[string]func() error{
		"sts throttling": func() error {
			_, err := NewMinters(Sources{STSEndpoint: sts.URL})[sourceAWSKeys].Mint(context.Background(), awsCred(sourceAWSKeys, ""), awsSecretData(), MintRequest{Kind: kindAWS})
			return err
		},
		"sts 503": func() error {
			_, err := NewMinters(Sources{STSEndpoint: unavailable.URL})[sourceAWSKeys].Mint(context.Background(), awsCred(sourceAWSKeys, ""), awsSecretData(), MintRequest{Kind: kindAWS})
			return err
		},
		"google 503": func() error {
			_, err := NewMinters(Sources{GoogleTokenURL: unavailable.URL})[sourceGCPKey].Mint(context.Background(), gcpCred(sourceGCPKey),
				map[string][]byte{"key.json": testKeyJSON(t)}, MintRequest{Kind: kindGCP})
			return err
		},
		"sts unreachable": func() error {
			_, err := NewMinters(Sources{STSEndpoint: "http://127.0.0.1:1"})[sourceAWSKeys].Mint(context.Background(), awsCred(sourceAWSKeys, ""), awsSecretData(), MintRequest{Kind: kindAWS})
			return err
		},
	}
	for name, run := range cases {
		err := run()
		var se *SourceError
		if !errors.As(err, &se) || se.Permanent {
			t.Errorf("%s: err %v, want a transient SourceError", name, err)
		}
	}
}

// A permanent source failure is a 403 with its reason; a transient one
// stays a 503.
func TestMintSourceFailureCodes(t *testing.T) {
	for _, c := range []struct {
		err  error
		code int
	}{
		{&SourceError{Msg: "sts AssumeRole: AccessDenied", Permanent: true}, http.StatusForbidden},
		{&SourceError{Msg: "sts AssumeRole: Throttling"}, http.StatusServiceUnavailable},
		{errors.New("sts AssumeRole: AccessDenied"), http.StatusServiceUnavailable},
	} {
		f := newFixture(t)
		f.minter.err = c.err
		rec := f.mint("tok-0", `{"kind":"aws"}`)
		if rec.Code != c.code || !strings.Contains(errorOf(t, rec), c.err.Error()) {
			t.Errorf("%v: status %d: %s", c.err, rec.Code, rec.Body)
		}
		if f.credential().Status.LastFailure == "" {
			t.Errorf("%v: lastFailure not set", c.err)
		}
		if n := f.mints("aws", "error"); n != 1 {
			t.Errorf("%v: mints error = %d", c.err, n)
		}
	}
}

// statusError keeps the status code the source answered, for the log.
func TestStatusErrorKeepsCode(t *testing.T) {
	var se *SourceError
	if !errors.As(statusError("aws sts", http.StatusForbidden, "AccessDenied", errors.New("body")), &se) || se.Code != http.StatusForbidden || !se.Permanent {
		t.Fatalf("%+v", se)
	}
	if !errors.As(unreachable("aws sts", errors.New("refused")), &se) || se.Code != 0 {
		t.Fatalf("%+v", se)
	}
}
