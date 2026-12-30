package s3x_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"runnel.stream/runnel/rills/internal/s3fake"
	"runnel.stream/runnel/rills/internal/s3x"
)

func TestURL(t *testing.T) {
	if got := s3x.URL("b", "a b/c"); got != "s3://b/a b/c" {
		t.Fatal(got)
	}
}

func TestRegion(t *testing.T) {
	s3fake.New(t, nil)
	for name, tc := range map[string]struct{ config, region, def, want string }{
		"config":  {"eu-west-1", "eu-west-2", "eu-west-3", "eu-west-1"},
		"env":     {"", "eu-west-2", "eu-west-3", "eu-west-2"},
		"default": {"", "", "eu-west-3", "eu-west-3"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("AWS_REGION", tc.region)
			t.Setenv("AWS_DEFAULT_REGION", tc.def)
			c, err := s3x.New(t.Context(), tc.config)
			if err != nil || c.Options().Region != tc.want {
				t.Fatalf("%v, region %q", err, c.Options().Region)
			}
		})
	}
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	if _, err := s3x.New(t.Context(), ""); err == nil || err.Error() != "config: region is required (or set AWS_REGION)" {
		t.Fatalf("got %v", err)
	}
}

func TestPathStyleOnlyWithEndpoint(t *testing.T) {
	s3fake.New(t, nil)
	c, err := s3x.New(t.Context(), "eu-west-1")
	if err != nil || !c.Options().UsePathStyle {
		t.Fatalf("with an endpoint: %v", err)
	}
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	c, err = s3x.New(t.Context(), "eu-west-1")
	if err != nil || c.Options().UsePathStyle {
		t.Fatalf("without an endpoint: %v", err)
	}
}

func getErr(t *testing.T, ctx context.Context, bucket, key string) error {
	t.Helper()
	c, err := s3x.New(ctx, "eu-west-1")
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err == nil {
		out.Body.Close()
		t.Fatal("no error")
	}
	return err
}

// clean fails when an explanation carries what must not be logged.
func clean(t *testing.T, s string) {
	t.Helper()
	for _, bad := range []string{s3fake.RequestID, s3fake.HostID, s3fake.AccessKeyID, s3fake.SecretAccessKey,
		"RequestID", "HostID", "Signature", "tok-secret", "\n"} {
		if strings.Contains(s, bad) {
			t.Fatalf("%q contains %q", s, bad)
		}
	}
}

func TestExplainAPIErrors(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "a"})
	check := func(err error, code, words string) {
		t.Helper()
		if !strings.Contains(err.Error(), s3fake.RequestID) {
			t.Fatalf("the SDK's error has no request id, the test shows nothing: %v", err)
		}
		got := s3x.Explain(err)
		clean(t, got)
		if !strings.HasPrefix(got, code+": ") || !strings.Contains(got, words) {
			t.Fatalf("got %q", got)
		}
	}
	check(getErr(t, t.Context(), "b", "nope"), "NoSuchKey", "no such object")
	check(getErr(t, t.Context(), "nope", "a"), "NoSuchBucket", "no such bucket")
	f.Deny("GetObject")
	check(getErr(t, t.Context(), "b", "a"), "AccessDenied", "not allowed")
}

// An answer whose message quotes the request (as SignatureDoesNotMatch and
// InvalidAccessKeyId do) is reduced to its code.
func TestExplainDropsServerMessage(t *testing.T) {
	s3fake.New(t, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		w.Write([]byte(`<Error><Code>OddCode</Code><Message>key ` + s3fake.AccessKeyID + ` tok-secret</Message></Error>`))
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	got := s3x.Explain(getErr(t, t.Context(), "b", "a"))
	clean(t, got)
	if got != "OddCode: S3 refused the request (HTTP 418)" {
		t.Fatalf("got %q", got)
	}
}

func TestExplainRedirect(t *testing.T) {
	s3fake.New(t, nil)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTemporaryRedirect)
		w.Write([]byte(`<Error><Code>TemporaryRedirect</Code><Message>m</Message></Error>`))
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	want := "TemporaryRedirect: the bucket was just created or is in another region: try again, or set region to the bucket's"
	if got := s3x.Explain(getErr(t, t.Context(), "b", "a")); got != want {
		t.Fatalf("got %q", got)
	}
}

// Another server's answer would pass for the object, and one on another port
// would get the signed request.
func TestRedirect(t *testing.T) {
	s3fake.New(t, nil)
	var elsewhere, hops atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		elsewhere.Add(1)
		w.Write([]byte("not the object"))
	}))
	defer other.Close()
	var status int
	var target string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hops.Add(1)
		if r.URL.Path == "/same" {
			w.Write([]byte("x"))
			return
		}
		w.Header().Set("Location", target)
		w.WriteHeader(status)
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	for _, status = range []int{301, 302, 307, 308} {
		for _, target = range []string{other.URL + "/b/a", strings.Replace(other.URL, "127.0.0.1", "localhost", 1) + "/b/a",
			strings.Replace(srv.URL, "http://", "https://", 1) + "/same"} {
			err := getErr(t, t.Context(), "b", "a")
			clean(t, s3x.Explain(err))
			c, cerr := s3x.New(t.Context(), "")
			if cerr != nil {
				t.Fatal(cerr)
			}
			if _, err := c.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("a"), Body: strings.NewReader("secret")}); err == nil {
				t.Errorf("%d to %s: no error for a write", status, target)
			}
		}
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("%d requests went to another server", n)
	}
	// The same server is followed, though not for ever.
	c, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	status, target = 307, "/same"
	out, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("a")})
	if err != nil {
		t.Fatal(err)
	}
	out.Body.Close()
	target = "/b/a"
	hops.Store(0)
	_ = getErr(t, t.Context(), "b", "a")
	if n := hops.Load(); n != 10 {
		t.Errorf("%d requests, want 10", n)
	}
}

// shield keeps the clients from this machine's credentials.
func shield(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	for _, k := range []string{"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"} {
		p := filepath.Join(home, k)
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(k, p)
	}
}

// A redirect that turns a PUT into a GET is not followed on the same server
// either: the GET would succeed, with nothing stored.
func TestRedirectChangesMethod(t *testing.T) {
	s3fake.New(t, nil)
	shield(t)
	var followed atomic.Int32
	status := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/same" {
			followed.Add(1)
			return
		}
		w.Header().Set("Location", "/same")
		w.WriteHeader(status)
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	c, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, status = range []int{301, 302, 303} {
		_, err := c.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String("b"), Key: aws.String("a"), Body: strings.NewReader("x")})
		if err == nil {
			t.Errorf("%d: a write that stored nothing succeeds", status)
		}
	}
	if n := followed.Load(); n != 0 {
		t.Errorf("%d followed", n)
	}
}

// S3 gives a 301 without a body for a bucket of another region.
func TestExplainMoved(t *testing.T) {
	s3fake.New(t, nil)
	shield(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusMovedPermanently)
	}))
	defer srv.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	want := "MovedPermanently: the bucket is in another region: set region to the bucket's"
	if got := s3x.Explain(getErr(t, t.Context(), "b", "a")); got != want {
		t.Errorf("got %q", got)
	}
}

func TestNewUnguarded(t *testing.T) {
	s3fake.New(t, nil)
	shield(t)
	no := errors.New("cannot be limited")
	defer s3x.SetGuard(func(c s3.HTTPClient) (s3.HTTPClient, error) { return c, no })()
	if c, err := s3x.New(t.Context(), ""); !errors.Is(err, no) || c != nil {
		t.Errorf("%v, %v", c, err)
	}
}

// The same host name over http is another server: its port is another, and
// the request would be sent in the clear.
func TestRedirectToPlainHTTP(t *testing.T) {
	var secure, plain atomic.Int32
	to := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { plain.Add(1) }))
	defer to.Close()
	from := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secure.Add(1)
		w.Header().Set("Location", "http://bucket.test/k")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer from.Close()
	sdk := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.Proxy = nil
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			switch addr {
			case "bucket.test:443":
				addr = from.Listener.Addr().String()
			case "bucket.test:80":
				addr = to.Listener.Addr().String()
			default:
				return nil, errors.New("not in a test: " + addr)
			}
			return new(net.Dialer).DialContext(ctx, network, addr)
		}
	})
	c, err := s3x.SameServer(sdk)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.NewRequest(http.MethodGet, "https://bucket.test/k", nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusTemporaryRedirect || secure.Load() != 1 || plain.Load() != 0 {
		t.Errorf("status %d after %d requests, and %d in the clear", res.StatusCode, secure.Load(), plain.Load())
	}
	// One that cannot be guarded is not used.
	if c, err := s3x.SameServer(http.DefaultClient); err == nil {
		t.Errorf("%T", c)
	}
}

// LogURL keeps a key from breaking its log line in two.
func TestLogURL(t *testing.T) {
	for key, want := range map[string]string{
		"a b/ü": "s3://b/a b/ü", "a\n{\"runnel\":1}": `"s3://b/a\n{\"runnel\":1}"`, "\x01": `"s3://b/\x01"`,
	} {
		if got := s3x.LogURL("b", key); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

func TestPages(t *testing.T) {
	keys := []string{"p%/\x01", "p%/\n", "p%/ ", "p%/%41", "p%/+", "p%/d \n+/1", "p%/d \n+/2", "p%/ü"}
	objects := map[string]string{"b/other": ""}
	for _, k := range keys {
		objects["b/"+k] = "abc"
	}
	f := s3fake.New(t, objects)
	c, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	var got, prefixes []string
	for page, err := range s3x.Pages(t.Context(), c, &s3.ListObjectsV2Input{Bucket: aws.String("b"), Prefix: aws.String("p%/"), Delimiter: aws.String("/")}) {
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range page.Contents {
			got = append(got, *o.Key)
		}
		for _, p := range page.CommonPrefixes {
			prefixes = append(prefixes, *p.Prefix)
		}
	}
	if want := append(slices.Clone(keys[:5]), "p%/ü"); !slices.Equal(got, want) || !slices.Equal(prefixes, []string{"p%/d \n+/"}) {
		t.Fatalf("%q, prefixes %q", got, prefixes)
	}

	f.Deny("ListObjectsV2")
	n := 0
	for page, err := range s3x.Pages(t.Context(), c, &s3.ListObjectsV2Input{Bucket: aws.String("b")}) {
		if n++; page != nil || err == nil {
			t.Fatalf("%v %v", page, err)
		}
	}
	if n != 1 {
		t.Fatalf("%d steps after an error", n)
	}
}

func TestExplainOtherErrors(t *testing.T) {
	s3fake.New(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := s3x.Explain(getErr(t, ctx, "b", "a")); got != "context canceled" {
		t.Fatalf("cancelled: %q", got)
	}
	t.Setenv("AWS_MAX_ATTEMPTS", "1")
	t.Setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:1")
	got := s3x.Explain(getErr(t, t.Context(), "b", "a"))
	clean(t, got)
	if !strings.HasPrefix(got, "dial tcp 127.0.0.1:1:") {
		t.Fatalf("refused: %q", got)
	}
	if got := s3x.Explain(errors.New("plain")); got != "plain" {
		t.Fatalf("plain: %q", got)
	}
}

// The credentials come from the endpoint the shim serves in a pod.
func TestContainerCredentials(t *testing.T) {
	f := s3fake.New(t, map[string]string{"b/a": "a"})
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	status, body := http.StatusOK, `{"AccessKeyId":"AKIAPOD","SecretAccessKey":"s","Token":"tok-secret","Expiration":"2099-01-01T00:00:00Z"}`
	shim := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "bearer-secret" {
			status = http.StatusUnauthorized
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	}))
	defer shim.Close()
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", shim.URL+"/creds")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "bearer-secret")
	// With the operator's credential the node's env names no endpoint, so
	// that its author cannot have the signed requests sent elsewhere.
	var strayed atomic.Int32
	trap := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { strayed.Add(1) }))
	defer trap.Close()
	s3x.SetTestEndpoint(t, os.Getenv("AWS_ENDPOINT_URL_S3"))
	t.Setenv("AWS_ENDPOINT_URL_S3", trap.URL)
	t.Setenv("AWS_ENDPOINT_URL", trap.URL)
	defer func() {
		if n := strayed.Load(); n != 0 {
			t.Errorf("%d requests went to the endpoint of the env", n)
		}
	}()
	c, err := s3x.New(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("a")})
	if err != nil {
		t.Fatal(err)
	}
	out.Body.Close()
	if got := f.LastAccessKeyID(); got != "AKIAPOD" {
		t.Fatalf("signed with %q", got)
	}

	// A shim that refuses is not taken for an answer of S3.
	status, body = http.StatusForbidden, `{"code":"Denied","message":"tok-secret"}`
	got := s3x.Explain(getErr(t, t.Context(), "b", "a"))
	clean(t, got)
	if got != "no AWS credentials: Denied: the node's aws credential could not be minted; "+
		"see the node's log lines starting \"credential aws:\" and the Credential's grant" {
		t.Fatalf("got %q", got)
	}
	shim.Close()
	got = s3x.Explain(getErr(t, t.Context(), "b", "a"))
	clean(t, got)
	if !strings.HasPrefix(got, "no AWS credentials: dial tcp ") {
		t.Fatalf("got %q", got)
	}
}

// noKeys clears the fake's credentials and makes a listener the machine's
// metadata server; it returns the count of the listener's requests.
func noKeys(t *testing.T) *atomic.Int32 {
	t.Helper()
	s3fake.New(t, nil)
	var n atomic.Int32
	md := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(md.Close)
	for k, v := range map[string]string{"AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "",
		"AWS_EC2_METADATA_DISABLED": "", "AWS_EC2_METADATA_SERVICE_ENDPOINT": md.URL, "AWS_ENDPOINT_URL_S3": md.URL, "AWS_ENDPOINT_URL_STS": md.URL} {
		t.Setenv(k, v)
	}
	return &n
}

func TestWithoutInstanceRole(t *testing.T) {
	n := noKeys(t)
	_, err := s3x.New(t.Context(), "eu-west-1", s3x.WithoutInstanceRole())
	if err == nil || err.Error() != "no AWS credentials: give the node an aws credential" {
		t.Errorf("got %v", err)
	}
	// A profile may name the instance's role as its source.
	cfg := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(cfg, []byte("[default]\nrole_arn = arn:aws:iam::1:role/r\ncredential_source = Ec2InstanceMetadata\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	if c, err := s3x.New(t.Context(), "eu-west-1", s3x.WithoutInstanceRole()); err == nil {
		if _, err := c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: aws.String("b"), Key: aws.String("k")}); err == nil {
			t.Error("a profile reached the instance's role")
		}
	}
	if n := n.Load(); n != 0 {
		t.Errorf("%d requests", n)
	}
}

// Without the option the chain is the SDK's own, the instance's role last.
func TestInstanceRoleByDefault(t *testing.T) {
	n := noKeys(t)
	getErr(t, t.Context(), "b", "k")
	if n.Load() == 0 {
		t.Error("the metadata server was not asked")
	}
}

// The other sources of the chain stay.
func TestWithoutInstanceRoleKeepsSources(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"keys":         {"AWS_ACCESS_KEY_ID": "AKIAX", "AWS_SECRET_ACCESS_KEY": "s"},
		"web identity": {"AWS_WEB_IDENTITY_TOKEN_FILE": "/none", "AWS_ROLE_ARN": "arn:aws:iam::1:role/r"},
		"container":    {"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://127.0.0.1:1/creds"},
	} {
		t.Run(name, func(t *testing.T) {
			noKeys(t)
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := s3x.New(t.Context(), "eu-west-1", s3x.WithoutInstanceRole()); err != nil {
				t.Error(err)
			}
		})
	}
}
