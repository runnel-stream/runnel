package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/rilltest"
)

const secret = "s3cr3t-token-value"

// creds makes a credentials directory with files name/key = value.
func creds(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for p, v := range files {
		f := filepath.Join(dir, filepath.FromSlash(p))
		os.MkdirAll(filepath.Dir(f), 0o755)
		if err := os.WriteFile(f, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// login is the files of a credential for srv: those in kv (name/key, value,
// ...), the key hosts with the server, and for one without TLS the key
// allowPlaintext.
func login(srv *httptest.Server, kv ...string) map[string]string {
	files := map[string]string{}
	for i := 0; i < len(kv); i += 2 {
		files[kv[i]] = kv[i+1]
	}
	name, _, _ := strings.Cut(kv[0], "/")
	files[name+"/hosts"] = srv.Listener.Addr().String()
	if srv.TLS == nil {
		files[name+"/allowPlaintext"] = "true\n"
	}
	return files
}

func runHTTP(t *testing.T, credDir, cfg string, in io.Reader) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), options{configPath: rilltest.Config(t, cfg), credentialsDir: credDir, retryWait: time.Millisecond},
		in, &out, &errb)
	return code, out.String(), errb.String()
}

func TestTransformGETTemplatesAndBearer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+secret {
			http.Error(w, "no auth", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Accept") != "application/json" {
			http.Error(w, "accept", http.StatusBadRequest)
			return
		}
		w.Write([]byte(`{"path":"` + r.URL.EscapedPath() + `","q":"` + r.URL.Query().Get("q") + `","kind":"` + r.URL.Query().Get("kind") + `"}`))
	}))
	defer srv.Close()
	dir := creds(t, login(srv, "api/token", secret+"\n"))
	cfg := `{"url":"` + srv.URL + `/users/{{user.id}}","params":{"q":"{{name}}","kind":"fixed"},
		"headers":{"Accept":"application/json"},"auth":{"credential":"api","type":"bearer","allowPlaintext":true}}`
	in := `{"user":{"id":"a/b"},"name":"x y&z"}` + "\n" + `{"user":{"id":7},"name":"n"}` + "\n"
	code, out, errb := runHTTP(t, dir, cfg, strings.NewReader(in))
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	want := `{"path":"/users/a%2Fb","q":"x y&z","kind":"fixed"}` + "\n" + `{"path":"/users/7","q":"n","kind":"fixed"}` + "\n"
	if out != want {
		t.Fatalf("stdout\n%s\nwant\n%s", out, want)
	}
	if strings.Contains(errb, secret) {
		t.Fatal("secret in the log")
	}
}

func TestTransformPOSTSendsRow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Write([]byte(r.Method + " " + r.Header.Get("Content-Type") + " " + string(b)))
	}))
	defer srv.Close()
	code, out, errb := runHTTP(t, "", `{"method":"POST","url":"`+srv.URL+`"}`, strings.NewReader("{\"a\":1}\n"))
	if code != 0 || out != "POST application/json {\"a\":1}\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
	// A body in the config is sent instead, its templates filled in.
	code, out, errb = runHTTP(t, "", `{"method":"PUT","url":"`+srv.URL+`","body":{"v":"{{a}}"}}`, strings.NewReader("{\"a\":1}\n"))
	if code != 0 || out != "PUT application/json {\"v\":\"1\"}\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
	code, out, errb = runHTTP(t, "", `{"method":"POST","url":"`+srv.URL+`","body":"id={{a}}","headers":{"Content-Type":"text/plain"}}`, strings.NewReader("{\"a\":1}\n"))
	if code != 0 || out != "POST text/plain id=1\n" {
		t.Fatalf("exit %d, stdout %q, stderr %s", code, out, errb)
	}
}

type failReader struct{ t *testing.T }

func (f failReader) Read([]byte) (int, error) {
	f.t.Error("source mode read stdin")
	return 0, io.EOF
}

func TestSourceModeOneRequest(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Write([]byte("a\nb"))
	}))
	defer srv.Close()
	code, out, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`"}`, failReader{t})
	if code != 0 || out != "a\nb\n" || n.Load() != 1 {
		t.Fatalf("exit %d, stdout %q, %d requests, stderr %s", code, out, n.Load(), errb)
	}
}

func TestResponseOutputKeepsErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/json" {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"ok":true}`))
			return
		}
		http.Error(w, "nope", http.StatusNotFound)
	}))
	defer srv.Close()
	code, out, errb := runHTTP(t, "", `{"url":"`+srv.URL+`/{{p}}","output":"response"}`, strings.NewReader("{\"p\":\"json\"}\n{\"p\":\"x\"}\n"))
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errb)
	}
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"status":200`) || !strings.Contains(lines[0], `"body":{"ok":true}`) ||
		!strings.Contains(lines[1], `"status":404`) || !strings.Contains(lines[1], `"body":"nope\n"`) {
		t.Fatalf("stdout %q", out)
	}
}

func TestErrorStatusRetriesThenFails(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		http.Error(w, "busy", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	dir := creds(t, login(srv, "api/key", secret))
	cfg := `{"url":"` + srv.URL + `/x?apikey=hidden","retries":2,"auth":{"credential":"api","type":"header","header":"X-Api-Key","key":"key","allowPlaintext":true}}`
	code, _, errb := runHTTP(t, dir, cfg, strings.NewReader("{}\n"))
	if code != 1 || n.Load() != 3 {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
	if !strings.Contains(errb, "503") || strings.Contains(errb, secret) || strings.Contains(errb, "hidden") {
		t.Fatalf("stderr %q", errb)
	}
}

func TestClientErrorNotRetried(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		http.Error(w, "bad", http.StatusBadRequest)
	}))
	defer srv.Close()
	code, _, errb := runHTTP(t, "", `{"url":"`+srv.URL+`"}`, strings.NewReader("{}\n"))
	if code != 1 || n.Load() != 1 || !strings.Contains(errb, "400") {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
}

func TestBasicAuth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(r.Header.Get("Authorization")))
	}))
	defer srv.Close()
	dir := creds(t, login(srv, "svc/username", "ann\n", "svc/password", "pw"))
	code, out, errb := runHTTP(t, dir, `{"mode":"source","url":"`+srv.URL+`","auth":{"credential":"svc","type":"basic","allowPlaintext":true}}`, nil)
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("ann:pw")) + "\n"
	if code != 0 || out != want {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
}

func TestMissingCredentialFails(t *testing.T) {
	code, _, errb := runHTTP(t, t.TempDir(), `{"mode":"source","url":"http://127.0.0.1:1","auth":{"credential":"api","type":"bearer"}}`, nil)
	if code != 1 || !strings.Contains(errb, "api/token") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestBodyLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(bytes.Repeat([]byte("x"), 2000))
	}))
	defer srv.Close()
	code, out, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`","maxBodyBytes":1000}`, nil)
	if code != 1 || out != "" || !strings.Contains(errb, "1000 bytes") {
		t.Fatalf("exit %d, stdout %d bytes: %s", code, len(out), errb)
	}
}

func TestTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()
	start := time.Now()
	code, _, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`","timeoutMs":100,"retries":0}`, nil)
	if code != 1 || time.Since(start) > 3*time.Second {
		t.Fatalf("exit %d after %v: %s", code, time.Since(start), errb)
	}
}

func TestRedirectToOtherHostRefused(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("followed a redirect to another host, auth header " + r.Header.Get("X-Api-Key"))
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/same" {
			w.Write([]byte("same host"))
			return
		}
		if r.URL.Path == "/here" {
			http.Redirect(w, r, "/same", http.StatusFound)
			return
		}
		http.Redirect(w, r, strings.Replace(other.URL, "127.0.0.1", "localhost", 1), http.StatusFound)
	}))
	defer srv.Close()
	code, out, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`/here"}`, nil)
	if code != 0 || out != "same host\n" {
		t.Fatalf("same-host redirect: exit %d, stdout %q: %s", code, out, errb)
	}
	dir := creds(t, login(srv, "api/token", secret))
	code, _, errb = runHTTP(t, dir, `{"mode":"source","url":"`+srv.URL+`/away","auth":{"credential":"api","type":"header","header":"X-Api-Key","allowPlaintext":true}}`, nil)
	if code != 1 || !strings.Contains(errb, "redirect") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestMissingTemplateFieldFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	code, _, errb := runHTTP(t, "", `{"url":"`+srv.URL+`/{{id}}"}`, strings.NewReader("{\"x\":1}\n"))
	if code != 1 || !strings.Contains(errb, "line 1") || !strings.Contains(errb, "id") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no url":            `{}`,
		"bad scheme":        `{"url":"ftp://x"}`,
		"bad mode":          `{"url":"http://x","mode":"sink"}`,
		"bad method":        `{"url":"http://x","method":"GE T"}`,
		"bad output":        `{"url":"http://x","output":"all"}`,
		"cred traversal":    `{"url":"http://x","auth":{"credential":"../etc","type":"bearer"}}`,
		"key traversal":     `{"url":"http://x","auth":{"credential":"a","type":"bearer","key":"../../x"}}`,
		"bad auth type":     `{"url":"http://x","auth":{"credential":"a","type":"digest"}}`,
		"header no name":    `{"url":"http://x","auth":{"credential":"a","type":"header"}}`,
		"template source":   `{"url":"http://x/{{id}}","mode":"source"}`,
		"unclosed template": `{"url":"http://x/{{id"}`,
		"negative limit":    `{"url":"http://x","maxBodyBytes":-1}`,
		"unknown key":       `{"url":"http://x","header":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runHTTP(t, "", cfg, strings.NewReader("")); code != 1 {
				t.Fatalf("exit %d: %s", code, errb)
			}
		})
	}
}

func TestDotSegmentInPathRefused(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Write([]byte(r.URL.EscapedPath()))
	}))
	defer srv.Close()
	for _, v := range []string{".", ".."} {
		code, _, errb := runHTTP(t, "", `{"url":"`+srv.URL+`/api/{{id}}/admin"}`, strings.NewReader(`{"id":"`+v+`"}`+"\n"))
		if code != 1 || !strings.Contains(errb, "line 1") || !strings.Contains(errb, "segment") {
			t.Fatalf("%q: exit %d: %s", v, code, errb)
		}
	}
	if n.Load() != 0 {
		t.Fatalf("%d requests sent", n.Load())
	}
	// Dots inside a value, and ".." in the query, are fine.
	code, out, errb := runHTTP(t, "", `{"url":"`+srv.URL+`/api/{{id}}?q={{id}}"}`, strings.NewReader(`{"id":"..x"}`+"\n"))
	if code != 0 || out != "/api/..x\n" {
		t.Fatalf("exit %d, stdout %q: %s", code, out, errb)
	}
	code, _, errb = runHTTP(t, "", `{"url":"`+srv.URL+`/api?q={{id}}"}`, strings.NewReader(`{"id":".."}`+"\n"))
	if code != 0 {
		t.Fatalf("query: exit %d: %s", code, errb)
	}
}

func TestBodyLimitNotRetried(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Write(bytes.Repeat([]byte("x"), 2000))
	}))
	defer srv.Close()
	code, _, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+`","maxBodyBytes":1000,"retries":3}`, nil)
	if code != 1 || n.Load() != 1 {
		t.Fatalf("exit %d, %d requests: %s", code, n.Load(), errb)
	}
}

func TestPOSTRetriedOnlyWhenNotTakenEffect(t *testing.T) {
	for status, want := range map[int]int32{
		http.StatusServiceUnavailable: 3, http.StatusTooManyRequests: 3,
		http.StatusBadGateway: 1, http.StatusGatewayTimeout: 1,
	} {
		var n atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			w.WriteHeader(status)
		}))
		code, _, errb := runHTTP(t, "", `{"method":"POST","url":"`+srv.URL+`","retries":2}`, strings.NewReader("{}\n"))
		srv.Close()
		if code != 1 || n.Load() != want {
			t.Errorf("POST %d: exit %d, %d requests, want %d: %s", status, code, n.Load(), want, errb)
		}
	}
	// GET is retried on 502.
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	if code, _, _ := runHTTP(t, "", `{"url":"`+srv.URL+`","retries":2}`, strings.NewReader("{}\n")); code != 1 || n.Load() != 3 {
		t.Fatalf("GET 502: exit %d, %d requests", code, n.Load())
	}
}

func TestComposedDotSegmentRefused(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { n.Add(1) }))
	defer srv.Close()
	for _, tc := range []struct{ url, id string }{
		{"/a/.{{id}}/b", "."}, // renders /a/../b
		{"/a/{{id}}./b", "."}, // renders /a/../b
		{"/a/{{x}}{{id}}/b", "."},
	} {
		in := `{"id":"` + tc.id + `","x":"."}` + "\n"
		code, _, errb := runHTTP(t, "", `{"url":"`+srv.URL+tc.url+`"}`, strings.NewReader(in))
		if code != 1 || !strings.Contains(errb, "segment") {
			t.Errorf("%s: exit %d: %s", tc.url, code, errb)
		}
	}
	if n.Load() != 0 {
		t.Fatalf("%d requests sent", n.Load())
	}
	// A template with such a segment of its own is refused at start.
	for _, u := range []string{"/a/../b", "/a/./b", "/a/%2e%2e/b", "/.."} {
		code, _, errb := runHTTP(t, "", `{"mode":"source","url":"`+srv.URL+u+`"}`, nil)
		if code != 1 || !strings.Contains(errb, "config: url") {
			t.Errorf("%s: exit %d: %s", u, code, errb)
		}
	}
}

func TestPOSTRetriedAfterDialError(t *testing.T) {
	// Every dial fails: the request never reached a server, so even a POST
	// is tried again.
	var dials atomic.Int32
	tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("connection refused")}
	}}
	var out, errb bytes.Buffer
	cfg := rilltest.Config(t, `{"method":"POST","url":"http://example.invalid/x","retries":2}`)
	code := run(context.Background(), options{configPath: cfg, retryWait: time.Millisecond, transport: tr},
		strings.NewReader("{}\n"), &out, &errb)
	if code != 1 || dials.Load() != 3 || !strings.Contains(errb.String(), "refused") {
		t.Fatalf("exit %d, %d dials: %s", code, dials.Load(), errb.String())
	}
}

// serverCA is the PEM certificate an httptest TLS server presents.
func serverCA(srv *httptest.Server) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))
}

func TestPrivateAuthorityFromTheCredential(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("Authorization"))
		io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()
	cfg := `{"mode":"source","url":"` + srv.URL + `/x","retries":0,"auth":{"type":"bearer","credential":"api"}}`

	// With the credential's ca the server is trusted and gets the login.
	code, out, errb := runHTTP(t, creds(t, login(srv, "api/token", secret, "api/ca", serverCA(srv))), cfg, nil)
	if code != 0 || !strings.Contains(out, `"ok":true`) || got.Load() != "Bearer "+secret {
		t.Fatalf("exit %d, out %q, login %v: %s", code, out, got.Load(), errb)
	}

	// Without it the server's certificate is unknown, and no login reaches it.
	got.Store("")
	code, _, errb = runHTTP(t, creds(t, login(srv, "api/token", secret)), cfg, nil)
	if code != 1 || !strings.Contains(errb, "certificate") || got.Load() != "" || strings.Contains(errb, secret) {
		t.Fatalf("exit %d, login %v: %s", code, got.Load(), errb)
	}

	// The authority of another server does not make this one trusted.
	other := httptest.NewUnstartedServer(nil)
	other.TLS = &tls.Config{Certificates: []tls.Certificate{otherCert(t)}}
	other.StartTLS()
	defer other.Close()
	code, _, errb = runHTTP(t, creds(t, login(srv, "api/token", secret, "api/ca", serverCA(other))), cfg, nil)
	if code != 1 || !strings.Contains(errb, "certificate") || got.Load() != "" {
		t.Fatalf("exit %d, login %v: %s", code, got.Load(), errb)
	}
}

// otherCert is a self-signed certificate that is not httptest's.
func otherCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestBadAuthorityKey(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a request reached the server")
	}))
	defer srv.Close()
	auth := `,"retries":0,"auth":{"type":"bearer","credential":"api"}}`
	for name, tc := range map[string]struct{ url, ca, want string }{
		"not PEM":       {srv.URL, "hello", "api/ca is not one or more certificates in PEM form"},
		"PEM and more":  {srv.URL, serverCA(srv) + "-----BEGIN CERTIFICATE-----\nAAAA\n", "api/ca is not one or more certificates in PEM form"},
		"a private key": {srv.URL, "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n", "api/ca is not one or more certificates in PEM form"},
		"http url":      {"http://" + strings.TrimPrefix(srv.URL, "https://"), serverCA(srv), "the credential api has the key ca, which is for https://"},
	} {
		code, _, errb := runHTTP(t, creds(t, login(srv, "api/token", secret, "api/ca", tc.ca)),
			`{"mode":"source","url":"`+tc.url+`/x"`+auth, nil)
		if code != 1 || !strings.Contains(errb, tc.want) || strings.Contains(errb, secret) {
			t.Errorf("%s: exit %d: %s", name, code, errb)
		}
	}
}

func TestEnvironmentCannotChooseAuthorities(t *testing.T) {
	// The node's environment names the server's own certificate as the
	// trusted authority: it is not read, so the server stays unknown.
	var hits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer srv.Close()
	f := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(f, []byte(serverCA(srv)), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SSL_CERT_FILE", f)
	t.Setenv("SSL_CERT_DIR", filepath.Dir(f))
	code, _, errb := runHTTP(t, creds(t, login(srv, "api/token", secret)),
		`{"mode":"source","url":"`+srv.URL+`/x","retries":0,"auth":{"type":"bearer","credential":"api"}}`, nil)
	if code != 1 || hits.Load() != 0 || !strings.Contains(errb, "certificate") {
		t.Fatalf("exit %d, %d requests: %s", code, hits.Load(), errb)
	}
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
