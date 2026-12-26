package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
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
	dir := creds(t, map[string]string{"api/token": secret + "\n"})
	cfg := `{"url":"` + srv.URL + `/users/{{user.id}}","params":{"q":"{{name}}","kind":"fixed"},
		"headers":{"Accept":"application/json"},"auth":{"credential":"api","type":"bearer"}}`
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
	dir := creds(t, map[string]string{"api/key": secret})
	cfg := `{"url":"` + srv.URL + `/x?apikey=hidden","retries":2,"auth":{"credential":"api","type":"header","header":"X-Api-Key","key":"key"}}`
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
	dir := creds(t, map[string]string{"svc/username": "ann\n", "svc/password": "pw"})
	code, out, errb := runHTTP(t, dir, `{"mode":"source","url":"`+srv.URL+`","auth":{"credential":"svc","type":"basic"}}`, nil)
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
	dir := creds(t, map[string]string{"api/token": secret})
	code, _, errb = runHTTP(t, dir, `{"mode":"source","url":"`+srv.URL+`/away","auth":{"credential":"api","type":"header","header":"X-Api-Key"}}`, nil)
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
