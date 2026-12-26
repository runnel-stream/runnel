package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/bqfake"
	"runnel.stream/runnel/rills/internal/rilltest"
)

const (
	dryRun  = `{"project":"my-project","mode":"query","query":"select 1","dryRun":true}`
	aQuery  = `{"project":"my-project","mode":"query","query":"select 1"}`
	aLoad   = `{"project":"my-project","mode":"load","dataset":"d","table":"t"}`
	noToken = "the node's Google credential could not produce a token: "
)

// within runs the rill and fails if it takes longer than limit.
func within(t *testing.T, limit time.Duration, o options) (int, string) {
	t.Helper()
	var out, errb rilltest.Buffer
	done := make(chan int, 1)
	go func() { done <- run(context.Background(), o, strings.NewReader("{}\n"), &out, &errb) }()
	select {
	case code := <-done:
		return code, afterStart(t, errb.String())
	case <-time.After(limit):
		t.Fatalf("still running after %v, stderr %q", limit, errb.String())
		return 0, ""
	}
}

// metadataAt leaves this process no Google credential but that of a metadata
// server at host.
func metadataAt(t *testing.T, host string) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CLOUDSDK_CONFIG", t.TempDir())
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("GCE_METADATA_HOST", host)
}

// silent accepts connections and never answers.
func silent(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, c) }()
		}
	}()
	return l.Addr().String()
}

func TestNoToken(t *testing.T) {
	for name, host := range map[string]string{"refused": "127.0.0.1:1", "silent": silent(t)} {
		for _, cfg := range []string{dryRun, aQuery, aLoad} {
			t.Run(name, func(t *testing.T) {
				metadataAt(t, host)
				s := bqfake.New(t)
				o := fakeOptions(t, s, cfg)
				o.http = nil
				if name == "silent" {
					o.limits.token = time.Second
				}
				code, errb := within(t, 20*time.Second, o)
				clean(t, s, code, errb, noToken+"nothing answers where the node gets it; the node has no Google credential if it lacks credentials: {gcp: <name>}")
				if strings.Count(errb, "\n") != 1 || s.Count(bqfake.OpInsert)+s.Count(bqfake.OpUpload) != 0 {
					t.Errorf("stderr %q", errb)
				}
			})
		}
	}
	if defaultLimits.token > 30*time.Second {
		t.Error("a token may take longer than 30 s")
	}
}

func TestTokenIsSent(t *testing.T) {
	var scopes string
	md := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Metadata-Flavor", "Google")
		if !strings.HasSuffix(r.URL.Path, "/token") {
			http.NotFound(w, r)
			return
		}
		scopes = r.URL.Query().Get("scopes")
		_, _ = io.WriteString(w, `{"access_token":"tok","expires_in":3600,"token_type":"Bearer"}`)
	}))
	defer md.Close()
	metadataAt(t, strings.TrimPrefix(md.URL, "http://"))
	s := bqfake.New(t)
	s.Break = func(r *http.Request) bool {
		if h := r.Header.Get("Authorization"); h != "Bearer tok" {
			t.Errorf("Authorization %q", h)
		}
		return false
	}
	o := fakeOptions(t, s, dryRun)
	o.http = nil
	if code, errb := within(t, 20*time.Second, o); code != 0 {
		t.Errorf("exit %d, %s", code, errb)
	}
	if scopes != "https://www.googleapis.com/auth/bigquery" {
		t.Errorf("scopes %q", scopes)
	}
}

// BigQuery's client repeats these without end.
func TestRequestsAreBounded(t *testing.T) {
	for name, tc := range map[string]struct {
		set  func(*bqfake.Server, *options)
		want string
		log  bool
	}{
		"refused": {func(_ *bqfake.Server, o *options) { o.endpoint = "http://127.0.0.1:1/bigquery/v2/" },
			"gave up after failing again and again: the connection to BigQuery failed: connection refused", true},
		"5xx": {func(s *bqfake.Server, _ *options) { s.Fail(bqfake.OpInsert, -1, 503, "backendError", sentinel) },
			"bigquery: backendError: ", true},
		"rate limit": {func(s *bqfake.Server, _ *options) { s.Fail(bqfake.OpInsert, -1, 403, "rateLimitExceeded", "slow down") },
			"bigquery: rateLimitExceeded: slow down", true},
		"polling": {func(s *bqfake.Server, _ *options) { s.Fail(bqfake.OpResults, -1, 503, "backendError", sentinel) },
			"backendError: ", true},
	} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			o := fakeOptions(t, s, aQuery)
			o.limits.retry = 1500 * time.Millisecond
			tc.set(s, &o)
			code, errb := within(t, 25*time.Second, o)
			clean(t, s, code, errb, tc.want)
			if tc.log != strings.Contains(errb, "requests to BigQuery fail, trying again for up to 1.5s: ") {
				t.Errorf("stderr %s", errb)
			}
		})
	}
	for name, cfg := range map[string]string{"silent query": aQuery, "silent dry run": dryRun, "silent load": aLoad} {
		t.Run(name, func(t *testing.T) {
			s := bqfake.New(t)
			o := fakeOptions(t, s, cfg)
			o.endpoint, o.limits.request = "http://"+silent(t)+"/bigquery/v2/", 500*time.Millisecond
			code, errb := within(t, 10*time.Second, o)
			clean(t, s, code, errb, "BigQuery did not answer within 500ms")
		})
	}
}

// A short outage is waited out.
func TestShortOutage(t *testing.T) {
	s := bqfake.New(t)
	s.Fail(bqfake.OpInsert, 2, 503, "backendError", "down")
	code, _, errb := runQuery(t, s, `"query":"SELECT 1"`)
	if code != 0 || len(s.Jobs()) != 1 || !strings.Contains(errb, "trying again for up to 2m0s: backendError") {
		t.Errorf("exit %d, %s", code, errb)
	}
}

// A query that runs longer than one request may take is waited for.
func TestLongQuery(t *testing.T) {
	s := bqfake.New(t)
	s.Hold = true
	o := fakeOptions(t, s, `{"project":"my-project","mode":"query","query":"select 1","timeoutMs":2000}`)
	o.limits.request, o.limits.retry = 300*time.Millisecond, 300*time.Millisecond
	code, errb := within(t, 10*time.Second, o)
	if code != 1 || !strings.Contains(errb, "took more than 2000 ms") {
		t.Errorf("exit %d, %s", code, errb)
	}
}
