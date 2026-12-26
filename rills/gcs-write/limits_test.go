package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/rilltest"
)

const sentinel = "SENTINEL"

// failing runs the rill, which must fail within 20 s and log nothing of a
// URL or of what a server said.
func failing(t *testing.T, cfg string) string {
	t.Helper()
	var out, errb rilltest.Buffer
	path, done := rilltest.Config(t, cfg), make(chan int, 1)
	go func() { done <- run(context.Background(), path, bytes.NewReader(make([]byte, 3<<20)), &out, &errb) }()
	select {
	case code := <-done:
		if code != 1 {
			t.Errorf("exit %d", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("still running, stderr %q", errb.String())
	}
	got := errb.String()
	for _, bad := range []string{"http://", "https://", "?", "upload_id", "uploadType", sentinel} {
		if strings.Contains(got, bad) {
			t.Errorf("stderr has %q: %s", bad, got)
		}
	}
	if out.String() != "" {
		t.Errorf("stdout %q", out.String())
	}
	return got
}

func setLimits(t *testing.T, l gcsx.Limits) {
	before := limits
	t.Cleanup(func() { limits = before })
	limits = l
}

func TestNoToken(t *testing.T) {
	md := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, sentinel)
	}))
	defer md.Close()
	const nothing = "nothing answers where the node gets it; the node has no Google credential if it lacks credentials: {gcp: <name>}\n"
	for name, tc := range map[string]struct {
		host, want string
		token      time.Duration
	}{
		"refused": {"127.0.0.1:1", nothing, 30 * time.Second},
		"silent":  {rilltest.Silent(t), nothing, time.Second},
		"answer":  {strings.TrimPrefix(md.URL, "http://"), "see the node's log lines starting \"credential gcp:\"", 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			rilltest.MetadataAt(t, tc.host)
			setLimits(t, gcsx.Limits{Token: tc.token, Stall: time.Minute, Retry: time.Minute})
			start := time.Now()
			got := failing(t, `{"bucket":"bbb","object":"o","chunkSizeMiB":1}`)
			if want := "gcs-write: writing gs://bbb/o\ngcs-write: the node's Google credential could not produce a token: " + tc.want; !strings.HasPrefix(got, want) || strings.Count(got, "\n") != 2 {
				t.Errorf("got  %q\nwant %q", got, want)
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("took %v", d)
			}
		})
	}
}

// The storage server itself cannot be reached, or never answers.
func TestNoServer(t *testing.T) {
	for name, tc := range map[string]struct{ host, want string }{
		"refused": {"127.0.0.1:1", "dial tcp 127.0.0.1:1: connect: connection refused\n"},
		"silent":  {rilltest.Silent(t), "Google Cloud Storage sent and took nothing for 500ms\n"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("STORAGE_EMULATOR_HOST", tc.host)
			setLimits(t, gcsx.Limits{Token: time.Second, Stall: 500 * time.Millisecond, Retry: time.Second})
			if got := failing(t, `{"bucket":"bbb","object":"o","chunkSizeMiB":1}`); !strings.HasPrefix(got, "gcs-write: writing gs://bbb/o\n") || !strings.HasSuffix(got, tc.want) {
				t.Errorf("stderr %q", got)
			}
		})
	}
}

// An upload's URL lets its holder go on with the upload.
func TestBrokenResumableUpload(t *testing.T) {
	for name, tc := range map[string]struct {
		chunk http.HandlerFunc
		want  string
	}{
		"dropped": {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, ""},
		"503": {func(w http.ResponseWriter, _ *http.Request) { http.Error(w, sentinel, 503) },
			"HTTP 503: Google failed to answer; try again\n"},
		"410": {func(w http.ResponseWriter, _ *http.Request) { http.Error(w, sentinel, 410) },
			"HTTP 410: Google refused the request\n"},
		"redirect": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "http://other.invalid/?upload_id="+sentinel)
			w.WriteHeader(http.StatusTemporaryRedirect)
		}, "the storage server redirects to another address, which is not followed\n"},
		"bad redirect": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "%zz?upload_id="+sentinel)
			w.WriteHeader(http.StatusTemporaryRedirect)
		}, "the request to Google Cloud Storage failed (*errors.errorString)\n"},
		"no HTTP": {func(w http.ResponseWriter, _ *http.Request) {
			c, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				io.WriteString(c, sentinel+"\r\n\r\n")
				c.Close()
			}
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.URL.Query().Get("upload_id") == "" {
					w.Header().Set("Location", srv.URL+"/upload/storage/v1/b/bbb/o?uploadType=resumable&upload_id="+sentinel)
					return
				}
				tc.chunk(w, r)
			}))
			t.Cleanup(srv.Close)
			t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
			setLimits(t, gcsx.Limits{Token: time.Second, Stall: time.Minute, Retry: time.Second})
			got := failing(t, `{"bucket":"bbb","object":"o","chunkSizeMiB":1}`)
			if !strings.HasSuffix(got, tc.want) || !strings.Contains(got, "\ngcs-write: gs://bbb/o: ") {
				t.Errorf("stderr %q", got)
			}
			t.Logf("%s", got)
		})
	}
}

func TestInputError(t *testing.T) {
	gcsfake.New(t, map[string]string{"b/.keep": ""})
	var out, errb rilltest.Buffer
	code := run(t.Context(), rilltest.Config(t, `{"bucket":"b","object":"o"}`), iotest.ErrReader(errors.New("broken pipe")), &out, &errb)
	if code != 1 || !strings.HasSuffix(errb.String(), "gs://b/o not written: reading the input: broken pipe\n") {
		t.Errorf("exit %d, %q", code, errb.String())
	}
}
