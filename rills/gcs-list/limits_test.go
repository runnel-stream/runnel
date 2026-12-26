package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
	go func() { done <- run(context.Background(), path, &out, &errb) }()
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
			got := failing(t, `{"bucket":"bbb","prefix":"p/"}`)
			if want := "gcs-list: listing gs://bbb/p/\ngcs-list: the node's Google credential could not produce a token: " + tc.want; !strings.HasPrefix(got, want) || strings.Count(got, "\n") != 2 {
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
			if got := failing(t, `{"bucket":"bbb","prefix":"p/"}`); !strings.HasPrefix(got, "gcs-list: listing gs://bbb/p/\n") || !strings.HasSuffix(got, tc.want) {
				t.Errorf("stderr %q", got)
			}
		})
	}
}
