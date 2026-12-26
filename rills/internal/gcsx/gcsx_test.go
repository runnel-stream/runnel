package gcsx_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
)

func client(t *testing.T) *storage.Client {
	t.Helper()
	c, err := storage.NewClient(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func read(ctx context.Context, c *storage.Client, bucket, name string) error {
	r, err := c.Bucket(bucket).Object(name).NewReader(ctx)
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = io.ReadAll(r)
	return err
}

func list(ctx context.Context, c *storage.Client, bucket string) error {
	_, err := c.Bucket(bucket).Objects(ctx, nil).Next()
	if err == iterator.Done {
		return nil
	}
	return err
}

func write(ctx context.Context, c *storage.Client) error {
	w := c.Bucket("b").Object("k").NewWriter(ctx)
	w.ChunkSize = 0
	if _, err := io.WriteString(w, "x"); err != nil {
		w.Close()
		return err
	}
	return w.Close()
}

func TestExplain(t *testing.T) {
	const (
		secret    = "sa-name@example.iam ya29.token"
		noToken   = "the node's Google credential could not produce a token: "
		uploadURL = "https://storage.googleapis.com/upload/storage/v1/b/b/o?upload_id=secret"
		refused   = "HTTP 403: not allowed by the credential's permissions or the bucket's policy"
	)
	fake := func(op string, status int) *storage.Client {
		s := gcsfake.New(t, map[string]string{"b/a": "x"})
		if op != "" {
			s.Fail(op, status, secret)
		}
		return client(t)
	}
	ctx := t.Context()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	late, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"read no object":    {read(ctx, fake("", 0), "b", "none"), "no such object or bucket"},
		"list no bucket":    {list(ctx, fake("", 0), "none"), "no such bucket"},
		"read 403":          {read(ctx, fake("read", 403), "b", "a"), refused},
		"list 403":          {list(ctx, fake("list", 403), "b"), refused},
		"write 401":         {write(ctx, fake("write", 401)), "HTTP 401: Google does not accept the credential"},
		"write 404":         {write(ctx, fake("write", 404)), "HTTP 404: no such bucket"},
		"write 400":         {write(ctx, fake("write", 400)), "HTTP 400: Google refused the request"},
		"write 429":         {write(ctx, fake("write", 429)), "HTTP 429: Google asks for fewer requests"},
		"write 503":         {write(ctx, fake("write", 503)), "HTTP 503: Google failed to answer; try again"},
		"cancelled":         {read(cancelled, fake("", 0), "b", "a"), "context canceled"},
		"deadline exceeded": {read(late, fake("", 0), "b", "a"), "context deadline exceeded"},
		"no credentials": {errors.New("dialing: credentials: could not find default credentials. See https://x"),
			"no Google credentials: give the node a gcp credential"},
		"other": {errors.New("plain"), "plain"},
		"token answer": {fmt.Errorf("x: %w", &auth.Error{Response: &http.Response{StatusCode: 400}, Body: []byte(secret)}),
			noToken + "see the node's log lines starting \"credential gcp:\", and whether the Credential is granted to the project; " +
				"the node has no Google credential if it lacks credentials: {gcp: <name>}"},
		"url in the cause": {&url.Error{Op: "Post", URL: uploadURL, Err: fmt.Errorf("sending to %s failed", uploadURL)},
			"the request to Google Cloud Storage failed (*errors.errorString)"},
		"location": {&url.Error{Op: "Post", URL: uploadURL, Err: fmt.Errorf("failed to parse Location header %q", "%zz")},
			"the request to Google Cloud Storage failed (*errors.errorString)"},
		"a name like a token error": {&url.Error{Op: "Get", URL: "https://x/b/default credentials", Err: errors.New("plain")}, "plain"},
	} {
		if tc.err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		if got := gcsx.Explain(tc.err); got != tc.want {
			t.Errorf("%s: got %q, want %q (of %v)", name, got, tc.want, tc.err)
		}
	}
	if got := gcsx.Explain(nil); got != "" {
		t.Errorf("nil: %q", got)
	}
}

// A connection that cannot be made is told with its address and without the
// request's URL.
func TestExplainNetwork(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:1")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err := write(ctx, client(t))
	got := gcsx.Explain(err)
	if !strings.HasPrefix(got, "dial tcp 127.0.0.1:1:") || strings.Contains(got, "/upload") {
		t.Fatalf("got %q of %v", got, err)
	}
}

// The metadata stand-in of the shim has no token to give. The client asks
// it before it dials Google, so nothing leaves the machine.
func TestExplainNoToken(t *testing.T) {
	md := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, "ya29.token")
	}))
	defer md.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(md.URL, "http://"))
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	err := read(ctx, client(t), "b", "a")
	want := `the node's Google credential could not produce a token: see the node's log lines starting "credential gcp:", ` +
		`and whether the Credential is granted to the project; the node has no Google credential if it lacks credentials: {gcp: <name>}`
	if got := gcsx.Explain(err); got != want {
		t.Fatalf("got  %q\nwant %q\nof %v", got, want, err)
	}
}

func TestLogURL(t *testing.T) {
	if got := gcsx.URL("b", "a\nb"); got != "gs://b/a\nb" {
		t.Errorf("URL %q", got)
	}
	for name, want := range map[string]string{
		"a b+ü": "gs://b/a b+ü", "a\nb": `"gs://b/a\nb"`,
	} {
		if got := gcsx.LogURL("b", name); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}
