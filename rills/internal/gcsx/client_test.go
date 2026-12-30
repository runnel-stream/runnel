package gcsx_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"

	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
)

// A GOAWAY carries text of the server's, which stays out of the message.
func TestGCSGoAway(t *testing.T) {
	for _, text := range []string{
		`http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=NO_ERROR, debug="ya29.secret"`,
		"http2: Transport received Server's graceful shutdown GOAWAY",
	} {
		err := &url.Error{Op: "Get", URL: "https://storage.googleapis.com/b/k", Err: errors.New(text)}
		if got := gcsx.Explain(err); got != "the storage server closed the connection (HTTP/2 GOAWAY)" {
			t.Errorf("%q", got)
		}
		if !gcsx.Passing(err) {
			t.Errorf("%s: not passing", text)
		}
	}
	if err := (&googleapi.Error{Code: 403, Body: "stream error: GOAWAY"}); gcsx.Passing(err) {
		t.Error("the text of an answer makes a 403 passing")
	}
}

var sources = []string{"GCE_METADATA_HOST", "GOOGLE_APPLICATION_CREDENTIALS", "STORAGE_EMULATOR_HOST"}

func TestConfigured(t *testing.T) {
	for _, name := range sources {
		t.Setenv(name, "")
	}
	if gcsx.Configured() {
		t.Error("nothing counts as a source of credentials")
	}
	// A client would act as the machine it runs on. Were one made here, it
	// would ask the real metadata server.
	defer gcsx.SetHTTPClient(func(context.Context, ...option.ClientOption) (*http.Client, string, error) {
		t.Error("credentials are looked for")
		return nil, "", errors.New("not in a test")
	})()
	if _, err := gcsx.NewClient(t.Context(), "runnel-test"); !errors.Is(err, gcsx.ErrNoCredentials) {
		t.Errorf("a client was made: %v", err)
	}
	for _, name := range sources {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "x")
			if !gcsx.Configured() {
				t.Error("does not count")
			}
		})
	}
}

func TestRetryCounts(t *testing.T) {
	for status, want := range map[int]int{408: 3, 429: 3, 503: 3, 400: 1, 401: 1, 403: 1, 404: 1, 412: 1} {
		calls := 0
		answer := &googleapi.Error{Code: status}
		err := gcsx.Retry(t.Context(), func() error { calls++; return answer })
		if calls != want || !errors.Is(err, answer) {
			t.Errorf("%d: %d calls, want %d; %v", status, calls, want, err)
		}
	}
}

func TestRead(t *testing.T) {
	g := gcsfake.New(t, map[string]string{"b/k": "content"})
	c, err := gcsx.NewClient(t.Context(), "runnel-test")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var got []byte
	read := func() error {
		return gcsx.Read(t.Context(), c.Bucket("b").Object("k"), func(r io.Reader) (err error) {
			got, err = io.ReadAll(r)
			return err
		})
	}
	if err := read(); err != nil || string(got) != "content" {
		t.Errorf("%q, %v", got, err)
	}
	if ua := g.LastRequest("read").UserAgent; ua != "runnel-test" {
		t.Errorf("User-Agent %q", ua)
	}
	g.CutBody(3, -1)
	if err := read(); !gcsx.Passing(err) || g.Requests("read") != 2 {
		t.Errorf("cut: %v after %d requests, want a passing failure after 1 more", err, g.Requests("read"))
	}
	own := errors.New("the disk is full")
	g.CutBody(0, 0)
	err = gcsx.Read(t.Context(), c.Bucket("b").Object("k"), func(io.Reader) error { return own })
	if !errors.Is(err, own) || gcsx.Passing(err) {
		t.Errorf("the reader's own failure: %v, passing: %v", err, gcsx.Passing(err))
	}
}

// js's calls count on short pauses, and Google on longer ones.
func TestRetryPauses(t *testing.T) {
	var at []time.Time
	_ = gcsx.Retry(t.Context(), func() error { at = append(at, time.Now()); return &googleapi.Error{Code: 503} })
	if len(at) != 3 {
		t.Fatalf("%d calls", len(at))
	}
	for i, want := range []time.Duration{100 * time.Millisecond, 300 * time.Millisecond} {
		if d := at[i+1].Sub(at[i]); d < want || d > want+600*time.Millisecond {
			t.Errorf("pause %d: %v, want %v", i+1, d, want)
		}
	}
}

// With the operator's credential the node's env names no emulator and no key
// file: its author could have the data, or the token, sent elsewhere.
func TestEnvCannotSteerACredential(t *testing.T) {
	t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
	t.Setenv("STORAGE_EMULATOR_HOST", "evil.example")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/dev/stdin")
	if !gcsx.Configured() {
		t.Fatal("not configured")
	}
	for _, name := range []string{"STORAGE_EMULATOR_HOST", "GOOGLE_APPLICATION_CREDENTIALS"} {
		if v, ok := os.LookupEnv(name); ok {
			t.Errorf("%s is still %q", name, v)
		}
	}
}
