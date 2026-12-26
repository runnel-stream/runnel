package gcsx_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/option"

	"runnel.stream/runnel/rills/internal/gcsfake"
	"runnel.stream/runnel/rills/internal/gcsx"
	"runnel.stream/runnel/rills/internal/rilltest"
)

const noAnswer = "the node's Google credential could not produce a token: nothing answers where the node gets it; " +
	"the node has no Google credential if it lacks credentials: {gcp: <name>}"

var small = gcsx.Limits{Token: time.Second, Stall: 500 * time.Millisecond, Retry: time.Second}

// open makes a client with small limits, and a function for what it logged.
func open(t *testing.T, l gcsx.Limits, opts ...option.ClientOption) (*storage.Client, func() string) {
	t.Helper()
	var log rilltest.Buffer
	c, err := gcsx.Open(t.Context(), "runnel-test", l, func(f string, a ...any) { fmt.Fprintf(&log, f+"\n", a...) }, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, log.String
}

// within fails when f takes longer than limit.
func within(t *testing.T, limit time.Duration, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		t.Fatalf("still running after %v", limit)
		return nil
	}
}

// metadata is a metadata server; token answers a request for one.
func metadata(t *testing.T, token http.HandlerFunc) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Metadata-Flavor", "Google")
		if !strings.HasSuffix(r.URL.Path, "/token") {
			http.NotFound(w, r)
			return
		}
		token(w, r)
	}))
	t.Cleanup(srv.Close)
	rilltest.MetadataAt(t, strings.TrimPrefix(srv.URL, "http://"))
}

func TestOpenNoToken(t *testing.T) {
	logf := func(string, ...any) {}
	for name, host := range map[string]string{"refused": "127.0.0.1:1", "silent": rilltest.Silent(t)} {
		t.Run(name, func(t *testing.T) {
			rilltest.MetadataAt(t, host)
			for what, f := range map[string]func() error{
				"open": func() error {
					_, err := gcsx.Open(t.Context(), "runnel-test", small, logf)
					return err
				},
				"first request": func() error {
					defer func(l gcsx.Limits) { gcsx.DefaultLimits = l }(gcsx.DefaultLimits)
					gcsx.DefaultLimits = small
					c, err := gcsx.NewClient(t.Context(), "runnel-test")
					if err != nil {
						return err
					}
					defer c.Close()
					return gcsx.Retry(t.Context(), func() error { return list(t.Context(), c, "b") })
				},
			} {
				err := within(t, 10*time.Second, f)
				if got := gcsx.Explain(err); got != noAnswer || gcsx.Passing(err) {
					t.Errorf("%s: %q, passing: %v", what, got, gcsx.Passing(err))
				}
			}
		})
	}
	if gcsx.DefaultLimits.Token > 30*time.Second {
		t.Error("a token may take longer than 30 s")
	}
	t.Run("stopped", func(t *testing.T) {
		rilltest.MetadataAt(t, rilltest.Silent(t))
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := gcsx.Open(ctx, "runnel-test", small, logf)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
	})
}

// The token of the start is the one the requests carry.
func TestOpenSendsToken(t *testing.T) {
	var tokens atomic.Int32
	metadata(t, func(w http.ResponseWriter, _ *http.Request) {
		tokens.Add(1)
		io.WriteString(w, `{"access_token":"tok","expires_in":3600,"token_type":"Bearer"}`)
	})
	var auth atomic.Value
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{}`)
	}))
	defer api.Close()
	c, _ := open(t, small, option.WithEndpoint(api.URL+"/storage/v1/"))
	if err := list(t.Context(), c, "b"); err != nil || auth.Load() != "Bearer tok" || tokens.Load() != 1 {
		t.Errorf("%v, Authorization %v, %d tokens", err, auth.Load(), tokens.Load())
	}
}

func TestOpenBounds(t *testing.T) {
	ops := map[string]func(*storage.Client) error{
		"list":  func(c *storage.Client) error { return list(t.Context(), c, "b") },
		"read":  func(c *storage.Client) error { return read(t.Context(), c, "b", "a") },
		"write": func(c *storage.Client) error { return write(t.Context(), c) },
	}
	for op, f := range ops {
		t.Run("silent "+op, func(t *testing.T) {
			t.Setenv("STORAGE_EMULATOR_HOST", rilltest.Silent(t))
			c, _ := open(t, small)
			err := within(t, 10*time.Second, func() error { return f(c) })
			if got := gcsx.Explain(err); got != "Google Cloud Storage sent and took nothing for 500ms" {
				t.Errorf("%q", got)
			}
		})
		if op == "write" {
			continue // the client does not repeat it
		}
		for name, tc := range map[string]struct {
			set  func(*gcsfake.Server)
			want string
		}{
			"503":     {func(s *gcsfake.Server) { s.Fail(op, 503, "secret") }, "HTTP 503: Google failed to answer; try again"},
			"refused": {func(s *gcsfake.Server) { s.Close() }, "dial tcp 127.0.0.1:"},
			"dropped": {func(s *gcsfake.Server) { s.Drop(op, 1<<30) }, "EOF"},
		} {
			t.Run(name+" "+op, func(t *testing.T) {
				g := gcsfake.New(t, map[string]string{"b/a": "x"})
				tc.set(g)
				c, log := open(t, small)
				err := within(t, 20*time.Second, func() error { return f(c) })
				if got := gcsx.Explain(err); !strings.HasPrefix(got, "gave up after failing again and again: "+tc.want) {
					t.Errorf("%q", got)
				}
				if l := log(); strings.Count(l, "\n") != 1 || !strings.HasPrefix(l, "requests to Google Cloud Storage fail, trying again for up to 1s: "+tc.want) {
					t.Errorf("log %q", l)
				}
			})
		}
	}
	t.Run("short outage", func(t *testing.T) {
		g := gcsfake.New(t, map[string]string{"b/a": "x"})
		g.FailTimes("list", 503, "down", 1)
		c, log := open(t, gcsx.DefaultLimits)
		if err := list(t.Context(), c, "b"); err != nil || log() != "" {
			t.Errorf("%v, log %q", err, log())
		}
	})
}

// A broken read is resumed where it broke off, as often as it gets on.
func TestOpenResumes(t *testing.T) {
	content := bytes.Repeat([]byte("0123456789"), 10)
	var requests atomic.Int32
	serve := func(step int) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			from := 0
			fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &from)
			w.Header().Set("Content-Length", fmt.Sprint(len(content)-from))
			w.Header().Set("X-Goog-Generation", "1")
			if from > 0 {
				w.WriteHeader(http.StatusPartialContent)
			}
			if from+step >= len(content) {
				w.Write(content[from:])
				return
			}
			w.Write(content[from : from+step])
			http.NewResponseController(w).Flush()
			time.Sleep(20 * time.Millisecond)
			panic(http.ErrAbortHandler)
		}))
		t.Cleanup(srv.Close)
		return strings.TrimPrefix(srv.URL, "http://")
	}
	get := func(l gcsx.Limits) ([]byte, string, error) {
		c, log := open(t, l)
		var got []byte
		err := within(t, 20*time.Second, func() error {
			r, err := c.Bucket("b").Object("a").NewReader(t.Context())
			if err != nil {
				return err
			}
			defer r.Close()
			got, err = io.ReadAll(r)
			return err
		})
		return got, log(), err
	}
	t.Setenv("STORAGE_EMULATOR_HOST", serve(10))
	// All together it takes longer than the limits: none is on the whole.
	got, log, err := get(gcsx.Limits{Token: time.Second, Stall: 100 * time.Millisecond, Retry: 100 * time.Millisecond})
	if err != nil || !bytes.Equal(got, content) || log != "" {
		t.Errorf("%v, %q, log %q", err, got, log)
	}
	requests.Store(0)
	t.Setenv("STORAGE_EMULATOR_HOST", serve(0))
	_, log, err = get(small)
	if got := gcsx.Explain(err); !strings.HasPrefix(got, "gave up after") || strings.Count(log, "\n") != 1 || requests.Load() > 10 {
		t.Errorf("%q after %d requests, log %q", got, requests.Load(), log)
	}
}

// Neither a reader nor a source of content that takes its time is a stall;
// a server that stops in the middle is.
func TestOpenStall(t *testing.T) {
	l := gcsx.Limits{Token: time.Second, Stall: 200 * time.Millisecond, Retry: time.Second}
	big := bytes.Repeat([]byte("x"), 4<<20)
	g := gcsfake.New(t, map[string]string{"b/a": string(big)})
	c, _ := open(t, l)
	r, err := c.Bucket("b").Object("a").NewReader(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	time.Sleep(3 * l.Stall)
	if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, big) {
		t.Errorf("a slow reader: %d bytes, %v", len(got), err)
	}
	w := c.Bucket("b").Object("k").NewWriter(t.Context())
	w.ChunkSize = 0
	for range 3 {
		time.Sleep(2 * l.Stall)
		if _, err := io.WriteString(w, "x"); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil || string(g.Get("b", "k").Data) != "xxx" {
		t.Errorf("a slow source: %v", err)
	}

	stop := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		w.Write([]byte("01234"))
		http.NewResponseController(w).Flush()
		<-stop
	}))
	defer srv.Close()
	defer close(stop)
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(srv.URL, "http://"))
	c, _ = open(t, l)
	err = within(t, 10*time.Second, func() error { return read(t.Context(), c, "b", "a") })
	if got := gcsx.Explain(err); got != "Google Cloud Storage sent and took nothing for 200ms" {
		t.Errorf("a server that stops: %q", got)
	}
}
