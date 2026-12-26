package connector

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/console/ui"
	"runnel.stream/runnel/internal/names"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// newServer is a console server whose token file holds testToken.
func newServer(t *testing.T) *server.Server {
	t.Helper()
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken+"\n"), 0o600))
	return server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Version: "v-test"})
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// tunnelRequest is what a platform relays: a foreign Host and every
// browser marker a guard refuses.
func tunnelRequest(method, path string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	r.Host = "consoles.runnel.stream"
	r.Header.Set("Origin", "https://evil")
	r.Header.Set("Sec-Fetch-Site", "cross-site")
	r.Header.Set("Sec-Fetch-Mode", "cors")
	r.Header.Set("Cookie", "a=b")
	r.Header.Set("Authorization", "Bearer wrong")
	return r
}

func TestTunnelRequestLooksLocal(t *testing.T) {
	s := newServer(t)
	var seen http.Header
	var host string
	s.Handle("GET /api/spy", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen, host = r.Header.Clone(), r.Host
	}))
	h := Local(s.Handler(), s.Token, "https://app.runnel.stream", discard())

	w := httptest.NewRecorder()
	h.ServeHTTP(w, tunnelRequest("GET", "/api/ping"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "v-test")

	w = httptest.NewRecorder()
	h.ServeHTTP(w, tunnelRequest("GET", "/api/spy"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "127.0.0.1:8081", host)
	require.Empty(t, seen.Get("Origin"))
	require.Empty(t, seen.Get("Cookie"))
	for k := range seen {
		require.False(t, strings.HasPrefix(k, "Sec-Fetch-"), k)
	}
	require.Equal(t, "Bearer "+testToken, seen.Get("Authorization"))
}

func TestTunnelFrameAncestors(t *testing.T) {
	s := newServer(t)
	h := Local(s.Handler(), s.Token, "https://app.runnel.stream", discard())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, tunnelRequest("GET", "/api/ping"))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors https://app.runnel.stream", w.Header().Get("Content-Security-Policy"))
	// Other headers are untouched.
	require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
}

// The UI loads through the tunnel: the platform relays GET / (its
// /c/<slug>/ prefix stripped) and the page's CSP lets the platform frame it.
func TestTunnelServesUI(t *testing.T) {
	s := newServer(t)
	ui.Register(s)
	h := Local(s.Handler(), s.Token, "https://app.runnel.stream", discard())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, tunnelRequest("GET", "/"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "text/html; charset=utf-8", w.Header().Get("Content-Type"))
	want, err := fs.ReadFile(ui.Files, "index.html")
	require.NoError(t, err)
	require.Equal(t, string(want), w.Body.String())
	csp := w.Header().Get("Content-Security-Policy")
	require.Equal(t, "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors https://app.runnel.stream", csp)
	require.NotContains(t, csp, "frame-ancestors 'none'")
}

func TestTunnelStreams(t *testing.T) {
	s := newServer(t)
	release := make(chan struct{})
	s.Handle("GET /api/stream", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: first\n\n"))
		http.NewResponseController(w).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	srv := httptest.NewServer(Local(s.Handler(), s.Token, "https://app.runnel.stream", discard()))
	defer srv.Close()
	defer close(release)

	// The headers and the first chunk both arrive only if the flush got
	// through, so the whole client side is bounded: a lost flush fails the
	// test rather than hanging it.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/stream", nil)
	require.NoError(t, err)
	req.Header.Set("Origin", "https://evil")
	type result struct {
		resp *http.Response
		line string
		err  error
	}
	got := make(chan result, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			got <- result{err: err}
			return
		}
		l, err := bufio.NewReader(resp.Body).ReadString('\n')
		got <- result{resp: resp, line: l, err: err}
	}()
	select {
	case r := <-got:
		require.NoError(t, r.err)
		defer r.resp.Body.Close()
		require.Equal(t, http.StatusOK, r.resp.StatusCode)
		require.Equal(t, "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors https://app.runnel.stream", r.resp.Header.Get("Content-Security-Policy"))
		require.Equal(t, "data: first\n", r.line)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("the first chunk did not arrive while the handler was blocked")
	}
}

// syncBuffer is a log sink safe across goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestTunnelLogsUser(t *testing.T) {
	s := newServer(t)
	var buf syncBuffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	h := Local(s.Handler(), s.Token, "https://app.runnel.stream", log)
	r := tunnelRequest("GET", "/api/ping")
	r.Header.Set(names.HeaderPlatformUser, "alice@example.com")
	h.ServeHTTP(httptest.NewRecorder(), r)

	out := buf.String()
	require.Contains(t, out, "user=alice@example.com")
	require.Contains(t, out, "component=platform")
	require.Contains(t, out, "method=GET")
	require.Contains(t, out, "path=/api/ping")
	require.Contains(t, out, "status=200")
	require.Contains(t, out, "level=INFO")
	require.NotContains(t, out, testToken)
}
