package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const goodToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// newTestServer is a Server whose token file, in a temporary directory,
// holds token (no file when token is "-"). It returns the file's path.
func newTestServer(t *testing.T, token string) (*Server, string) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "token")
	if token != "-" {
		require.NoError(t, os.WriteFile(file, []byte(token+"\n"), 0o600))
	}
	s := New(Config{Addr: "127.0.0.1:0", TokenFile: file, Version: "v-test"})
	// A route that takes a body, standing in for the later API.
	s.Handle("POST /api/echo", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(w, r.Body)
	}))
	return s, file
}

// do sends one request through the server's handler chain. Host is the
// loopback listener's unless the header map sets one; token "" sends no
// Authorization header.
func do(t *testing.T, s *Server, method, path, token string, hdr map[string]string, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8081"
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range hdr {
		if k == "Host" {
			r.Host = v
			continue
		}
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}

func TestRequiresToken(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	require.Equal(t, http.StatusUnauthorized, do(t, s, "GET", "/api/ping", "", nil, "").Code)
	require.Equal(t, http.StatusUnauthorized, do(t, s, "GET", "/api/ping", "wrong", nil, "").Code)
	require.Equal(t, http.StatusUnauthorized, do(t, s, "GET", "/api/ping", goodToken[:63], nil, "").Code)
	r := httptest.NewRequest("GET", "/api/ping", nil)
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", goodToken) // no Bearer scheme
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	require.Equal(t, http.StatusUnauthorized, w.Code)

	w = do(t, s, "GET", "/api/ping", goodToken, nil, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var got map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Equal(t, map[string]string{"version": "v-test"}, got)
}

func TestEmptyTokenDeniesAll(t *testing.T) {
	for _, content := range []string{"", "  \n"} {
		s, _ := newTestServer(t, content)
		require.Equal(t, http.StatusServiceUnavailable, do(t, s, "GET", "/api/ping", "", nil, "").Code)
		r := httptest.NewRequest("GET", "/api/ping", nil)
		r.Host = "127.0.0.1:8081"
		r.Header.Set("Authorization", "Bearer ")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
	}
}

func TestRejectsForeignHost(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	for _, host := range []string{"evil.example", "evil.example:8081", "127.0.0.1.evil.example:8081", "10.0.0.1:8081", ""} {
		require.Equal(t, http.StatusForbidden, do(t, s, "GET", "/api/ping", goodToken, map[string]string{"Host": host}, "").Code, host)
	}
	// The local proxy forwards from a random local port: the hostname is
	// checked, not the port.
	for _, host := range []string{"127.0.0.1:8081", "localhost:8081", "LOCALHOST:43210", "127.0.0.1"} {
		require.Equal(t, http.StatusOK, do(t, s, "GET", "/api/ping", goodToken, map[string]string{"Host": host}, "").Code, host)
	}
}

func TestRejectsCrossOrigin(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	for _, hdr := range []map[string]string{
		{"Origin": "https://evil.example"},
		{"Origin": "http://127.0.0.1:8081"}, // any Origin: the proxy strips it
		{"Origin": "null"},
		{"Sec-Fetch-Site": "cross-site"},
		{"Sec-Fetch-Site": "same-site"},
		{"Sec-Fetch-Site": "same-origin"},
	} {
		require.Equal(t, http.StatusForbidden, do(t, s, "GET", "/api/ping", goodToken, hdr, "").Code, hdr)
	}
	require.Equal(t, http.StatusOK, do(t, s, "GET", "/api/ping", goodToken, map[string]string{"Sec-Fetch-Site": "none"}, "").Code)
	require.Equal(t, http.StatusOK, do(t, s, "GET", "/api/ping", goodToken, nil, "").Code)
}

func TestRejectsFormBody(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	for _, method := range []string{"POST", "PUT", "PATCH", "DELETE"} {
		for _, ct := range []string{"", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x", "text/plain", "text/plain; charset=utf-8", "application/jsonx", "bogus;;"} {
			hdr := map[string]string{}
			if ct != "" {
				hdr["Content-Type"] = ct
			}
			require.Equal(t, http.StatusUnsupportedMediaType, do(t, s, method, "/api/echo", goodToken, hdr, "a=b").Code, "%s %q", method, ct)
		}
	}
	w := do(t, s, "POST", "/api/echo", goodToken, map[string]string{"Content-Type": "application/json; charset=utf-8"}, `{"a":1}`)
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, `{"a":1}`, w.Body.String())
	// The token is checked before the body type.
	require.Equal(t, http.StatusUnauthorized, do(t, s, "POST", "/api/echo", "", map[string]string{"Content-Type": "text/plain"}, "").Code)
}

func TestDeleteWithoutBodyAllowed(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	code := do(t, s, "DELETE", "/api/nothing", goodToken, nil, "").Code
	require.NotEqual(t, http.StatusUnsupportedMediaType, code)
	require.Contains(t, []int{http.StatusOK, http.StatusNotFound}, code)
	// Without the token it is still refused.
	require.Equal(t, http.StatusUnauthorized, do(t, s, "DELETE", "/api/nothing", "", nil, "").Code)
}

func TestDeleteWithBodyNeedsJSON(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	require.Equal(t, http.StatusUnsupportedMediaType,
		do(t, s, "DELETE", "/api/nothing", goodToken, map[string]string{"Content-Type": "text/plain"}, "x").Code)
	require.Equal(t, http.StatusUnsupportedMediaType,
		do(t, s, "DELETE", "/api/nothing", goodToken, nil, "x").Code)
	// POST without a body still needs JSON.
	require.Equal(t, http.StatusUnsupportedMediaType, do(t, s, "POST", "/api/echo", goodToken, nil, "").Code)
}

func TestTokenRotation(t *testing.T) {
	s, file := newTestServer(t, "-")
	require.Equal(t, http.StatusServiceUnavailable, do(t, s, "GET", "/api/ping", goodToken, nil, "").Code)

	require.NoError(t, os.WriteFile(file, []byte(goodToken), 0o600))
	require.Eventually(t, func() bool {
		return do(t, s, "GET", "/api/ping", goodToken, nil, "").Code == http.StatusOK
	}, 2*time.Second, 50*time.Millisecond)

	const newToken = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	require.NoError(t, os.WriteFile(file, []byte(newToken+"\n"), 0o600))
	require.Eventually(t, func() bool {
		return do(t, s, "GET", "/api/ping", newToken, nil, "").Code == http.StatusOK
	}, 2*time.Second, 50*time.Millisecond)
	require.Equal(t, http.StatusUnauthorized, do(t, s, "GET", "/api/ping", goodToken, nil, "").Code)

	require.NoError(t, os.Remove(file))
	require.Eventually(t, func() bool {
		return do(t, s, "GET", "/api/ping", newToken, nil, "").Code == http.StatusServiceUnavailable
	}, 2*time.Second, 50*time.Millisecond)
}

// Token is what the checks want, read through the same source: it
// follows the file, and is empty while there is none.
func TestTokenFollowsTheFile(t *testing.T) {
	s, file := newTestServer(t, goodToken)
	require.Equal(t, goodToken, s.Token())
	const newToken = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	require.NoError(t, os.WriteFile(file, []byte(newToken+"\n"), 0o600))
	require.Eventually(t, func() bool { return s.Token() == newToken }, 3*time.Second, 50*time.Millisecond)
	require.Equal(t, http.StatusOK, do(t, s, "GET", "/api/ping", s.Token(), nil, "").Code)
	require.NoError(t, os.Remove(file))
	require.Eventually(t, func() bool { return s.Token() == "" }, 3*time.Second, 50*time.Millisecond)
}

func TestSecurityHeaders(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	for _, w := range []*httptest.ResponseRecorder{
		do(t, s, "GET", "/api/ping", goodToken, nil, ""),
		do(t, s, "GET", "/api/ping", "", nil, ""),
		do(t, s, "GET", "/api/ping", goodToken, map[string]string{"Host": "evil.example"}, ""),
		do(t, s, "GET", "/api/nothing", goodToken, nil, ""),
	} {
		require.Equal(t, "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors 'none'", w.Header().Get("Content-Security-Policy"))
		require.Contains(t, w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'")
		require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"))
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		require.Equal(t, "no-referrer", w.Header().Get("Referrer-Policy"))
	}
}

func TestNeedsNoLeaderElection(t *testing.T) {
	s, _ := newTestServer(t, goodToken)
	require.False(t, s.NeedLeaderElection(), "every replica serves its own loopback")
}

// TestStartServesUntilCancelled runs Start on a real loopback port.
func TestStartServesUntilCancelled(t *testing.T) {
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(goodToken), 0o600))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(l.Addr().(*net.TCPAddr).Port))
	require.NoError(t, l.Close())

	s := New(Config{Addr: addr, TokenFile: file})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()
	req, err := http.NewRequest("GET", "http://"+addr+"/api/ping", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+goodToken)
	require.Eventually(t, func() bool {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 20*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("server did not stop")
	}
}
