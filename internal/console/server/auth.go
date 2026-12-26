package server

import (
	"bytes"
	"crypto/subtle"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// tokenRecheck is how often the token file is read again: at most once in
// that time, on the request that finds the last read older. A Secret
// volume swaps its files by renaming a symlink, so the file is read, not
// only stat'ed.
const tokenRecheck = time.Second

// maxTokenFile caps what is read of the token file.
const maxTokenFile = 4096

// tokenSource is the bearer token kept in a file, read again at most every
// tokenRecheck. An empty or missing file yields no token.
type tokenSource struct {
	file string
	log  *slog.Logger

	mu      sync.Mutex
	read    time.Time // last read; zero before the first
	want    []byte    // "Bearer <token>", nil while there is no token
	lastErr string    // last read error logged, to log each change once
}

// header returns "Bearer <token>", or nil while the file is missing or
// empty.
func (s *tokenSource) header() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now := time.Now(); s.read.IsZero() || now.Sub(s.read) >= tokenRecheck {
		s.read = now
		s.want = s.load()
	}
	return s.want
}

// load reads the file; s.mu is held.
func (s *tokenSource) load() []byte {
	b, err := readCapped(s.file)
	var msg string
	switch {
	case errors.Is(err, fs.ErrNotExist):
		msg = "token file missing: every request is refused"
	case err != nil:
		msg = "token file unreadable: every request is refused: " + err.Error()
	case len(bytes.TrimSpace(b)) == 0:
		msg = "token file empty: every request is refused"
	}
	if msg != s.lastErr {
		if msg != "" {
			s.log.Warn(msg, "file", s.file)
		} else if s.lastErr != "" {
			s.log.Info("token file read", "file", s.file)
		}
		s.lastErr = msg
	}
	if msg != "" {
		return nil
	}
	return append([]byte("Bearer "), bytes.TrimSpace(b)...)
}

func readCapped(file string) ([]byte, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxTokenFile+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxTokenFile {
		return nil, errors.New("longer than 4096 bytes")
	}
	return b, nil
}

// guard wraps next with the checks every request passes, in order: a
// loopback Host (DNS rebinding), no browser cross-origin markers, the
// bearer token (compared in constant time), and for a state-changing
// method a JSON body (a DELETE may instead carry no body at all). The
// listener is reached only through a port-forward, from the local proxy
// or a CLI, which never send Origin or Sec-Fetch-* (the proxy strips
// them); a browser always sends one of them.
func guard(tokens *tokenSource, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		if !loopbackHost(r.Host) {
			http.Error(w, "forbidden: host", http.StatusForbidden)
			return
		}
		if r.Header.Get("Origin") != "" {
			http.Error(w, "forbidden: browser origin", http.StatusForbidden)
			return
		}
		if s := r.Header.Get("Sec-Fetch-Site"); s != "" && s != "none" {
			http.Error(w, "forbidden: browser request", http.StatusForbidden)
			return
		}
		want := tokens.header()
		if want == nil {
			http.Error(w, "no token configured", http.StatusServiceUnavailable)
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			http.Error(w, "unauthorised", http.StatusUnauthorized)
			return
		}
		if changesState(r.Method) && !isJSON(r) && !(r.Method == http.MethodDelete && bodyless(r)) {
			http.Error(w, "unsupported media type: application/json only", http.StatusUnsupportedMediaType)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func loopbackHost(hostport string) bool {
	h, _, err := net.SplitHostPort(hostport)
	if err != nil {
		h = hostport
	}
	h = strings.ToLower(h)
	return h == "127.0.0.1" || h == "localhost"
}

func changesState(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	}
	return false
}

// bodyless reports whether the request carries no body: a zero
// Content-Length and no Transfer-Encoding. A bodyless DELETE needs no
// Content-Type here. What stops a cross-site DELETE is the local server of
// runnel console, in front of this one: its Origin allow-list, its
// Sec-Fetch-Site check, its cookie and that cookie's SameSite. This
// listener relies on the proxy, which strips Origin and Sec-Fetch-* and
// adds the token. The JSON-only rule is kept for bodies, so a DELETE with
// a body still needs application/json.
func bodyless(r *http.Request) bool {
	return r.ContentLength == 0 && len(r.TransferEncoding) == 0
}

// isJSON reports whether the request's Content-Type is application/json
// (parameters allowed). Missing, text/plain and form types are refused:
// those are what a browser sends cross-site without a preflight.
func isJSON(r *http.Request) bool {
	mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mt == "application/json"
}
