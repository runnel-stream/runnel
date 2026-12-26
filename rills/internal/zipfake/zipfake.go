// Package zipfake is a test HTTPS server that serves one zip archive by
// range requests, for the zip rills' tests. Switches set before use make
// it misbehave the way real servers do: no range support, a redirect to a
// storage host whose address expires, a body cut mid-stream, throttling,
// and an archive that changes during the run.
package zipfake

import (
	"archive/zip"
	"bytes"
	"compress/flate"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// File is an entry of the archive. Method is zip.Store (the zero value),
// zip.Deflate, or any other number, whose content is stored as given.
type File struct {
	Name      string
	Content   []byte
	Method    uint16
	Encrypted bool // sets the encryption flag; the content is stored as given
	BadCRC    bool // records a CRC-32 that does not match the content
}

// Server serves the archive at URL. Set the switches before the first
// request.
type Server struct {
	URL        string // the configured URL, on host A
	StorageURL string // host B, which serves the bytes when RedirectVia is set
	Zip        []byte // the archive

	NoRange      bool  // answer 200 with the whole archive, ignoring Range
	RedirectVia  bool  // host A answers 302 to host B, which serves the bytes
	RedirectLoop bool  // host A answers 302 to itself, for ever
	ExpireAfter  int   // with RedirectVia: B answers 403 after this many requests since the last redirect
	BreakAfter   int64 // cut the first body longer than this after this many bytes
	BreakTimes   int   // with BreakAfter: cut this many bodies (0: one)
	Throttle     int   // answer this many requests for bytes with 429 and Retry-After: 0
	ChangeAfter  int   // the ETag changes after this many requests for bytes

	a, b *httptest.Server

	mu            sync.Mutex
	seen          map[string]map[string]bool // host, canonical header name
	requests      map[string]int             // host
	served        int                        // requests for bytes
	throttled     int
	sinceRedirect int
	broke         int
	gen           int
	noRangeRead   atomic.Int64
}

// New starts a server for an archive of files and stops it when t ends.
func New(t testing.TB, files ...File) *Server {
	t.Helper()
	return start(t, build(t, files))
}

// NewZip64 is New with an index written with Zip64 records: files are
// padded with empty entries to more than 65,535, which makes the writer
// use Zip64 without gigabytes of data.
func NewZip64(t testing.TB, files ...File) *Server {
	t.Helper()
	for i := len(files); i <= 0xffff; i++ {
		files = append(files, File{Name: fmt.Sprintf("pad/%05d", i)})
	}
	b := build(t, files)
	if !bytes.Contains(b, []byte("PK\x06\x06")) {
		t.Fatal("zipfake: the archive has no Zip64 end record")
	}
	return start(t, b)
}

func build(t testing.TB, files []File) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, f := range files {
		raw := f.Content
		if f.Method == zip.Deflate && !f.Encrypted {
			var c bytes.Buffer
			fw, _ := flate.NewWriter(&c, flate.DefaultCompression)
			fw.Write(f.Content)
			fw.Close()
			raw = c.Bytes()
		}
		sum := crc32.ChecksumIEEE(f.Content)
		if f.BadCRC {
			sum ^= 0xffffffff
		}
		fh := &zip.FileHeader{Name: f.Name, Method: f.Method, CRC32: sum,
			CompressedSize64: uint64(len(raw)), UncompressedSize64: uint64(len(f.Content)),
			Modified: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
		if f.Encrypted {
			fh.Flags |= 1
		}
		w, err := zw.CreateRaw(fh)
		if err != nil {
			t.Fatalf("zipfake: %s: %v", f.Name, err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatalf("zipfake: %s: %v", f.Name, err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zipfake: %v", err)
	}
	return buf.Bytes()
}

func start(t testing.TB, b []byte) *Server {
	s := &Server{Zip: b, seen: map[string]map[string]bool{}, requests: map[string]int{}}
	s.a = httptest.NewTLSServer(http.HandlerFunc(s.serveA))
	s.b = httptest.NewTLSServer(http.HandlerFunc(s.serveB))
	t.Cleanup(s.a.Close)
	t.Cleanup(s.b.Close)
	s.URL = s.a.URL + "/data/archive.zip"
	s.StorageURL = s.b.URL
	return s
}

// Set changes switches while the server is in use: f runs holding the
// server's lock. Only BreakAfter and BreakTimes are read under it.
func (s *Server) Set(f func(*Server)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

// Host is host A's host and port, as in a URL.
func (s *Server) Host() string { return hostOf(s.a.URL) }

// StorageHost is host B's host and port.
func (s *Server) StorageHost() string { return hostOf(s.b.URL) }

func hostOf(raw string) string {
	u, _ := url.Parse(raw)
	return u.Host
}

// Transport trusts the server's certificate and counts what the client
// reads of 200 bodies (NoRangeBodyRead).
func (s *Server) Transport() http.RoundTripper {
	return &transport{s: s, base: s.a.Client().Transport}
}

type transport struct {
	s    *Server
	base http.RoundTripper
}

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if err == nil && resp.StatusCode == http.StatusOK {
		resp.Body = &counted{ReadCloser: resp.Body, n: &t.s.noRangeRead}
	}
	return resp, err
}

type counted struct {
	io.ReadCloser
	n *atomic.Int64
}

func (c *counted) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

// Requests is the number of requests both hosts got.
func (s *Server) Requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, v := range s.requests {
		n += v
	}
	return n
}

// RequestsOn is the number of requests host got.
func (s *Server) RequestsOn(host string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests[host]
}

// SeenAuthOn reports whether any request to host carried Authorization.
func (s *Server) SeenAuthOn(host string) bool { return s.SeenHeaderOn(host, "Authorization") }

// SeenHeaderOn reports whether any request to host carried the header.
func (s *Server) SeenHeaderOn(host, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[host][http.CanonicalHeaderKey(name)]
}

// NoRangeBodyRead is the bytes the client read of 200 bodies, through
// Transport.
func (s *Server) NoRangeBodyRead() int64 { return s.noRangeRead.Load() }

func (s *Server) record(r *http.Request) {
	s.requests[r.Host]++
	if s.seen[r.Host] == nil {
		s.seen[r.Host] = map[string]bool{}
	}
	for k := range r.Header {
		s.seen[r.Host][k] = true
	}
}

func (s *Server) serveA(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.record(r)
	if s.RedirectLoop {
		s.mu.Unlock()
		http.Redirect(w, r, s.a.URL+r.URL.Path, http.StatusFound)
		return
	}
	if s.RedirectVia {
		s.sinceRedirect = 0
		s.gen++
		to := s.b.URL + r.URL.Path + "?sig=" + strconv.Itoa(s.gen)
		s.mu.Unlock()
		http.Redirect(w, r, to, http.StatusFound)
		return
	}
	s.mu.Unlock()
	s.serveBytes(w, r)
}

func (s *Server) serveB(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.record(r)
	s.sinceRedirect++
	expired := s.ExpireAfter > 0 && s.sinceRedirect > s.ExpireAfter
	s.mu.Unlock()
	if expired {
		http.Error(w, "the signed address expired", http.StatusForbidden)
		return
	}
	s.serveBytes(w, r)
}

func (s *Server) serveBytes(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.served++
	throttle := s.throttled < s.Throttle
	if throttle {
		s.throttled++
	}
	etag := `"v1"`
	if s.ChangeAfter > 0 && s.served > s.ChangeAfter {
		etag = `"v2"`
	}
	s.mu.Unlock()
	if throttle {
		w.Header().Set("Retry-After", "0")
		http.Error(w, "slow down", http.StatusTooManyRequests)
		return
	}
	w.Header().Set("ETag", etag)
	size := int64(len(s.Zip))
	if s.NoRange {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusOK)
		w.Write(s.Zip)
		return
	}
	start, end, ok := parseRange(r.Header.Get("Range"), size)
	if !ok {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
		http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	body := s.Zip[start : end+1]
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	s.mu.Lock()
	at := s.BreakAfter
	cut := s.BreakAfter > 0 && s.broke < max(s.BreakTimes, 1) && int64(len(body)) > s.BreakAfter
	if cut {
		s.broke++
	}
	s.mu.Unlock()
	if cut {
		w.Write(body[:at])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	w.Write(body)
}

// parseRange reads "bytes=a-b" or "bytes=a-", clipped to size.
func parseRange(h string, size int64) (int64, int64, bool) {
	spec, ok := strings.CutPrefix(h, "bytes=")
	if !ok {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if b != "" {
		e, err := strconv.ParseInt(b, 10, 64)
		if err != nil || e < start {
			return 0, 0, false
		}
		end = min(e, size-1)
	}
	return start, end, true
}
