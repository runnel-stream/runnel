// Package zipremote reads a zip archive on an HTTP server by range
// requests: the index through a small block cache, each file as one
// streaming request. It never reads the archive without Range, sends auth
// and config headers only to the configured URL's host, keeps the address
// a redirect chain ends at, retries what may pass on a second try, and
// fails when the archive changes during the run.
package zipremote

import (
	"archive/zip"
	"compress/flate"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// CredentialsDir is where the shim puts static credentials, as
// <dir>/<name>/<key>.
const CredentialsDir = "/runnel/credentials"

const (
	maxTries      = 5
	maxRetryWait  = 30 * time.Second
	maxRetryAfter = 60 * time.Second
	maxRedirects  = 10
	blockSize     = 1 << 20
	cachedBlocks  = 4
	// progressReset is the bytes a resumed stream delivers after a break
	// before its tries are counted anew.
	progressReset = 1 << 20
)

// stallTimeout bounds the wait for an answer's headers and each read of
// its body, not the time between reads. A variable for the tests.
var stallTimeout = 60 * time.Second

// Auth is how requests to the configured URL's host are authorized, from
// the static credential files of the node.
type Auth struct {
	Credential string `json:"credential"`
	Type       string `json:"type"`   // bearer|basic|header
	Key        string `json:"key"`    // bearer, header: the file; default token
	Header     string `json:"header"` // header: the header's name
}

// Options say where the archive is and how to reach it.
type Options struct {
	URL            string
	Auth           *Auth
	Headers        map[string]string
	CredentialsDir string            // "": CredentialsDir
	Transport      http.RoundTripper // nil: http.DefaultTransport
	RetryWait      time.Duration     // the first wait before a retry, doubling; 0: 1 s
	Log            io.Writer         // nil: no log
	Name           string            // prefixes log lines
}

var (
	headerRE = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$")
	credRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)
)

// Validate checks the options without sending anything.
func (o Options) Validate() error {
	u, err := url.Parse(o.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("config: url must be an http or https URL with a host")
	}
	if u.User != nil {
		return errors.New("config: url must not hold a user name or password: use auth")
	}
	for k := range o.Headers {
		if !headerRE.MatchString(k) {
			return fmt.Errorf("config: headers: %q is not a header name", k)
		}
		switch http.CanonicalHeaderKey(k) {
		case "Range", "If-Range", "Accept-Encoding", "Authorization":
			return fmt.Errorf("config: headers.%s is not for the config: the rill sets it (use auth for Authorization)", k)
		}
	}
	a := o.Auth
	if a == nil {
		return nil
	}
	if u.Scheme != "https" {
		return errors.New("config: auth needs an https url")
	}
	if !credRE.MatchString(a.Credential) {
		return fmt.Errorf("config: auth.credential %q is not a credential name", a.Credential)
	}
	if a.Key != "" && !credRE.MatchString(a.Key) {
		return fmt.Errorf("config: auth.key %q is not a key name", a.Key)
	}
	switch a.Type {
	case "bearer", "basic":
	case "header":
		if !headerRE.MatchString(a.Header) {
			return fmt.Errorf("config: auth.header %q is not a header name", a.Header)
		}
	default:
		return fmt.Errorf("config: auth.type %q is not bearer, basic or header", a.Type)
	}
	if a.Type == "basic" && a.Key != "" {
		return errors.New("config: auth.key is not for type basic, which reads the keys username and password")
	}
	return nil
}

// Archive is an open remote zip.
type Archive struct {
	o     Options
	url   *url.URL // configured
	stall time.Duration
	http  *http.Client
	// ctx bounds the reads of the zip.Reader, which pass no context: Open's
	// while the index is read, Read's while it reads a local header. ctxMu
	// is held for the whole of either, so one caller owns ctx at a time.
	ctxMu sync.Mutex
	ctx   context.Context
	r     *zip.Reader

	mu       sync.Mutex
	kept     *url.URL // where the last resolution ended; nil: resolve from url
	size     int64    // -1 until the first answer
	etag     string
	indexed  bool // the index is read: later reads fetch only what they need
	blocks   []block
	requests int
	bytes    int64
}

type block struct {
	n    int64
	data []byte
}

// Open learns the archive's size and reads its index.
func Open(ctx context.Context, o Options) (*Archive, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if o.CredentialsDir == "" {
		o.CredentialsDir = CredentialsDir
	}
	if o.RetryWait <= 0 {
		o.RetryWait = time.Second
	}
	if o.Name == "" {
		o.Name = "zipremote"
	}
	u, _ := url.Parse(o.URL)
	a := &Archive{o: o, url: u, stall: stallTimeout, ctx: ctx, size: -1}
	a.http = &http.Client{Transport: o.Transport, CheckRedirect: a.redirect}

	// The first request learns the size: one byte.
	s := a.stream(ctx, 0, 0)
	_, err := io.Copy(io.Discard, s)
	s.Close()
	if err != nil {
		return nil, err
	}
	a.ctxMu.Lock()
	r, err := zip.NewReader(remote{a}, a.size)
	a.ctx = nil
	a.ctxMu.Unlock()
	if err != nil && !errors.Is(err, zip.ErrInsecurePath) {
		if errors.Is(err, zip.ErrFormat) {
			return nil, fmt.Errorf("%s is not a zip archive: %v", SafeURL(a.url), err)
		}
		return nil, err
	}
	a.r = r
	a.mu.Lock()
	a.indexed, a.blocks = true, nil
	req, n := a.requests, a.bytes
	a.mu.Unlock()
	a.logf("%s: %d bytes, %d entries; read the index with %d requests, %d bytes", SafeURL(a.url), a.size, len(r.File), req, n)
	return a, nil
}

// Files are the archive's entries, directories included.
func (a *Archive) Files() []*zip.File { return a.r.File }

// Stats are the HTTP requests sent (redirects included) and the body
// bytes read so far.
func (a *Archive) Stats() (requests int, bytes int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.requests, a.bytes
}

// Method names f's compression method: store, deflate or other:<number>.
func Method(f *zip.File) string {
	switch f.Method {
	case zip.Store:
		return "store"
	case zip.Deflate:
		return "deflate"
	}
	return "other:" + strconv.Itoa(int(f.Method))
}

// SafeURL is u for logs and messages: scheme, host and path, without the
// query and user info, which may hold secrets.
func SafeURL(u *url.URL) string {
	return u.Scheme + "://" + u.Host + u.EscapedPath()
}

// Read writes f's content to w, read as one streaming range request
// (resumed after a break), and checks its size and CRC-32.
func (a *Archive) Read(ctx context.Context, f *zip.File, w io.Writer) (int64, error) {
	if f.Flags&1 != 0 {
		return 0, fmt.Errorf("%s is encrypted, which is not supported", f.Name)
	}
	if f.Method != zip.Store && f.Method != zip.Deflate {
		return 0, fmt.Errorf("%s uses compression method %s; only store and deflate are supported", f.Name, Method(f))
	}
	a.ctxMu.Lock()
	a.ctx = ctx
	off, err := f.DataOffset()
	a.ctx = nil
	a.ctxMu.Unlock()
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%s: reading its local header: %w", f.Name, err)
	}
	var src io.Reader = strings.NewReader("")
	if f.CompressedSize64 > 0 {
		s := a.stream(ctx, off, off+int64(f.CompressedSize64)-1)
		defer s.Close()
		src = s
	}
	if f.Method == zip.Deflate {
		fr := flate.NewReader(src)
		defer fr.Close()
		src = fr
	}
	h := crc32.NewIEEE()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(src, int64(f.UncompressedSize64)+1))
	if err != nil {
		if ctx.Err() != nil {
			return n, ctx.Err()
		}
		return n, fmt.Errorf("%s: %w", f.Name, err)
	}
	if uint64(n) != f.UncompressedSize64 {
		return n, fmt.Errorf("%s: read %d bytes, the index says %d", f.Name, n, f.UncompressedSize64)
	}
	if h.Sum32() != f.CRC32 {
		return n, fmt.Errorf("%s: the CRC-32 of its content does not match the index", f.Name)
	}
	return n, nil
}

// remote is the archive as an io.ReaderAt for zip.NewReader. Until the
// index is read it fetches whole 1 MiB blocks and keeps the last few; after
// that (local headers) it fetches only the bytes asked for.
type remote struct{ a *Archive }

func (r remote) ReadAt(p []byte, off int64) (int, error) {
	a := r.a
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	if off >= a.size {
		return 0, io.EOF
	}
	want := p
	if rest := a.size - off; int64(len(p)) > rest {
		want = p[:rest]
	}
	a.mu.Lock()
	indexed := a.indexed
	a.mu.Unlock()
	var err error
	ctx := a.ctx // set by the caller holding ctxMu
	if ctx == nil {
		ctx = context.Background()
	}
	if indexed {
		err = a.fetch(ctx, off, want)
	} else {
		for done := 0; done < len(want) && err == nil; {
			o := off + int64(done)
			var b []byte
			if b, err = a.block(ctx, o/blockSize); err == nil {
				done += copy(want[done:], b[o%blockSize:])
			}
		}
	}
	if err != nil {
		return 0, err
	}
	if len(want) < len(p) {
		return len(want), io.EOF
	}
	return len(p), nil
}

func (a *Archive) block(ctx context.Context, n int64) ([]byte, error) {
	a.mu.Lock()
	for _, b := range a.blocks {
		if b.n == n {
			a.mu.Unlock()
			return b.data, nil
		}
	}
	a.mu.Unlock()
	start := n * blockSize
	buf := make([]byte, min(blockSize, a.size-start))
	if err := a.fetch(ctx, start, buf); err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.blocks = append(a.blocks, block{n, buf})
	if len(a.blocks) > cachedBlocks {
		a.blocks = a.blocks[1:]
	}
	a.mu.Unlock()
	return buf, nil
}

// fetch fills p from off.
func (a *Archive) fetch(ctx context.Context, off int64, p []byte) error {
	s := a.stream(ctx, off, off+int64(len(p))-1)
	defer s.Close()
	_, err := io.ReadFull(s, p)
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		err = fmt.Errorf("GET %s: the answer ended early", SafeURL(a.url))
	}
	return err
}

// tries is the budget of one logical request: its tries, resolutions and
// resumptions together. A stream counts them anew once it has delivered
// progressReset bytes since its last break.
type tries struct {
	n        int
	resolved bool // resolved again after the kept address refused
	wait     time.Duration
}

// streamError is a failure of the remote side, already worded.
type streamError struct{ error }

func (e *streamError) Unwrap() error { return e.error }

// stream reads bytes start to end (inclusive) as one range request,
// resumed from the next byte when the body breaks.
type stream struct {
	a        *Archive
	ctx      context.Context
	pos, end int64
	body     io.ReadCloser
	t        tries
	stop     func()
	broken   bool  // it broke, and has not yet delivered progressReset bytes since
	brokeAt  int64 // pos at the last break
}

func (a *Archive) stream(ctx context.Context, start, end int64) *stream {
	return &stream{a: a, ctx: ctx, pos: start, end: end, t: tries{wait: a.o.RetryWait}}
}

func (s *stream) Read(p []byte) (int, error) {
	for {
		if s.pos > s.end {
			return 0, io.EOF
		}
		if s.body == nil {
			body, stop, err := s.a.open(s.ctx, &s.t, s.pos, s.end)
			if err != nil {
				return 0, err
			}
			s.body, s.stop = body, stop
		}
		if rest := s.end - s.pos + 1; int64(len(p)) > rest {
			p = p[:rest]
		}
		n, err := s.body.Read(p)
		s.pos += int64(n)
		s.a.mu.Lock()
		s.a.bytes += int64(n)
		s.a.mu.Unlock()
		if n > 0 {
			if s.broken && s.pos-s.brokeAt >= progressReset {
				// The resumed answer is the budget's first try.
				s.broken, s.t = false, tries{n: 1, wait: s.a.o.RetryWait}
			}
			if err != nil {
				s.drop() // the next call ends or resumes
			}
			return n, nil
		}
		if err == nil {
			continue
		}
		s.drop()
		if s.pos > s.end {
			return 0, io.EOF
		}
		if s.ctx.Err() != nil {
			return 0, s.ctx.Err()
		}
		if err == io.EOF {
			err = errors.New("the answer ended early")
		}
		u := SafeURL(s.a.url)
		if s.t.n >= maxTries {
			return 0, &streamError{fmt.Errorf("GET %s: the answer broke at byte %d after %d tries: %v", u, s.pos, s.t.n, plain(err))}
		}
		s.a.logf("%s: the answer broke at byte %d (%v); resuming", u, s.pos, plain(err))
		s.broken, s.brokeAt = true, s.pos
		if err := s.a.sleep(s.ctx, &s.t, 0); err != nil {
			return 0, err
		}
	}
}

func (s *stream) drop() {
	if s.body != nil {
		s.body.Close()
		s.stop()
		s.body, s.stop = nil, nil
	}
}

// Close ends the current answer, unread.
func (s *stream) Close() error {
	s.drop()
	return nil
}

// open sends range requests for start to end until one answers 206 with
// the archive's size and ETag, within t's budget.
func (a *Archive) open(ctx context.Context, t *tries, start, end int64) (io.ReadCloser, func(), error) {
	shown := SafeURL(a.url)
	for {
		t.n++
		a.mu.Lock()
		target, kept := a.url, false
		if a.kept != nil && a.kept.String() != a.url.String() {
			target, kept = a.kept, true
		}
		first := a.size < 0
		a.mu.Unlock()

		resp, stop, err := a.send(ctx, target, start, end)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			var se *streamError
			if errors.As(err, &se) || errors.Is(err, errRedirects) || t.n >= maxTries {
				return nil, nil, err
			}
			a.logf("%v; trying again (try %d of %d)", err, t.n+1, maxTries)
			if err := a.sleep(ctx, t, 0); err != nil {
				return nil, nil, err
			}
			continue
		}
		status := resp.StatusCode
		fail := func(e error) (io.ReadCloser, func(), error) {
			resp.Body.Close()
			stop()
			return nil, nil, &streamError{e}
		}
		switch {
		case status == http.StatusPartialContent:
			if err := a.check(resp, start, first); err != nil {
				return fail(err)
			}
			a.mu.Lock()
			if !kept {
				a.kept = resp.Request.URL
			}
			a.mu.Unlock()
			return resp.Body, stop, nil
		case status == http.StatusOK:
			if first {
				return fail(fmt.Errorf("GET %s: the server does not support range requests: it answered 200 with the whole file instead of 206; nothing was read", shown))
			}
			return fail(fmt.Errorf("GET %s: the zip changed during the run: the server answered 200 instead of 206", shown))
		case (status == http.StatusUnauthorized || status == http.StatusForbidden) && kept && !t.resolved && t.n < maxTries:
			resp.Body.Close()
			stop()
			t.resolved = true
			a.mu.Lock()
			a.kept = nil
			a.mu.Unlock()
			a.logf("GET %s: the redirected address answered %d; resolving again from the configured URL", shown, status)
			continue
		case retryable(status) && t.n < maxTries:
			resp.Body.Close()
			stop()
			a.logf("GET %s: HTTP %d; trying again (try %d of %d)", shown, status, t.n+1, maxTries)
			if err := a.sleep(ctx, t, retryAfter(resp.Header)); err != nil {
				return nil, nil, err
			}
			continue
		default:
			return fail(fmt.Errorf("GET %s: HTTP %d %s (after %d tries)", shown, status, http.StatusText(status), t.n))
		}
	}
}

// check compares a 206 answer with the request and the first answer.
func (a *Archive) check(resp *http.Response, start int64, first bool) error {
	shown := SafeURL(a.url)
	from, total, ok := contentRange(resp.Header.Get("Content-Range"))
	etag := resp.Header.Get("ETag")
	a.mu.Lock()
	defer a.mu.Unlock()
	if first {
		if !ok || total <= 0 {
			return fmt.Errorf("GET %s: the server does not support range requests: its answer gives no total size", shown)
		}
		a.size, a.etag = total, etag
	} else if !ok || total != a.size || (etag != "" && a.etag != "" && etag != a.etag) {
		return fmt.Errorf("GET %s: the zip changed during the run (size or ETag differ from the first answer)", shown)
	}
	if from != start {
		return fmt.Errorf("GET %s: asked for bytes from %d, the answer starts at %d", shown, start, from)
	}
	return nil
}

// contentRange reads "bytes a-b/total".
func contentRange(h string) (start, total int64, ok bool) {
	spec, found := strings.CutPrefix(h, "bytes ")
	if !found {
		return 0, 0, false
	}
	r, t, found := strings.Cut(spec, "/")
	a, _, found2 := strings.Cut(r, "-")
	if !found || !found2 {
		return 0, 0, false
	}
	start, err1 := strconv.ParseInt(a, 10, 64)
	total, err2 := strconv.ParseInt(t, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return start, total, true
}

// send sends one range request to target. stop ends the request's stall
// timer; call it after closing the body.
func (a *Archive) send(ctx context.Context, target *url.URL, start, end int64) (*http.Response, func(), error) {
	rctx, cancel := context.WithCancelCause(ctx)
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, target.String(), nil)
	if err != nil {
		cancel(nil)
		return nil, nil, &streamError{fmt.Errorf("GET %s: %w", SafeURL(a.url), plain(err))}
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	req.Header.Set("Accept-Encoding", "identity")
	if sameOrigin(target, a.url) {
		for k, v := range a.o.Headers {
			req.Header.Set(k, v)
		}
		if err := a.authorize(req); err != nil {
			cancel(nil)
			return nil, nil, &streamError{err}
		}
	}
	a.mu.Lock()
	a.requests++
	a.mu.Unlock()
	w := &stalling{d: a.stall, cancel: cancel, armed: true} // armed for the headers
	w.timer = time.AfterFunc(a.stall, w.fire)
	resp, err := a.http.Do(req)
	w.disarm()
	stop := func() { w.disarm(); cancel(nil) }
	if err != nil {
		stop()
		if errors.Is(context.Cause(rctx), errStalled) {
			err = fmt.Errorf("%w for %v", errStalled, a.stall)
		}
		return nil, nil, fmt.Errorf("GET %s: %w", SafeURL(a.url), plain(err))
	}
	w.ReadCloser = resp.Body
	resp.Body = w
	return resp, stop, nil
}

var errRedirects = fmt.Errorf("stopped after %d redirects", maxRedirects)

var errStalled = errors.New("no answer")

// stalling cancels a request whose headers, or a read of whose body, take
// longer than d. The timer runs only while one of those waits is in
// flight: a consumer that is slow between reads is not a stall.
type stalling struct {
	io.ReadCloser
	d      time.Duration
	cancel context.CancelCauseFunc
	timer  *time.Timer

	mu    sync.Mutex
	armed bool // a wait is in flight; a late firing of a stopped timer finds it false
}

func (s *stalling) fire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.armed {
		s.cancel(errStalled)
	}
}

func (s *stalling) arm() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed = true
	s.timer.Reset(s.d)
}

func (s *stalling) disarm() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armed = false
	s.timer.Stop()
}

func (s *stalling) Read(p []byte) (int, error) {
	s.arm()
	n, err := s.ReadCloser.Read(p)
	s.disarm()
	if errors.Is(err, errStalled) {
		err = fmt.Errorf("%w for %v", errStalled, s.d)
	}
	return n, err
}

// redirect follows at most 10 redirects; one to another host (or scheme)
// than the configured URL's goes without auth, config headers and
// Referer.
func (a *Archive) redirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return errRedirects
	}
	a.mu.Lock()
	a.requests++
	a.mu.Unlock()
	req.Header.Del("Referer")
	if !sameOrigin(req.URL, a.url) {
		req.Header.Del("Authorization")
		if a.o.Auth != nil && a.o.Auth.Type == "header" {
			req.Header.Del(a.o.Auth.Header)
		}
		for k := range a.o.Headers {
			req.Header.Del(k)
		}
		a.logf("%s: redirected to %s, followed without auth and headers", SafeURL(a.url), SafeURL(req.URL))
	}
	return nil
}

func sameOrigin(u, v *url.URL) bool { return u.Host == v.Host && u.Scheme == v.Scheme }

func retryable(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// retryAfter is the wait a Retry-After header asks for, up to 60 s; -1
// when there is none.
func retryAfter(h http.Header) time.Duration {
	v := h.Get("Retry-After")
	if v == "" {
		return -1
	}
	if s, err := strconv.Atoi(v); err == nil && s >= 0 {
		return min(time.Duration(s)*time.Second, maxRetryAfter)
	}
	if t, err := http.ParseTime(v); err == nil {
		return min(max(time.Until(t), 0), maxRetryAfter)
	}
	return -1
}

// sleep waits before the next try: d when it is not negative, else t's
// growing wait.
func (a *Archive) sleep(ctx context.Context, t *tries, d time.Duration) error {
	if d < 0 {
		d = t.wait
		t.wait = min(t.wait*2, maxRetryWait)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// authorize sets the request's auth from the credential files, read for
// every resolution since the shim may rewrite them.
func (a *Archive) authorize(req *http.Request) error {
	au := a.o.Auth
	if au == nil {
		return nil
	}
	key := au.Key
	if key == "" {
		key = "token"
	}
	switch au.Type {
	case "bearer", "header":
		tok, err := a.secret(au.Credential, key)
		if err != nil {
			return err
		}
		if au.Type == "bearer" {
			req.Header.Set("Authorization", "Bearer "+tok)
		} else {
			req.Header.Set(au.Header, tok)
		}
	case "basic":
		user, err := a.secret(au.Credential, "username")
		if err != nil {
			return err
		}
		pass, err := a.secret(au.Credential, "password")
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user+":"+pass)))
	}
	return nil
}

// secret reads the credential file name/key without its last line end.
// Errors name the file, never its content.
func (a *Archive) secret(name, key string) (string, error) {
	b, err := os.ReadFile(filepath.Join(a.o.CredentialsDir, name, key))
	if err != nil {
		var pe *os.PathError
		if errors.As(err, &pe) {
			err = pe.Err
		}
		return "", fmt.Errorf("auth: credential file %s/%s: %v (does the node have the static credential %q?)", name, key, err, name)
	}
	s := strings.TrimRight(string(b), "\r\n")
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return "", fmt.Errorf("auth: credential file %s/%s is empty or holds more than one line", name, key)
	}
	return s, nil
}

func (a *Archive) logf(format string, args ...any) {
	if a.o.Log != nil {
		fmt.Fprintf(a.o.Log, a.o.Name+": "+format+"\n", args...)
	}
}

// plain is err without the URL net/http puts in it, which may hold a
// query.
func plain(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
