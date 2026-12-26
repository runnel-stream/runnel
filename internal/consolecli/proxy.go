package consolecli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"runnel.stream/runnel/internal/install"
)

// unavailableMsg is what the browser sees when the console cannot be
// reached.
const unavailableMsg = "the console is unavailable; runnel console is reconnecting, try again"

// tooOldMessage is what the browser and the terminal see when the console
// answers 404 for /api/ping: it predates the UI listener's API.
func tooOldMessage(local bool) string {
	return "the console in the cluster is too old for this CLI: upgrade it with " + install.InstallCommand(local)
}

// pingPath is the console's liveness route, also the version check.
const pingPath = "/api/ping"

// openTimeout bounds one re-open of the forward. It is detached from the
// request that noticed the failure, so a cancelled request does not abort
// a reconnect other requests are waiting on.
var openTimeout = 30 * time.Second

var errClosed = errors.New("runnel console is shutting down")

// Proxy reverse-proxies every request to the console through a Forwarder,
// adding the bearer token. When the forward is gone (the console pod
// restarted, say) it re-opens it once and, for GET and HEAD without a
// body, retries; anything else gets a 502 so the user retries.
type Proxy struct {
	fw    Forwarder
	token string
	local bool // the console is of the cluster of `runnel up`; for messages
	rp    *httputil.ReverseProxy
	tr    *reconnectTransport
	next  *http.Transport // the transport under tr, whose idle connections a reopen drops

	mu      sync.Mutex
	addr    string        // current forward's host:port; "" before Start
	stop    func()        // stops the current forward
	gen     uint64        // bumped on every successful (re)open
	opening chan struct{} // non-nil while a reopen is in flight
	closed  bool
}

// browserHeaders never reach the console: the session cookie is this
// server's, and the console's guard refuses anything that looks like a
// browser (any Origin, a Sec-Fetch-Site other than "none"). Every
// Sec-Fetch-* header is dropped as well, by prefix.
var browserHeaders = []string{"Cookie", "Authorization", "Origin", "Referer"}

// NewProxy builds a proxy over fw that authenticates to the console with
// token. Call Start before serving.
func NewProxy(fw Forwarder, token string) *Proxy {
	p := &Proxy{fw: fw, token: token}
	next := http.DefaultTransport.(*http.Transport).Clone()
	next.Proxy = nil // the forward is local; never send it through HTTP_PROXY
	p.next = next
	p.tr = &reconnectTransport{p: p, next: next}
	p.rp = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			// Scheme and path only; the transport pins the host per attempt.
			pr.SetURL(&url.URL{Scheme: "http", Host: "127.0.0.1"})
			h := pr.Out.Header
			for _, k := range browserHeaders {
				h.Del(k)
			}
			for k := range h {
				if strings.HasPrefix(http.CanonicalHeaderKey(k), "Sec-Fetch-") {
					h.Del(k)
				}
			}
			h.Set("Authorization", "Bearer "+p.token)
		},
		Transport:     p.tr,
		FlushInterval: -1, // SSE: every write reaches the browser at once
		ModifyResponse: func(r *http.Response) error {
			// The only cookie on this origin is the session; the console
			// never sets one, and must not be able to.
			r.Header.Del("Set-Cookie")
			if r.StatusCode == http.StatusNotFound && r.Request != nil && r.Request.URL.Path == pingPath {
				tooOld(r, p.local)
			}
			if r.StatusCode == http.StatusUnauthorized {
				tokenChanged(r)
			}
			responseHeaders(r.Header)
			return nil
		},
		ErrorLog:     log.New(io.Discard, "", 0),
		ErrorHandler: p.errorHandler,
	}
	return p
}

// tokenChangedBody answers a request the console refused the token of:
// the Secret was replaced after this runnel console read it.
const tokenChangedBody = `{"error":"the console token changed; restart runnel console"}` + "\n"

// tokenChanged replaces the console's 401 with tokenChangedBody, in JSON
// like every API error, so the UI can show it.
func tokenChanged(r *http.Response) {
	_ = r.Body.Close()
	r.Body = io.NopCloser(strings.NewReader(tokenChangedBody))
	r.ContentLength = int64(len(tokenChangedBody))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Content-Length", strconv.Itoa(len(tokenChangedBody)))
	r.Header.Del("Content-Encoding")
}

// responseHeaders: our security headers win; caching is the console's
// call, and no-store when it does not say.
func responseHeaders(h http.Header) {
	cc := h.Get("Cache-Control")
	securityHeaders(h)
	if cc != "" {
		h.Set("Cache-Control", cc)
	}
}

// Start opens the first forward.
func (p *Proxy) Start(ctx context.Context) error {
	addr, stop, err := p.fw.Forward(ctx)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		stop()
		return errClosed
	}
	if p.stop != nil {
		p.stop()
	}
	p.addr, p.stop, p.gen = addr, stop, p.gen+1
	return nil
}

// Close tears down the forward; later reconnects are refused.
func (p *Proxy) Close() {
	p.mu.Lock()
	p.closed = true
	stop := p.stop
	p.stop = nil
	p.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The console sets its headers on its responses (and ModifyResponse
	// ours over them); drop the guard's so they are not doubled.
	for k := range w.Header() {
		w.Header().Del(k)
	}
	p.rp.ServeHTTP(w, r)
}

// ping asks the console's /api/ping through the forward, with the token:
// it checks the forward, the token and the console's version before a link
// is printed.
func (p *Proxy) ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1"+pingPath, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+p.token)
	resp, err := p.tr.RoundTrip(req)
	if err != nil {
		return fmt.Errorf("reach the console's listener (pod port %d): %w; a console older than this CLI has none: upgrade it with %s", consoleUIPort, err, install.InstallCommand(p.local))
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusNotFound:
		return errors.New(tooOldMessage(p.local))
	case http.StatusUnauthorized:
		return errors.New("the console refused the token from the Secret " + tokenSecretRef + ": it may have just been replaced, try again in a minute, or run " + install.InstallCommand(p.local))
	case http.StatusServiceUnavailable:
		return errors.New("the console has no token yet (its pod reads the Secret " + tokenSecretRef + "): try again in a minute, or run " + install.InstallCommand(p.local))
	default:
		return fmt.Errorf("the console answered %s to %s", resp.Status, pingPath)
	}
}

func (p *Proxy) current() (string, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "", 0, errClosed
	}
	if p.addr == "" {
		return "", 0, errors.New("proxy not started")
	}
	return p.addr, p.gen, nil
}

// reopen replaces the forward of generation failed and returns the new
// one. If it was already replaced, the current one is returned; if a
// reopen is in flight, it waits for that one. Forward itself runs outside
// the lock.
func (p *Proxy) reopen(ctx context.Context, failed uint64) (string, uint64, error) {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return "", 0, errClosed
		}
		if p.gen != failed && p.addr != "" {
			a, g := p.addr, p.gen
			p.mu.Unlock()
			return a, g, nil
		}
		if ch := p.opening; ch != nil {
			p.mu.Unlock()
			select {
			case <-ch:
			case <-ctx.Done():
				return "", 0, ctx.Err()
			}
			p.mu.Lock()
			moved := p.gen != failed
			p.mu.Unlock()
			if !moved {
				return "", 0, errors.New("reconnect failed")
			}
			continue
		}
		ch := make(chan struct{})
		p.opening = ch
		old := p.stop
		p.stop = nil
		p.mu.Unlock()

		if old != nil {
			old()
		}
		octx, cancel := context.WithTimeout(context.Background(), openTimeout)
		addr, stop, err := p.fw.Forward(octx)
		cancel()

		p.mu.Lock()
		p.opening = nil
		close(ch)
		switch {
		case p.closed:
			// Shut down while we were opening: do not leak the new forward.
			p.mu.Unlock()
			if err == nil {
				stop()
			}
			return "", 0, errClosed
		case err != nil:
			p.mu.Unlock()
			return "", 0, err
		}
		p.addr, p.stop, p.gen = addr, stop, p.gen+1
		g := p.gen
		p.mu.Unlock()
		// Keep-alive connections to the dead forward's port are stale.
		p.next.CloseIdleConnections()
		return addr, g, nil
	}
}

func (p *Proxy) errorHandler(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
		return // the browser went away; nothing to tell it
	}
	securityHeaders(w.Header())
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadGateway)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": unavailableMsg})
}

// reconnectTransport sends each attempt to the current forward, re-opens
// it when the connection is gone, and retries GET/HEAD once on the new one.
type reconnectTransport struct {
	p    *Proxy
	next http.RoundTripper
}

func (t *reconnectTransport) attempt(req *http.Request, addr string) (*http.Response, bool, error) {
	fresh := false
	trace := &httptrace.ClientTrace{GotConn: func(i httptrace.GotConnInfo) { fresh = !i.Reused }}
	r := req.Clone(httptrace.WithClientTrace(req.Context(), trace))
	r.URL.Scheme, r.URL.Host = "http", addr
	r.Host = addr // the console's guard wants a loopback Host
	resp, err := t.next.RoundTrip(r)
	return resp, err != nil && connLost(err, fresh), err
}

func (t *reconnectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	addr, gen, err := t.p.current()
	if err != nil {
		return nil, err
	}
	resp, lost, err := t.attempt(req, addr)
	if !lost || req.Context().Err() != nil {
		return resp, err
	}
	addr, _, rerr := t.p.reopen(req.Context(), gen)
	if rerr != nil {
		return nil, errors.Join(err, rerr)
	}
	if !retryable(req) {
		return nil, err
	}
	resp, _, err = t.attempt(req, addr)
	return resp, err
}

// retryable: only safe requests with no body. A POST may have reached the
// console before the connection broke, so it is never sent twice.
func retryable(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	return r.Body == nil || r.Body == http.NoBody
}

// connLost reports whether err means the forward is gone: the local port
// refuses connections, or a connection just dialled broke before a
// response (a port-forward whose pod is gone accepts, then hangs up). An
// error on a reused keep-alive connection is just that connection.
func connLost(err error, freshConn bool) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	return freshConn && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || isReset(err) ||
		// net/http's unexported errServerClosedIdle: the peer closed a
		// connection we had only just opened.
		strings.Contains(err.Error(), "server closed idle connection"))
}

func isReset(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "read"
}

// tooOld turns the console's 404 for /api/ping into a readable 502.
func tooOld(r *http.Response, local bool) {
	r.Body.Close()
	msg := tooOldMessage(local) + "\n"
	r.StatusCode = http.StatusBadGateway
	r.Status = "502 Bad Gateway"
	r.Body = io.NopCloser(strings.NewReader(msg))
	r.ContentLength = int64(len(msg))
	r.Header.Set("Content-Length", strconv.Itoa(len(msg)))
	r.Header.Set("Content-Type", "text/plain; charset=utf-8")
}
