package harness

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
)

// storeGate is an HTTP proxy between a coordinator and the object store
// that can hold the coordinator's writes of chosen objects, so a test can
// stop the coordinator between two writes deterministically, or delay them
// and deliver them late. It records the conditional creates the store
// refused.
type storeGate struct {
	addr   string
	srv    *http.Server
	proxy  *httputil.ReverseProxy
	closed chan struct{}

	mu      sync.Mutex
	holds   []*writeHold
	delays  []*writeDelay
	refused []string // keys of conditional creates answered 412
}

// writeDelay holds the PUTs of objects whose key starts with prefix and
// forwards them once released.
type writeDelay struct {
	prefix  string
	release chan struct{}
	stop    sync.Once
	pending sync.WaitGroup // held writes not yet answered by the store

	mu   sync.Mutex
	held []string // keys, in arrival order
}

func (d *writeDelay) keys() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.held)
}

// writeHold holds the PUTs of objects whose key ends in suffix until it is
// released.
type writeHold struct {
	suffix  string
	held    chan struct{} // closed when the first such PUT arrives
	once    sync.Once
	release chan struct{}
	stop    sync.Once
}

// startStoreGate serves a gate in front of endpoint on a loopback port. The
// gate passes requests through unchanged, Host header included, so the
// coordinator's request signatures stay valid.
func startStoreGate(endpoint string) (*storeGate, error) {
	target, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	g := &storeGate{addr: ln.Addr().String(), proxy: httputil.NewSingleHostReverseProxy(target), closed: make(chan struct{})}
	g.proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		w.WriteHeader(http.StatusBadGateway) // the coordinator retries or has gone
	}
	g.srv = &http.Server{Handler: g}
	go func() { _ = g.srv.Serve(ln) }()
	return g, nil
}

func (g *storeGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h := g.holdFor(r); h != nil {
		h.once.Do(func() { close(h.held) })
		// A held write is never forwarded. The request's context cannot tell
		// whether the coordinator has died (net/http watches the connection
		// only once the body has been read), so forwarding after release
		// could land the write of a dead coordinator. A live one retries the
		// refusal, and the retry is no longer held.
		select {
		case <-h.release:
			w.WriteHeader(http.StatusServiceUnavailable)
		case <-r.Context().Done():
		}
		return
	}
	if d := g.delayFor(r); d != nil {
		g.delayed(d, w, r)
		return
	}
	g.forward(w, r)
}

// delayed holds r until d is released, then forwards it whether or not
// its sender still waits for the answer. The body is read first, as the
// sender has sent it; the forwarded request no longer depends on the
// sender's connection.
func (g *storeGate) delayed(d *writeDelay, w http.ResponseWriter, r *http.Request) {
	defer d.pending.Done() // added by delayFor
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	d.mu.Lock()
	d.held = append(d.held, objectKey(r))
	d.mu.Unlock()
	select {
	case <-d.release:
	case <-g.closed:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	late := r.Clone(context.WithoutCancel(r.Context()))
	late.Body = io.NopCloser(bytes.NewReader(body))
	g.forward(w, late)
}

// forward passes r to the store and records a refused conditional create.
func (g *storeGate) forward(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut || r.Header.Get("If-None-Match") == "" {
		g.proxy.ServeHTTP(w, r)
		return
	}
	rec := &statusRecorder{ResponseWriter: w}
	g.proxy.ServeHTTP(rec, r)
	if rec.status == http.StatusPreconditionFailed {
		g.mu.Lock()
		g.refused = append(g.refused, objectKey(r))
		g.mu.Unlock()
	}
}

// statusRecorder notes the status code written through it.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

// objectKey is the key of the object a path-style request addresses:
// its path after the bucket.
func objectKey(r *http.Request) string {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return key
}

// delayFor returns the delay r is subject to, counting r as pending on it.
func (g *storeGate) delayFor(r *http.Request) *writeDelay {
	if r.Method != http.MethodPut {
		return nil
	}
	key := objectKey(r)
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, d := range g.delays {
		if strings.HasPrefix(key, d.prefix) {
			d.pending.Add(1)
			return d
		}
	}
	return nil
}

func (g *storeGate) delay(prefix string) *writeDelay {
	d := &writeDelay{prefix: prefix, release: make(chan struct{})}
	g.mu.Lock()
	g.delays = append(g.delays, d)
	g.mu.Unlock()
	return d
}

// undelay stops delaying d's writes, forwards those waiting and waits for
// the store's answers.
func (g *storeGate) undelay(d *writeDelay) {
	g.mu.Lock()
	g.delays = slices.DeleteFunc(g.delays, func(x *writeDelay) bool { return x == d })
	g.mu.Unlock()
	d.stop.Do(func() { close(d.release) })
	d.pending.Wait()
}

func (g *storeGate) refusedKeys() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.refused)
}

func (g *storeGate) holdFor(r *http.Request) *writeHold {
	if r.Method != http.MethodPut {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, h := range g.holds {
		if strings.HasSuffix(r.URL.Path, "/"+h.suffix) {
			return h
		}
	}
	return nil
}

func (g *storeGate) hold(suffix string) *writeHold {
	h := &writeHold{suffix: suffix, held: make(chan struct{}), release: make(chan struct{})}
	g.mu.Lock()
	g.holds = append(g.holds, h)
	g.mu.Unlock()
	return h
}

// unhold releases h and stops holding its writes.
func (g *storeGate) unhold(h *writeHold) {
	g.mu.Lock()
	for i, x := range g.holds {
		if x == h {
			g.holds = append(g.holds[:i], g.holds[i+1:]...)
			break
		}
	}
	g.mu.Unlock()
	h.stop.Do(func() { close(h.release) })
}

func (g *storeGate) close() {
	close(g.closed)
	g.mu.Lock()
	holds := append([]*writeHold(nil), g.holds...)
	g.mu.Unlock()
	for _, h := range holds {
		g.unhold(h)
	}
	_ = g.srv.Close()
}
