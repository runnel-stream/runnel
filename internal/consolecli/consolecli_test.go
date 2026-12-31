package consolecli

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local/localtest"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

const (
	testPort  = 4321
	testHost  = "127.0.0.1:4321"
	testToken = "console-token"
)

// fakeForwarder hands out the addresses in addrs, one per Forward call;
// once they run out it repeats the last one. errs[i], when set, makes the
// i-th call fail instead.
type fakeForwarder struct {
	mu    sync.Mutex
	addrs []string
	errs  map[int]error
	calls int
	stops int
	delay time.Duration
}

func (f *fakeForwarder) Forward(context.Context) (string, func(), error) {
	time.Sleep(f.delay)
	f.mu.Lock()
	defer f.mu.Unlock()
	i := f.calls
	f.calls++
	if err := f.errs[i]; err != nil {
		return "", nil, err
	}
	if i >= len(f.addrs) {
		i = len(f.addrs) - 1
	}
	var once sync.Once
	return f.addrs[i], func() {
		once.Do(func() {
			f.mu.Lock()
			f.stops++
			f.mu.Unlock()
		})
	}, nil
}

func (f *fakeForwarder) counts() (calls, stops int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.stops
}

func (f *fakeForwarder) callCount() int { c, _ := f.counts(); return c }

// deadAddr is an address nothing listens on: dialling it is refused.
func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	l.Close()
	return addr
}

// hangUpAddr accepts connections and closes them at once, like a
// port-forward whose pod has gone.
func hangUpAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	return l.Addr().String()
}

// recorded is what the upstream saw of one request.
type recorded struct {
	method, path, host string
	header             http.Header
}

// upstream is a stand-in for the console's loopback listener: it records
// each request and answers 201 "upstream:<method> <path>".
type upstream struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []recorded
	hits atomic.Int32
}

func newUpstream(t *testing.T) *upstream {
	u := &upstream{}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		u.mu.Lock()
		u.reqs = append(u.reqs, recorded{r.Method, r.URL.Path, r.Host, r.Header.Clone()})
		u.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, "upstream:"+r.Method+" "+r.URL.Path)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *upstream) addr() string { return u.srv.Listener.Addr().String() }

func (u *upstream) last(t *testing.T) recorded {
	t.Helper()
	u.mu.Lock()
	defer u.mu.Unlock()
	require.NotEmpty(t, u.reqs, "upstream got no request")
	return u.reqs[len(u.reqs)-1]
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newHandlerWith(t *testing.T, proxy http.Handler, now func() time.Time) (*Handler, string) {
	t.Helper()
	h, err := NewHandler(HandlerConfig{Port: testPort, Proxy: proxy, Now: now})
	require.NoError(t, err)
	key, err := h.NewLink()
	require.NoError(t, err)
	return h, key
}

// newTestHandler is the guarded server over a started proxy on fw.
func newTestHandler(t *testing.T, fw Forwarder) (*Handler, string) {
	t.Helper()
	p := NewProxy(fw, testToken)
	require.NoError(t, p.Start(context.Background()))
	t.Cleanup(p.Close)
	return newHandlerWith(t, p, nil)
}

func do(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	if r.Host == "example.com" { // httptest.NewRequest's default
		r.Host = testHost
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func authed(h *Handler, r *http.Request) *http.Request {
	r.AddCookie(&http.Cookie{Name: CookieName(testPort), Value: h.session})
	return r
}

func TestLaunchKeySingleUse(t *testing.T) {
	up := newUpstream(t)
	h, key := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})

	w := do(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil))
	require.Equal(t, http.StatusSeeOther, w.Code)
	require.Equal(t, "/", w.Header().Get("Location"), "the key is stripped from the redirect")
	cs := w.Result().Cookies()
	require.Len(t, cs, 1)
	c := cs[0]
	require.Equal(t, "runnel_console_4321", c.Name)
	require.Equal(t, h.session, c.Value)
	require.True(t, c.HttpOnly)
	require.Equal(t, http.SameSiteStrictMode, c.SameSite)
	require.Equal(t, "/", c.Path)
	require.NotEqual(t, key, c.Value, "the session is a separate random value")
	require.Len(t, c.Value, 64)
	require.NotContains(t, w.Body.String(), key)
	require.NotContains(t, w.Body.String(), h.session)
	require.Zero(t, up.hits.Load(), "the login does not reach the console")

	// Second use: refused, no cookie, a hint.
	w = do(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil))
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Empty(t, w.Result().Cookies())
	require.Contains(t, w.Body.String(), "press Enter")

	// The cookie then works.
	w = do(h, authed(h, httptest.NewRequest(http.MethodGet, "/", nil)))
	require.Equal(t, http.StatusCreated, w.Code)

	// A reload of the link with the session just redirects; path and other
	// parameters survive; an open redirect is never produced.
	w = do(h, authed(h, httptest.NewRequest(http.MethodGet, "/runs?x=1&key="+key, nil)))
	require.Equal(t, http.StatusSeeOther, w.Code)
	require.Equal(t, "/runs?x=1", w.Header().Get("Location"))
	w = do(h, authed(h, httptest.NewRequest(http.MethodGet, "//evil.example/?key="+key, nil)))
	require.Equal(t, http.StatusSeeOther, w.Code)
	require.Equal(t, "/", w.Header().Get("Location"))

	// A new link works once and replaces any unused one; a wrong guess does
	// not burn the real key.
	k2, _ := h.NewLink()
	k3, _ := h.NewLink()
	require.NotEqual(t, k2, k3)
	require.Equal(t, http.StatusUnauthorized, do(h, httptest.NewRequest(http.MethodGet, "/?key="+k2, nil)).Code)
	require.Equal(t, http.StatusUnauthorized, do(h, httptest.NewRequest(http.MethodGet, "/?key=nope", nil)).Code)
	require.Equal(t, http.StatusSeeOther, do(h, httptest.NewRequest(http.MethodGet, "/?key="+k3, nil)).Code)
}

func TestLaunchKeyExpires(t *testing.T) {
	c := &clock{t: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)}
	h, key := newHandlerWith(t, http.NotFoundHandler(), c.now)
	c.add(LinkTTL)
	require.Equal(t, http.StatusUnauthorized, do(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil)).Code)

	k2, _ := h.NewLink() // a fresh 10 minutes
	c.add(LinkTTL - time.Second)
	require.Equal(t, http.StatusSeeOther, do(h, httptest.NewRequest(http.MethodGet, "/?key="+k2, nil)).Code)
}

func TestLocalServerHostCheck(t *testing.T) {
	up := newUpstream(t)
	h, key := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	for _, host := range []string{"evil.example:4321", "evil.example", "127.0.0.1:9999", "127.0.0.1", "localhost", "[::1]:4321", "0.0.0.0:4321"} {
		r := authed(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil))
		r.Host = host
		require.Equal(t, http.StatusForbidden, do(h, r).Code, "Host %q", host)
	}
	require.Zero(t, up.hits.Load())
	for _, host := range []string{"127.0.0.1:4321", "localhost:4321", "LOCALHOST:4321"} {
		r := authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil))
		r.Host = host
		require.Equal(t, http.StatusCreated, do(h, r).Code, "Host %q", host)
	}
	// The key still works: a refused Host did not burn it.
	require.Equal(t, http.StatusSeeOther, do(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil)).Code)
}

func TestCrossSiteRefused(t *testing.T) {
	up := newUpstream(t)
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	cases := []struct {
		name   string
		method string
		header map[string]string
		want   int
	}{
		{"cross-site post", http.MethodPost, map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
		{"same-site post", http.MethodPost, map[string]string{"Sec-Fetch-Site": "same-site"}, http.StatusForbidden},
		{"foreign origin post", http.MethodPost, map[string]string{"Origin": "http://evil.example"}, http.StatusForbidden},
		{"foreign origin get", http.MethodGet, map[string]string{"Origin": "http://evil.example"}, http.StatusForbidden},
		{"other port origin", http.MethodPost, map[string]string{"Origin": "http://127.0.0.1:9999"}, http.StatusForbidden},
		{"null origin", http.MethodDelete, map[string]string{"Origin": "null"}, http.StatusForbidden},
		{"same origin", http.MethodPost, map[string]string{"Sec-Fetch-Site": "same-origin", "Origin": "http://127.0.0.1:4321"}, http.StatusCreated},
		{"localhost origin", http.MethodPut, map[string]string{"Origin": "http://localhost:4321"}, http.StatusCreated},
		{"cross-site get", http.MethodGet, map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
		{"same-site get", http.MethodGet, map[string]string{"Sec-Fetch-Site": "same-site"}, http.StatusForbidden},
		{"typed-in get", http.MethodGet, map[string]string{"Sec-Fetch-Site": "none"}, http.StatusCreated},
		{"no headers (curl)", http.MethodPost, nil, http.StatusCreated},
	}
	for _, c := range cases {
		r := authed(h, httptest.NewRequest(c.method, "/api/runs", strings.NewReader("{}")))
		for k, v := range c.header {
			r.Header.Set(k, v)
		}
		require.Equal(t, c.want, do(h, r).Code, c.name)
	}
	require.EqualValues(t, 4, up.hits.Load())

	// A cross-site navigation to the launch link is refused before the
	// key is looked at, and does not burn it.
	h2, key := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	r := httptest.NewRequest(http.MethodGet, "/?key="+key, nil)
	r.Header.Set("Sec-Fetch-Site", "cross-site")
	require.Equal(t, http.StatusForbidden, do(h2, r).Code)
	require.Equal(t, http.StatusSeeOther, do(h2, httptest.NewRequest(http.MethodGet, "/?key="+key, nil)).Code)
}

func TestHeadDoesNotRedeemKey(t *testing.T) {
	h, key := newHandlerWith(t, http.NotFoundHandler(), nil)
	w := do(h, httptest.NewRequest(http.MethodHead, "/?key="+key, nil))
	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.Empty(t, w.Result().Cookies())
	require.Equal(t, http.StatusSeeOther, do(h, httptest.NewRequest(http.MethodGet, "/?key="+key, nil)).Code, "the HEAD did not burn the key")
}

func TestProxyDropsUpstreamSetCookie(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.SetCookie(w, &http.Cookie{Name: CookieName(testPort), Value: "attacker"})
		http.SetCookie(w, &http.Cookie{Name: "other", Value: "v"})
		io.WriteString(w, "ok")
	}))
	defer console.Close()
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}})
	w := do(h, authed(h, httptest.NewRequest(http.MethodGet, "/", nil)))
	require.Equal(t, http.StatusOK, w.Code)
	require.Empty(t, w.Header().Values("Set-Cookie"))
}

// A console that refuses the token (its Secret was replaced) gets the
// browser a JSON 401 that says what to do.
func TestProxyTokenChanged(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorised", http.StatusUnauthorized)
	}))
	defer console.Close()
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}})
	for _, m := range []string{http.MethodGet, http.MethodDelete} {
		w := do(h, authed(h, httptest.NewRequest(m, "/api/projects", nil)))
		require.Equal(t, http.StatusUnauthorized, w.Code, m)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"), m)
		require.JSONEq(t, `{"error":"the console token changed; restart runnel console"}`, w.Body.String(), m)
		require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"), m)
	}
}

func TestQuietClientGo(t *testing.T) {
	old := os.Stderr
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stderr = w
	handlers := utilruntime.ErrorHandlers
	defer func() { os.Stderr = old; utilruntime.ErrorHandlers = handlers }()
	QuietClientGo()
	utilruntime.HandleError(errors.New("an error from a dropped port-forward"))
	klog.Error("a klog error")
	klog.Flush()
	w.Close()
	got, _ := io.ReadAll(r)
	require.Empty(t, string(got), "written to stderr")
}

func TestRequiresCookie(t *testing.T) {
	up := newUpstream(t)
	h, key := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	for _, path := range []string{"/", "/app.js", "/api/ping", "/api/events", "/no/such/page"} {
		for _, m := range []string{http.MethodGet, http.MethodPost} {
			w := do(h, httptest.NewRequest(m, path, nil))
			require.Equal(t, http.StatusUnauthorized, w.Code, "%s %s", m, path)
			require.NotContains(t, w.Body.String(), "upstream")
		}
	}
	// A wrong value, the launch key as a cookie, the right value under
	// another port's name: all refused.
	for _, c := range []*http.Cookie{
		{Name: CookieName(testPort), Value: h.session + "x"},
		{Name: CookieName(testPort), Value: key},
		{Name: CookieName(9999), Value: h.session},
		{Name: "runnel_console", Value: h.session},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.AddCookie(c)
		require.Equal(t, http.StatusUnauthorized, do(h, r).Code, "cookie %s", c.Name)
	}
	require.Zero(t, up.hits.Load(), "the console was reached without a session")
}

func TestSecurityHeadersEverywhere(t *testing.T) {
	up := newUpstream(t)
	h, key := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	reqs := map[string]*http.Request{
		"401":   httptest.NewRequest(http.MethodGet, "/", nil),
		"login": httptest.NewRequest(http.MethodGet, "/?key="+key, nil),
		"proxy": authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)),
	}
	for name, r := range reqs {
		w := do(h, r)
		require.Equal(t, "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; frame-ancestors 'none'", w.Header().Get("Content-Security-Policy"), name)
		require.Contains(t, w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'", name)
		require.Equal(t, "nosniff", w.Header().Get("X-Content-Type-Options"), name)
		require.Equal(t, "no-referrer", w.Header().Get("Referrer-Policy"), name)
		require.Equal(t, "DENY", w.Header().Get("X-Frame-Options"), name)
	}
}

func TestProxyAddsTokenStripsCookie(t *testing.T) {
	up := newUpstream(t)
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	r := authed(h, httptest.NewRequest(http.MethodGet, "/api/projects?x=1", nil))
	r.AddCookie(&http.Cookie{Name: "other", Value: "v"})
	r.Header.Set("Authorization", "Bearer from-the-browser")
	w := do(h, r)
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, "upstream:GET /api/projects", w.Body.String())
	got := up.last(t)
	require.Equal(t, "Bearer "+testToken, got.header.Get("Authorization"))
	require.Len(t, got.header.Values("Authorization"), 1)
	require.Empty(t, got.header.Values("Cookie"))
	require.Equal(t, up.addr(), got.host, "the Host is the forward's address")
}

func TestProxyStripsBrowserHeaders(t *testing.T) {
	up := newUpstream(t)
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{up.addr()}})
	r := authed(h, httptest.NewRequest(http.MethodPost, "/api/runs", strings.NewReader("{}")))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://127.0.0.1:4321")
	r.Header.Set("Referer", "http://127.0.0.1:4321/projects")
	r.Header.Set("Sec-Fetch-Site", "same-origin")
	r.Header.Set("Sec-Fetch-Mode", "cors")
	r.Header.Set("Sec-Fetch-Dest", "empty")
	r.Header.Set("Sec-Fetch-User", "?1")
	r.Header.Set("Sec-Fetch-Storage-Access", "active")
	require.Equal(t, http.StatusCreated, do(h, r).Code)
	got := up.last(t)
	for k := range got.header {
		require.False(t, strings.HasPrefix(http.CanonicalHeaderKey(k), "Sec-Fetch-"), "header %s reached the console", k)
	}
	for _, k := range []string{"Origin", "Referer", "Cookie"} {
		require.Empty(t, got.header.Values(k), "header %s reached the console", k)
	}
	require.Equal(t, "Bearer "+testToken, got.header.Get("Authorization"))
	require.Equal(t, "application/json", got.header.Get("Content-Type"), "other headers pass")
}

// frontServer serves h on a real listener; requests to it carry testHost.
func frontServer(t *testing.T, h *Handler) *httptest.Server {
	front := httptest.NewServer(h)
	t.Cleanup(front.Close)
	return front
}

func TestProxyStreamsSSE(t *testing.T) {
	release := make(chan struct{})
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < 3; i++ {
			io.WriteString(w, "event: tick\ndata: "+string(rune('0'+i))+"\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-time.After(200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		select { // hold the stream open, as the console does
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer console.Close()
	defer close(release)
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}})
	front := frontServer(t, h)
	req, _ := http.NewRequest(http.MethodGet, front.URL+"/api/events", nil)
	req.Host = testHost
	authed(h, req)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	lines := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "data: ") {
				lines <- sc.Text()
			}
		}
		close(lines)
	}()
	start := time.Now()
	var at []time.Duration
	for i := 0; i < 3; i++ {
		select {
		case l := <-lines:
			require.Equal(t, "data: "+string(rune('0'+i)), l)
			at = append(at, time.Since(start))
		case <-time.After(2 * time.Second):
			t.Fatalf("event %d not delivered: the proxy buffers the stream", i)
		}
	}
	// The first event arrives before the console's first pause ends, and
	// the events come apart, not in one burst at the end.
	require.Less(t, at[0], 150*time.Millisecond, "first event late: %v", at)
	require.Greater(t, at[2]-at[0], 300*time.Millisecond, "events arrived in a burst: %v", at)
}

func TestForwardReconnects(t *testing.T) {
	up := newUpstream(t)
	fw := &fakeForwarder{addrs: []string{deadAddr(t), up.addr()}}
	h, _ := newTestHandler(t, fw)
	w := do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, "upstream:GET /api/ping", w.Body.String())
	calls, stops := fw.counts()
	require.Equal(t, 2, calls)
	require.Equal(t, 1, stops, "the dead forward was stopped")
	require.Equal(t, up.addr(), up.last(t).host, "the new forward's address is the Host")
	// The next request uses the new forward directly.
	do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, 2, fw.callCount())
	require.EqualValues(t, 2, up.hits.Load())
}

func TestForwardReconnectsAfterFailedReopen(t *testing.T) {
	up := newUpstream(t)
	fw := &fakeForwarder{addrs: []string{deadAddr(t), up.addr()}, errs: map[int]error{1: errors.New("no ready console pod")}}
	h, _ := newTestHandler(t, fw)
	w := do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, http.StatusBadGateway, w.Code)
	require.Contains(t, w.Body.String(), unavailableMsg)
	require.Equal(t, 2, fw.callCount(), "one reopen per request, not a loop")
	// The next request tries again and gets through.
	w = do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, 3, fw.callCount())
}

func TestProxyReconnectsWhenForwardHangsUp(t *testing.T) {
	up := newUpstream(t)
	fw := &fakeForwarder{addrs: []string{hangUpAddr(t), up.addr()}}
	h, _ := newTestHandler(t, fw)
	w := do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, 2, fw.callCount())
}

func TestProxyConcurrentFailuresReconnectOnce(t *testing.T) {
	up := newUpstream(t)
	fw := &fakeForwarder{addrs: []string{deadAddr(t), up.addr()}, delay: 20 * time.Millisecond}
	h, _ := newTestHandler(t, fw)
	var wg sync.WaitGroup
	codes := make([]int, 8)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i] = do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil))).Code
		}()
	}
	wg.Wait()
	for i, c := range codes {
		require.Equal(t, http.StatusCreated, c, "request %d", i)
	}
	require.Equal(t, 2, fw.callCount())
}

func TestProxyPostDuringOutageIs502WithoutRetry(t *testing.T) {
	up := newUpstream(t)
	fw := &fakeForwarder{addrs: []string{deadAddr(t), up.addr()}}
	h, _ := newTestHandler(t, fw)
	r := authed(h, httptest.NewRequest(http.MethodPost, "/api/runs", strings.NewReader(`{"pipeline":"a"}`)))
	r.Header.Set("Content-Type", "application/json")
	w := do(h, r)
	require.Equal(t, http.StatusBadGateway, w.Code)
	require.Contains(t, w.Body.String(), unavailableMsg)
	require.NotEmpty(t, w.Header().Get("Content-Security-Policy"))
	require.Zero(t, up.hits.Load(), "the POST was retried")
	require.Equal(t, 2, fw.callCount(), "reconnected for the next request")
	// The user's retry goes through on the new forward.
	r = authed(h, httptest.NewRequest(http.MethodPost, "/api/runs", strings.NewReader(`{}`)))
	w = do(h, r)
	require.Equal(t, http.StatusCreated, w.Code)
	require.EqualValues(t, 1, up.hits.Load())
}

func TestProxyNoReconnectAfterClose(t *testing.T) {
	fw := &fakeForwarder{addrs: []string{deadAddr(t), deadAddr(t)}}
	p := NewProxy(fw, testToken)
	require.NoError(t, p.Start(context.Background()))
	p.Close()
	h, _ := newHandlerWith(t, p, nil)
	require.Equal(t, http.StatusBadGateway, do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil))).Code)
	require.Equal(t, 1, fw.callCount())
	_, _, err := p.reopen(context.Background(), 1)
	require.ErrorIs(t, err, errClosed)
}

func TestConnLostOnlyForFreshConnections(t *testing.T) {
	dial := &net.OpError{Op: "dial", Err: io.EOF}
	require.True(t, connLost(dial, false), "dial error")
	require.False(t, connLost(io.EOF, false), "EOF on a reused keep-alive connection")
	require.True(t, connLost(io.EOF, true), "EOF on a fresh connection")
	require.True(t, connLost(&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, true), "reset on a fresh connection")
	require.False(t, connLost(&net.OpError{Op: "read", Err: errors.New("connection reset by peer")}, false), "reset on a reused connection")
	require.False(t, connLost(errors.New("http: server closed idle connection"), false))
	require.True(t, connLost(errors.New("http: server closed idle connection"), true))
}

// oldConsole answers 404 for everything, as a console from before the
// UI listener's /api/ping would.
func oldConsole(t *testing.T) string {
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
}

func TestTooOldConsoleMessage(t *testing.T) {
	addr := oldConsole(t)
	// Through the browser's proxy: a readable message, not a bare 404.
	h, _ := newTestHandler(t, &fakeForwarder{addrs: []string{addr}})
	w := do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/ping", nil)))
	require.Equal(t, http.StatusBadGateway, w.Code)
	require.Contains(t, w.Body.String(), "the console in the cluster is too old for this CLI")
	require.Contains(t, w.Body.String(), "runnel install")
	// Other 404s pass as they are.
	w = do(h, authed(h, httptest.NewRequest(http.MethodGet, "/api/nosuch", nil)))
	require.Equal(t, http.StatusNotFound, w.Code)

	// At start: serve refuses before printing a link.
	var out bytes.Buffer
	err := serve(context.Background(), &fakeForwarder{addrs: []string{addr}}, testToken, serveOptions{}, &out)
	require.ErrorContains(t, err, "the console in the cluster is too old for this CLI")
	require.NotContains(t, out.String(), "key=")
}

var linkRE = regexp.MustCompile(`http://127\.0\.0\.1:(\d+)/\?key=([0-9a-f]{64})`)

// syncBuffer is a bytes.Buffer safe for one writer and one reader.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func waitLinks(t *testing.T, out *syncBuffer, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if m := linkRE.FindAllString(out.String(), -1); len(m) >= n {
			return m
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no %d links in output: %q", n, out.String())
	return nil
}

func TestServeEndToEnd(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+testToken {
			http.Error(w, "unauthorised", http.StatusUnauthorized)
			return
		}
		io.WriteString(w, "console:"+r.URL.Path)
	}))
	defer console.Close()
	fw := &fakeForwarder{addrs: []string{console.Listener.Addr().String()}}
	inR, inW := io.Pipe()
	defer inW.Close()
	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, fw, testToken, serveOptions{In: inR}, out) }()

	link := waitLinks(t, out, 1)[0]
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar}
	resp, err := client.Get(link)
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "console:/", string(body), "redirected to / and proxied with the token")
	require.NotContains(t, resp.Request.URL.String(), "key=")

	// Used: refused in another browser.
	resp, err = http.Get(link)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// Enter prints a new link, which works once.
	io.WriteString(inW, "\n")
	link2 := waitLinks(t, out, 2)[1]
	require.NotEqual(t, link, link2)
	jar2, _ := cookiejar.New(nil)
	resp, err = (&http.Client{Jar: jar2}).Get(link2)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "a second browser signs in with the new link")

	require.NotContains(t, out.String(), testToken, "the token is never printed")
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not stop on cancel")
	}
	_, stops := fw.counts()
	require.Equal(t, 1, stops, "the forward is stopped on exit")
}

// With Wait a console that is still starting is tried again, as after
// `runnel up` started a stopped cluster; without it the first failure ends
// the command.
func TestServeWaitsForConsole(t *testing.T) {
	old := retryInterval
	retryInterval = 10 * time.Millisecond
	defer func() { retryInterval = old }()
	var pings atomic.Int32
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pings.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer console.Close()
	addr := console.Listener.Addr().String()

	require.ErrorContains(t, serve(context.Background(), &fakeForwarder{addrs: []string{addr}}, testToken, serveOptions{}, io.Discard), "no token yet")
	require.EqualValues(t, 1, pings.Load())

	pings.Store(0)
	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, &fakeForwarder{addrs: []string{addr, addr, addr}}, testToken, serveOptions{Wait: time.Minute}, out)
	}()
	waitLinks(t, out, 1)
	require.EqualValues(t, 3, pings.Load())
	cancel()
	require.NoError(t, <-done)
}

type hungForwarder struct{}

func (hungForwarder) Forward(context.Context) (string, func(), error) { select {} }

// One try that hangs does not outlast the wait, wherever it hangs.
func TestServeWaitBounded(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer console.Close()
	for _, fw := range []Forwarder{hungForwarder{}, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}}} {
		start := time.Now()
		err := serve(context.Background(), fw, testToken, serveOptions{Wait: 100 * time.Millisecond}, io.Discard)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(start), 10*time.Second)
	}
}

// Every text that names runnel install names runnel up for the local
// cluster, and is what it was for any other.
func TestAdvice(t *testing.T) {
	var status int
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	defer srv.Close()
	cfg := &rest.Config{Host: srv.URL}
	ctx := context.Background()
	token := func(local bool) error { _, err := ReadToken(ctx, cfg, local); return err }
	forward := func(local bool) error { _, err := (&KubeForwarder{Config: cfg, Local: local}).Open(ctx); return err }
	ping := func(local bool) error {
		return serve(ctx, &fakeForwarder{addrs: []string{srv.Listener.Addr().String()}}, testToken, serveOptions{Local: local}, io.Discard)
	}
	for _, tc := range []struct {
		status int
		body   string
		do     func(local bool) error
		want   string
	}{
		{404, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`, token,
			"the Secret runnel-system/runnel-console is missing: Runnel's console is not installed in this cluster; run runnel install"},
		{200, `{"kind":"Secret","apiVersion":"v1"}`, token, `the Secret runnel-system/runnel-console has no "token": run runnel install`},
		{200, `{"kind":"PodList","apiVersion":"v1","items":[]}`, forward, "no ready console pod in namespace runnel-system: is Runnel installed (runnel install)?"},
		{404, "", ping, "the console in the cluster is too old for this CLI: upgrade it with runnel install"},
		{401, "", ping, "the console refused the token from the Secret runnel-system/runnel-console: it may have just been replaced, try again in a minute, or run runnel install"},
		{503, "", ping, "the console has no token yet (its pod reads the Secret runnel-system/runnel-console): try again in a minute, or run runnel install"},
	} {
		status, body = tc.status, tc.body
		require.EqualError(t, tc.do(false), tc.want)
		require.EqualError(t, tc.do(true), strings.ReplaceAll(tc.want, "runnel install", "runnel up"))
	}

	// A stopped local cluster refuses the connection.
	srv.Close()
	for _, do := range []func(bool) error{token, forward} {
		require.ErrorContains(t, do(true), "runnel up starts it")
		require.NotContains(t, do(false).Error(), "runnel up")
	}
}

// A caller's target is used as it is; no kubeconfig is looked for.
func TestRunTarget(t *testing.T) {
	api := httptest.NewServer(http.NotFoundHandler())
	defer api.Close()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "`+api.URL+`"}}]
contexts: [{name: mine, context: {cluster: c}}]
`), 0o600))
	target, err := install.LoadKubeconfig(path, "mine")
	require.NoError(t, err)
	var out bytes.Buffer
	require.Error(t, Run(context.Background(), Options{Target: target, Kubeconfig: "/nonexistent"}, &out))
	require.Contains(t, out.String(), "Opening the console of context mine (cluster "+api.URL+")")
}

func TestServeBindsLoopbackOnly(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer console.Close()
	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}}, testToken, serveOptions{}, out)
	}()
	m := linkRE.FindStringSubmatch(waitLinks(t, out, 1)[0])
	// Reaching the port by a non-loopback address of this machine fails.
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if !ok || ipn.IP.IsLoopback() || ipn.IP.To4() == nil {
			continue
		}
		c, err := net.DialTimeout("tcp", net.JoinHostPort(ipn.IP.String(), m[1]), 200*time.Millisecond)
		if err == nil {
			c.Close()
			t.Fatalf("the local server answers on %s", ipn.IP)
		}
	}
	cancel()
	require.NoError(t, <-done)
}

func TestServeRefusesWrongToken(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unauthorised", http.StatusUnauthorized)
	}))
	defer console.Close()
	var out bytes.Buffer
	err := serve(context.Background(), &fakeForwarder{addrs: []string{console.Listener.Addr().String()}}, testToken, serveOptions{}, &out)
	require.ErrorContains(t, err, "refused the token")
	require.NotContains(t, err.Error(), testToken)
}

// The token Secret is read with the kubeconfig the user gives; without it
// the command says to run runnel install.
func TestMissingTokenSecret(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	var out bytes.Buffer
	err := Run(context.Background(), Options{Kubeconfig: kc, Context: "envtest"}, &out)
	require.ErrorContains(t, err, "runnel install")
	require.Contains(t, out.String(), "Opening the console of context envtest (cluster "+cfg.Host+")")

	// With the Secret, the token is read (and not printed).
	ctx := context.Background()
	require.NoError(t, c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.SystemNamespace}}))
	require.NoError(t, c.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: names.SystemNamespace, Name: names.ConsoleTokenSecret},
		Data:       map[string][]byte{names.ConsoleTokenKey: []byte("abc123\n")},
	}))
	tok, err := ReadToken(ctx, cfg, false)
	require.NoError(t, err)
	require.Equal(t, "abc123", tok)

	// An empty key is as good as missing.
	var s corev1.Secret
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: names.ConsoleTokenSecret}, &s))
	s.Data = map[string][]byte{names.ConsoleTokenKey: nil}
	require.NoError(t, c.Update(ctx, &s))
	_, err = ReadToken(ctx, cfg, false)
	require.ErrorContains(t, err, "runnel install")
}

func TestMainUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Main(context.Background(), []string{"--help"}, strings.NewReader(""), &stdout, &stderr)
	require.Equal(t, 0, code)
	require.Contains(t, stdout.String(), "--open")
	require.Contains(t, stdout.String(), "--port")

	stdout.Reset()
	code = Main(context.Background(), []string{"--bogus"}, strings.NewReader(""), &stdout, &stderr)
	require.Equal(t, 2, code)
	code = Main(context.Background(), []string{"extra"}, strings.NewReader(""), &stdout, &stderr)
	require.Equal(t, 2, code)
	code = Main(context.Background(), []string{"--port", "70000"}, strings.NewReader(""), &stdout, &stderr)
	require.Equal(t, 2, code)
}

func TestLocalFlag(t *testing.T) {
	localtest.CheckFlags(t, func(flags ...string) (int, string) {
		var out bytes.Buffer
		code := Main(t.Context(), flags, strings.NewReader(""), &out, &out)
		return code, out.String()
	})
}

func TestServeLinkOpensARoute(t *testing.T) {
	console := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") }))
	defer console.Close()
	out := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, &fakeForwarder{addrs: []string{console.Listener.Addr().String()}}, testToken, serveOptions{Route: "/projects/demo/dev"}, out)
	}()
	link := waitLinks(t, out, 1)[0]
	require.Contains(t, out.String(), link+"#/projects/demo/dev\n", "the route follows the key as the fragment")
	cancel()
	<-done
}
