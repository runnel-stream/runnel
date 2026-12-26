package connector

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"runnel.stream/runnel/internal/names"
)

const testNamespace = "runnel-system"

// dial is one request the fake platform saw at its connect path.
type dial struct {
	at            time.Time
	path, query   string
	auth, version string
}

// fakePlatform is a hosted platform: it accepts the console's WebSocket at
// the connect path (or answers status when that is set), runs the yamux
// client on it, and relays requests by opening streams.
type fakePlatform struct {
	srv      *httptest.Server
	accepted chan *yamux.Session

	mu       sync.Mutex
	status   int    // non-zero: answer it instead of upgrading
	location string // with status, the Location header
	dials    []dial
	conns    []*websocket.Conn
}

func newPlatform(t *testing.T) *fakePlatform {
	t.Helper()
	f := &fakePlatform{accepted: make(chan *yamux.Session, 32)}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	f.cleanup(t)
	return f
}

// newTLSPlatform is a fakePlatform behind TLS, its certificate trusted by
// f.srv.Client() only.
func newTLSPlatform(t *testing.T) *fakePlatform {
	t.Helper()
	f := &fakePlatform{accepted: make(chan *yamux.Session, 32)}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	f.cleanup(t)
	return f
}

func (f *fakePlatform) cleanup(t *testing.T) {
	t.Cleanup(func() {
		f.drop()
		f.srv.CloseClientConnections()
		f.srv.Close()
	})
}

func (f *fakePlatform) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.dials = append(f.dials, dial{at: time.Now(), path: r.URL.Path, query: r.URL.RawQuery,
		auth: r.Header.Get("Authorization"), version: r.Header.Get(names.HeaderConsoleVersion)})
	status, location := f.status, f.location
	f.mu.Unlock()
	if r.URL.Path != names.PlatformConnectPath {
		http.NotFound(w, r)
		return
	}
	if location != "" {
		w.Header().Set("Location", location)
	}
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	f.mu.Lock()
	f.conns = append(f.conns, conn)
	f.mu.Unlock()
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	sess, err := yamux.Client(websocket.NetConn(context.Background(), conn, websocket.MessageBinary), cfg)
	if err != nil {
		conn.CloseNow()
		return
	}
	f.accepted <- sess
	<-sess.CloseChan()
	conn.CloseNow()
}

func (f *fakePlatform) setStatus(code int) {
	f.mu.Lock()
	f.status = code
	f.mu.Unlock()
}

func (f *fakePlatform) setRedirect(location string) {
	f.mu.Lock()
	f.status, f.location = http.StatusFound, location
	f.mu.Unlock()
}

func (f *fakePlatform) dialed() []dial {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]dial(nil), f.dials...)
}

// drop closes every WebSocket accepted so far, as a lost network would.
func (f *fakePlatform) drop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		c.CloseNow()
	}
	f.conns = nil
}

// next waits for the next tunnel the console opens.
func (f *fakePlatform) next(t *testing.T, within time.Duration) *yamux.Session {
	t.Helper()
	select {
	case s := <-f.accepted:
		return s
	case <-time.After(within):
		t.Fatalf("no tunnel within %v", within)
		return nil
	}
}

// get relays GET path over a new stream of sess.
func get(t *testing.T, sess *yamux.Session, path string) (int, string) {
	t.Helper()
	c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext:       func(context.Context, string, string) (net.Conn, error) { return sess.Open() },
	}}
	resp, err := c.Get("http://console" + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func platformSecret(url, cred string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: names.PlatformSecret, Namespace: testNamespace},
		Data: map[string][]byte{
			names.PlatformKeyURL:        []byte(url),
			names.PlatformKeyCluster:    []byte("cluster-1"),
			names.PlatformKeyCredential: []byte(cred),
		},
	}
}

func fakeClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

// spy is a console handler recording the Authorization it was given.
type spy struct {
	mu   sync.Mutex
	auth []string
}

func (s *spy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.auth = append(s.auth, r.Header.Get("Authorization"))
	s.mu.Unlock()
	_, _ = io.WriteString(w, "hello from the console")
}

func (s *spy) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.auth...)
}

// testConfig is a Config with short timings and the spy as handler.
func testConfig(r client.Reader, h http.Handler, log *slog.Logger) Config {
	return Config{
		Reader: r, Namespace: testNamespace, Handler: h,
		Token: func() string { return testToken }, Version: "test-version", Log: log,
		Poll: 20 * time.Millisecond, MinBackoff: 10 * time.Millisecond, MaxBackoff: 80 * time.Millisecond,
		KeepAlive: time.Second,
	}
}

// start runs the connector until the test ends, then checks that Start
// returned nil promptly.
func start(t *testing.T, c Config) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(c).Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Error("Start did not return within 2s of cancel")
		}
	})
}

func TestConnectorServesOverTunnel(t *testing.T) {
	f := newPlatform(t)
	s := &spy{}
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), s, discard()))

	sess := f.next(t, 5*time.Second)
	code, body := get(t, sess, "/")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "hello from the console", body)
	require.Equal(t, []string{"Bearer " + testToken}, s.seen())
}

func TestConnectorServesConsoleOverTunnel(t *testing.T) {
	f := newPlatform(t)
	ui := newServer(t)
	var auth string
	ui.Handle("GET /api/spy", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
	}))
	c := testConfig(fakeClient(t, platformSecret(f.srv.URL+"/", "cred-1")), ui.Handler(), discard())
	c.Token = ui.Token
	start(t, c)

	sess := f.next(t, 5*time.Second)
	code, body := get(t, sess, "/api/spy")
	require.Equal(t, http.StatusOK, code, body)
	require.Equal(t, "Bearer "+testToken, auth)
}

func TestConnectorSendsCredentialAndVersion(t *testing.T) {
	f := newPlatform(t)
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard()))

	f.next(t, 5*time.Second)
	d := f.dialed()
	require.Len(t, d, 1)
	require.Equal(t, names.PlatformConnectPath, d[0].path)
	require.Equal(t, "Bearer cred-1", d[0].auth)
	require.Equal(t, "test-version", d[0].version)
	require.Empty(t, d[0].query)
	require.NotContains(t, d[0].path, "cred-1")
}

func TestConnectorNoSecret(t *testing.T) {
	f := newPlatform(t)
	logs := &syncBuffer{}
	cl := fakeClient(t)
	start(t, testConfig(cl, &spy{}, slog.New(slog.NewTextHandler(logs, nil))))

	time.Sleep(100 * time.Millisecond) // five polls
	require.Empty(t, f.dialed())
	require.Equal(t, 1, strings.Count(logs.String(), "no platform configured"), logs.String())

	require.NoError(t, cl.Create(context.Background(), platformSecret(f.srv.URL, "cred-1")))
	f.next(t, 5*time.Second)
}

func TestConnectorInvalidURL(t *testing.T) {
	logs := &syncBuffer{}
	start(t, testConfig(fakeClient(t, platformSecret("ftp://example.com", "cred-1")), &spy{},
		slog.New(slog.NewTextHandler(logs, nil))))

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, strings.Count(logs.String(), "invalid platform url"), logs.String())
	require.NotContains(t, logs.String(), "cred-1")
}

// The Secret's url passes install's checks, or the console does not dial
// it: https (http for a loopback host only), no path, and a host fit for
// the Content-Security-Policy.
func TestConnectorRefusesURLsInstallRefuses(t *testing.T) {
	f := newPlatform(t)
	for _, raw := range []string{
		"http://example.com",
		f.srv.URL + "/sub",
		f.srv.URL + names.PlatformConnectPath,
		"https://app.runnel.stream;frame-ancestors*",
		"https://app'runnel.stream",
		`https://app"runnel.stream`,
		"https://u:p@app.runnel.stream",
		f.srv.URL + "?a=b",
		f.srv.URL + "#f",
	} {
		t.Run(raw, func(t *testing.T) {
			logs := &syncBuffer{}
			c := New(testConfig(fakeClient(t, platformSecret(raw, "cred-1")), &spy{}, slog.New(slog.NewTextHandler(logs, nil))))
			_, err := c.read(context.Background())
			var u *unusable
			require.ErrorAs(t, err, &u)
			require.Contains(t, u.msg, "invalid platform url")
		})
	}

	logs := &syncBuffer{}
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL+"/sub", "cred-1")), &spy{},
		slog.New(slog.NewTextHandler(logs, nil))))
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, f.dialed())
	require.Equal(t, 1, strings.Count(logs.String(), "invalid platform url"), logs.String())
}

// The connect endpoint's redirect is not followed: the credential goes to
// the Secret's platform only.
func TestConnectorDoesNotFollowRedirects(t *testing.T) {
	elsewhere := newPlatform(t)
	f := newPlatform(t)
	f.setRedirect(elsewhere.srv.URL + names.PlatformConnectPath)
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard()))

	require.Eventually(t, func() bool { return len(f.dialed()) >= 2 }, 5*time.Second, 10*time.Millisecond)
	require.Empty(t, elsewhere.dialed())
}

func TestConnectorDialsTLS(t *testing.T) {
	f := newTLSPlatform(t)
	c := testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard())
	c.HTTPClient = f.srv.Client()
	start(t, c)

	sess := f.next(t, 5*time.Second)
	code, body := get(t, sess, "/")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "hello from the console", body)
	require.Equal(t, "Bearer cred-1", f.dialed()[0].auth)
}

// The tunnel's server has the loopback listener's limits.
func TestConnectorTunnelLimits(t *testing.T) {
	f := newPlatform(t)
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard()))
	sess := f.next(t, 5*time.Second)

	c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext:       func(context.Context, string, string) (net.Conn, error) { return sess.Open() },
	}}
	req, err := http.NewRequest(http.MethodGet, "http://console/", nil)
	require.NoError(t, err)
	req.Header.Set("X-Big", strings.Repeat("a", 128<<10))
	resp, err := c.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusRequestHeaderFieldsTooLarge, resp.StatusCode)
}

// A request body larger than a WebSocket message's default read limit
// (32 KiB) reaches the console: yamux sends it in frames up to its stream
// window, each one message. NetConn lifts coder/websocket's read limit;
// this guards that.
func TestConnectorRelaysLargeBody(t *testing.T) {
	f := newPlatform(t)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, strconv.FormatInt(n, 10))
	})
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), h, discard()))
	sess := f.next(t, 5*time.Second)

	// One Write of the whole request, as a platform proxying a body would
	// do: yamux splits it into frames of up to its stream window only.
	// (net/http's client writes a body in small pieces.)
	const size = 300 << 10
	var raw bytes.Buffer
	fmt.Fprintf(&raw, "POST / HTTP/1.1\r\nHost: console\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", size)
	raw.Write(make([]byte, size))
	stream, err := sess.Open()
	require.NoError(t, err)
	defer stream.Close()
	require.NoError(t, stream.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = stream.Write(raw.Bytes())
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(stream), nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(b))
	require.Equal(t, strconv.Itoa(size), string(b))
}

func TestConnectorFollowsSecret(t *testing.T) {
	f := newPlatform(t)
	logs := &syncBuffer{}
	cl := fakeClient(t, platformSecret(f.srv.URL, "cred-1"))
	start(t, testConfig(cl, &spy{}, slog.New(slog.NewTextHandler(logs, nil))))
	ctx := context.Background()

	first := f.next(t, 5*time.Second)
	require.NoError(t, cl.Update(ctx, platformSecret(f.srv.URL, "cred-2")))
	select {
	case <-first.CloseChan():
	case <-time.After(5 * time.Second):
		t.Fatal("old tunnel still open after the credential changed")
	}
	second := f.next(t, 5*time.Second)
	d := f.dialed()
	require.Equal(t, "Bearer cred-2", d[len(d)-1].auth)

	require.NoError(t, cl.Delete(ctx, platformSecret(f.srv.URL, "cred-2")))
	select {
	case <-second.CloseChan():
	case <-time.After(5 * time.Second):
		t.Fatal("tunnel still open after the Secret was deleted")
	}
	time.Sleep(50 * time.Millisecond) // let a racing dial land
	n := len(f.dialed())
	time.Sleep(200 * time.Millisecond)
	require.Len(t, f.dialed(), n, "dialled with no Secret")
	require.NotContains(t, logs.String(), "cred-1")
	require.NotContains(t, logs.String(), "cred-2")
}

func TestConnectorBacksOff(t *testing.T) {
	f := newPlatform(t)
	f.setStatus(http.StatusServiceUnavailable)
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard()))

	time.Sleep(time.Second)
	d := f.dialed()
	require.LessOrEqual(t, len(d), 20)
	require.GreaterOrEqual(t, len(d), 5)
	gap := func(i int) time.Duration { return d[i+1].at.Sub(d[i].at) }
	require.Greater(t, gap(3), 2*gap(0), "intervals do not grow")
	for i := 0; i < len(d)-1; i++ {
		require.Less(t, gap(i), 150*time.Millisecond, "interval %d above MaxBackoff", i)
	}
}

func TestConnectorRefusedCredential(t *testing.T) {
	f := newPlatform(t)
	f.setStatus(http.StatusUnauthorized)
	logs := &syncBuffer{}
	start(t, testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{},
		slog.New(slog.NewTextHandler(logs, nil))))

	time.Sleep(400 * time.Millisecond)
	d := f.dialed()
	require.GreaterOrEqual(t, len(d), 2)
	for i := 0; i < len(d)-1; i++ {
		require.GreaterOrEqual(t, d[i+1].at.Sub(d[i].at), 60*time.Millisecond, "dials not spaced at MaxBackoff")
	}
	require.Equal(t, 1, strings.Count(logs.String(), "credential refused"), logs.String())
	require.Contains(t, logs.String(), `msg="credential refused; run runnel install with a new --platform-token"`)

	// A connection ends the streak; the next refusal is logged again.
	f.setStatus(0)
	sess := f.next(t, 5*time.Second)
	f.setStatus(http.StatusUnauthorized)
	require.NoError(t, sess.Close())
	require.Eventually(t, func() bool { return strings.Count(logs.String(), "credential refused") == 2 },
		5*time.Second, 10*time.Millisecond, logs.String())
	require.NotContains(t, logs.String(), "cred-1")
}

func TestConnectorReconnects(t *testing.T) {
	f := newPlatform(t)
	c := testConfig(fakeClient(t, platformSecret(f.srv.URL, "cred-1")), &spy{}, discard())
	c.MinBackoff, c.MaxBackoff = 200*time.Millisecond, time.Second
	start(t, c)

	sess := f.next(t, 5*time.Second)
	code, _ := get(t, sess, "/")
	require.Equal(t, http.StatusOK, code)

	dropped := time.Now()
	f.drop()
	sess = f.next(t, 5*time.Second)
	require.Less(t, time.Since(dropped), 2*c.MinBackoff)
	code, _ = get(t, sess, "/")
	require.Equal(t, http.StatusOK, code)
}

func TestConnectorLeaderOnly(t *testing.T) {
	require.True(t, New(Config{}).NeedLeaderElection())
}
