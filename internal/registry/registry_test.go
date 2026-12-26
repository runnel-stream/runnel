package registry

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

const goodLabel = `{"name":"echo","version":"1.0.0","category":"transformer"}`

// testRegistry is an in-process registry with a request log and optional
// basic auth and request gate.
type testRegistry struct {
	srv  *httptest.Server
	host string

	mu   sync.Mutex
	log  []string // "METHOD /path"
	gate func(r *http.Request)

	user, pass string // when set, every request needs basic auth
	realm      string // when set, every request needs "Bearer test-token" from this realm
}

func newTestRegistry(t *testing.T) *testRegistry {
	t.Helper()
	tr := &testRegistry{}
	inner := ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0)))
	tr.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.mu.Lock()
		tr.log = append(tr.log, r.Method+" "+r.URL.Path)
		gate, user, pass, realm := tr.gate, tr.user, tr.pass, tr.realm
		tr.mu.Unlock()
		if realm != "" && r.Header.Get("Authorization") != "Bearer test-token" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+realm+`",service="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if user != "" {
			u, p, ok := r.BasicAuth()
			if !ok || u != user || p != pass {
				w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		if gate != nil {
			gate(r)
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(tr.srv.Close)
	tr.host = strings.TrimPrefix(tr.srv.URL, "http://")
	return tr
}

func (tr *testRegistry) ref(repoTag string) string { return tr.host + "/" + repoTag }

// count returns how many logged requests match method ("" for any) and
// contain sub.
func (tr *testRegistry) count(method, sub string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	n := 0
	for _, l := range tr.log {
		if (method == "" || strings.HasPrefix(l, method+" ")) && strings.Contains(l, sub) {
			n++
		}
	}
	return n
}

func image(t *testing.T, entrypoint, cmd []string, label string) v1.Image {
	t.Helper()
	img, err := random.Image(256, 1)
	require.NoError(t, err)
	cfg := v1.Config{Entrypoint: entrypoint, Cmd: cmd}
	if label != "" {
		cfg.Labels = map[string]string{names.DescriptorLabel: label}
	}
	img, err = mutate.Config(img, cfg)
	require.NoError(t, err)
	return img
}

func push(t *testing.T, tr *testRegistry, ref string, img v1.Image) v1.Hash {
	t.Helper()
	r, err := name.ParseReference(ref, name.Insecure)
	require.NoError(t, err)
	opts := []remote.Option{}
	if tr.user != "" {
		opts = append(opts, remote.WithAuth(&authn.Basic{Username: tr.user, Password: tr.pass}))
	}
	require.NoError(t, remote.Write(r, img, opts...))
	d, err := img.Digest()
	require.NoError(t, err)
	return d
}

func configDigest(t *testing.T, img v1.Image) string {
	t.Helper()
	m, err := img.Manifest()
	require.NoError(t, err)
	return m.Config.Digest.String()
}

// newResolver returns a resolver for the loopback test registries, with
// fast retries.
func newResolver(o Options) *resolver {
	o.Insecure = true
	o.AllowLoopback = true
	r := New(o).(*resolver)
	r.backoff = &remote.Backoff{Duration: time.Millisecond, Factor: 1, Steps: 2}
	return r
}

func TestResolveTag(t *testing.T) {
	tr := newTestRegistry(t)
	img := image(t, []string{"/bin/echo"}, []string{"hello"}, goodLabel)
	d := push(t, tr, tr.ref("app/echo:v1"), img)

	info, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/echo:v1"), nil)
	require.NoError(t, err)
	require.Equal(t, tr.ref("app/echo")+"@"+d.String(), info.Pinned)
	require.Equal(t, []string{"/bin/echo"}, info.Entrypoint)
	require.Equal(t, []string{"hello"}, info.Cmd)
	want, err := pipeline.ParseDescriptor(goodLabel)
	require.NoError(t, err)
	require.Equal(t, want, info.Descriptor)
}

func TestResolveDigest(t *testing.T) {
	tr := newTestRegistry(t)
	img := image(t, []string{"/ep"}, nil, "")
	d := push(t, tr, tr.ref("app/x:v1"), img)

	ref := tr.ref("app/x") + "@" + d.String()
	info, err := newResolver(Options{}).Resolve(context.Background(), ref, nil)
	require.NoError(t, err)
	require.Equal(t, ref, info.Pinned)
	require.Equal(t, []string{"/ep"}, info.Entrypoint)
}

func TestNoLabel(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/plain:v1"), image(t, []string{"/ep"}, nil, ""))

	info, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/plain:v1"), nil)
	require.NoError(t, err)
	require.Nil(t, info.Descriptor)
}

func TestCachedByDigest(t *testing.T) {
	tr := newTestRegistry(t)
	img := image(t, []string{"/ep"}, nil, goodLabel)
	push(t, tr, tr.ref("app/c:a"), img)
	push(t, tr, tr.ref("app/c:b"), img)
	cfg := configDigest(t, img)
	before := tr.count(http.MethodGet, "/blobs/"+cfg)

	r := newResolver(Options{})
	for _, ref := range []string{"app/c:a", "app/c:b", "app/c:a"} {
		info, err := r.Resolve(context.Background(), tr.ref(ref), nil)
		require.NoError(t, err)
		require.Equal(t, []string{"/ep"}, info.Entrypoint)
	}
	require.Equal(t, 1, tr.count(http.MethodGet, "/blobs/"+cfg)-before)
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestTagTTL(t *testing.T) {
	tr := newTestRegistry(t)
	first := image(t, []string{"/first"}, nil, "")
	second := image(t, []string{"/second"}, nil, "")
	d1 := push(t, tr, tr.ref("app/t:latest"), first)

	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	r := newResolver(Options{TagTTL: time.Minute})
	r.now = clock.Now

	info, err := r.Resolve(context.Background(), tr.ref("app/t:latest"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"/first"}, info.Entrypoint)

	d2 := push(t, tr, tr.ref("app/t:latest"), second)
	clock.Add(59 * time.Second)
	info, err = r.Resolve(context.Background(), tr.ref("app/t:latest"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"/first"}, info.Entrypoint)
	require.Contains(t, info.Pinned, d1.String())

	clock.Add(2 * time.Second)
	info, err = r.Resolve(context.Background(), tr.ref("app/t:latest"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"/second"}, info.Entrypoint)
	require.Contains(t, info.Pinned, d2.String())
}

func TestNotFound(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/exists:v1"), image(t, nil, nil, ""))
	r := newResolver(Options{})

	for _, ref := range []string{
		tr.ref("app/exists:nope"),
		tr.ref("app/missing:v1"),
		tr.ref("app/exists@sha256:" + strings.Repeat("0", 64)),
	} {
		_, err := r.Resolve(context.Background(), ref, nil)
		require.ErrorIs(t, err, ErrNotFound, ref)
	}
}

func TestInvalidReference(t *testing.T) {
	_, err := newResolver(Options{}).Resolve(context.Background(), "UPPER/Case::bad", nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "invalid")
}

func dockerConfig(host, user, pass string) []byte {
	auth := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
	b, _ := json.Marshal(map[string]any{"auths": map[string]any{host: map[string]string{"auth": auth}}})
	return b
}

func TestUnauthorized(t *testing.T) {
	tr := newTestRegistry(t)
	tr.user, tr.pass = "alice", "s3cret"
	push(t, tr, tr.ref("app/private:v1"), image(t, []string{"/ep"}, nil, ""))

	_, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/private:v1"), nil)
	require.ErrorIs(t, err, ErrUnauthorized)

	_, err = newResolver(Options{}).Resolve(context.Background(), tr.ref("app/private:v1"),
		[][]byte{dockerConfig(tr.host, "alice", "wrong")})
	require.ErrorIs(t, err, ErrUnauthorized)

	secrets := [][]byte{
		dockerConfig("other.example.com", "bob", "x"),
		dockerConfig("http://"+tr.host+"/v1/", "alice", "s3cret"),
	}
	info, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/private:v1"), secrets)
	require.NoError(t, err)
	require.Equal(t, []string{"/ep"}, info.Entrypoint)
}

func TestBadPullSecret(t *testing.T) {
	_, err := newResolver(Options{}).Resolve(context.Background(), "example.com/a:b", [][]byte{[]byte("{not json")})
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestBadLabel(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/bad:v1"), image(t, nil, nil, `{"name":"x","category":"sorcerer"}`))

	_, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/bad:v1"), nil)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound) // permanent
	require.Contains(t, err.Error(), tr.ref("app/bad:v1"))
	require.Contains(t, err.Error(), "sorcerer")
}

func TestIndexPlatform(t *testing.T) {
	tr := newTestRegistry(t)
	amd := image(t, []string{"/amd"}, nil, "")
	arm := image(t, []string{"/arm"}, nil, "")
	idx := mutate.AppendManifests(empty.Index,
		mutate.IndexAddendum{Add: amd, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: "amd64"}}},
		mutate.IndexAddendum{Add: arm, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: "arm64", Variant: "v8"}}},
	)
	r, err := name.ParseReference(tr.ref("app/multi:v1"), name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.WriteIndex(r, idx))
	idxDigest, err := idx.Digest()
	require.NoError(t, err)

	for _, tc := range []struct{ platform, want string }{
		{"linux/arm64", "/arm"},
		{"linux/amd64", "/amd"},
		{"windows/amd64", "/amd"}, // none matches: first manifest
	} {
		info, err := newResolver(Options{Platform: tc.platform}).Resolve(context.Background(), tr.ref("app/multi:v1"), nil)
		require.NoError(t, err, tc.platform)
		require.Equal(t, []string{tc.want}, info.Entrypoint, tc.platform)
		require.Equal(t, tr.ref("app/multi")+"@"+idxDigest.String(), info.Pinned)
	}
}

func TestMaxEntries(t *testing.T) {
	tr := newTestRegistry(t)
	imgs := make([]v1.Image, 3)
	for i := range imgs {
		imgs[i] = image(t, []string{fmt.Sprintf("/ep%d", i)}, nil, "")
		push(t, tr, tr.ref(fmt.Sprintf("app/m:%d", i)), imgs[i])
	}
	r := newResolver(Options{MaxEntries: 2})
	resolve := func(i int) {
		_, err := r.Resolve(context.Background(), tr.ref(fmt.Sprintf("app/m:%d", i)), nil)
		require.NoError(t, err)
	}
	cfgGets := func(i int) int { return tr.count(http.MethodGet, "/blobs/"+configDigest(t, imgs[i])) }

	resolve(0)
	resolve(1)
	resolve(0) // 0 is now most recently used
	resolve(2) // evicts 1
	require.Equal(t, 1, cfgGets(0))
	resolve(0)
	require.Equal(t, 1, cfgGets(0))
	resolve(1)
	require.Equal(t, 2, cfgGets(1))
	require.LessOrEqual(t, r.tags.len(), 2)
	require.LessOrEqual(t, r.digests.len(), 2)
}

func TestSingleFlight(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/sf:v1"), image(t, []string{"/ep"}, nil, ""))

	arrived := make(chan struct{}, 100)
	release := make(chan struct{})
	tr.mu.Lock()
	tr.gate = func(r *http.Request) {
		if strings.Contains(r.URL.Path, "/manifests/") {
			arrived <- struct{}{}
			<-release
		}
	}
	tr.mu.Unlock()
	before := tr.count(http.MethodGet, "/manifests/")

	r := newResolver(Options{})
	const n = 10
	var wg sync.WaitGroup
	results := make([]*pipeline.ImageInfo, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = r.Resolve(context.Background(), tr.ref("app/sf:v1"), nil)
		}()
	}
	<-arrived
	time.Sleep(100 * time.Millisecond) // let the others join
	close(release)
	wg.Wait()

	for i := range n {
		require.NoError(t, errs[i])
		require.Equal(t, results[0], results[i])
	}
	require.Equal(t, 1, tr.count(http.MethodGet, "/manifests/")-before)
}

func TestSingleFlightCallerCancel(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/cc:v1"), image(t, []string{"/ep"}, nil, ""))

	arrived := make(chan struct{}, 100)
	release := make(chan struct{})
	tr.mu.Lock()
	tr.gate = func(r *http.Request) {
		if strings.Contains(r.URL.Path, "/manifests/") {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
	}
	tr.mu.Unlock()

	r := newResolver(Options{})
	leaderCtx, cancel := context.WithCancel(context.Background())
	leaderErr := make(chan error, 1)
	go func() {
		_, err := r.Resolve(leaderCtx, tr.ref("app/cc:v1"), nil)
		leaderErr <- err
	}()
	<-arrived

	follower := make(chan error, 1)
	go func() {
		_, err := r.Resolve(context.Background(), tr.ref("app/cc:v1"), nil)
		follower <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	require.ErrorIs(t, <-leaderErr, context.Canceled)

	// The follower's own context is live: it must not inherit the
	// leader's cancellation.
	close(release)
	select {
	case err := <-follower:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("follower did not return")
	}
}

// --- Fix round 1 ---

func TestCredentialIsolation(t *testing.T) {
	tr := newTestRegistry(t)
	tr.user, tr.pass = "alice", "s3cret"
	img := image(t, []string{"/ep"}, nil, goodLabel)
	d := push(t, tr, tr.ref("app/private:v1"), img)
	tagRef := tr.ref("app/private:v1")
	digestRef := tr.ref("app/private") + "@" + d.String()

	r := newResolver(Options{})
	good := [][]byte{dockerConfig(tr.host, "alice", "s3cret")}
	_, err := r.Resolve(context.Background(), tagRef, good)
	require.NoError(t, err)
	_, err = r.Resolve(context.Background(), digestRef, good)
	require.NoError(t, err)

	_, err = r.Resolve(context.Background(), tagRef, nil)
	require.ErrorIs(t, err, ErrUnauthorized)
	_, err = r.Resolve(context.Background(), tagRef, [][]byte{dockerConfig(tr.host, "alice", "wrong")})
	require.ErrorIs(t, err, ErrUnauthorized)
	_, err = r.Resolve(context.Background(), digestRef, nil)
	require.ErrorIs(t, err, ErrUnauthorized)

	// The same credentials still hit the cache.
	cfg := configDigest(t, img)
	before := tr.count(http.MethodGet, "/blobs/"+cfg)
	_, err = r.Resolve(context.Background(), digestRef, good)
	require.NoError(t, err)
	require.Equal(t, before, tr.count(http.MethodGet, "/blobs/"+cfg))
}

func TestAnonymousShared(t *testing.T) {
	tr := newTestRegistry(t)
	img := image(t, []string{"/ep"}, nil, "")
	push(t, tr, tr.ref("app/public:v1"), img)
	cfg := configDigest(t, img)
	before := tr.count(http.MethodGet, "/blobs/"+cfg)

	r := newResolver(Options{})
	_, err := r.Resolve(context.Background(), tr.ref("app/public:v1"), nil)
	require.NoError(t, err)
	// A secret for another registry still means anonymous here.
	_, err = r.Resolve(context.Background(), tr.ref("app/public:v1"),
		[][]byte{dockerConfig("other.example.com", "bob", "x")})
	require.NoError(t, err)
	require.Equal(t, 1, tr.count(http.MethodGet, "/blobs/"+cfg)-before)
}

func TestCheckAddr(t *testing.T) {
	for _, tc := range []struct {
		addr          string
		refused       bool
		loopbackAllow bool // refused unless AllowLoopback
	}{
		{addr: "127.0.0.1", loopbackAllow: true},
		{addr: "127.8.9.10", loopbackAllow: true},
		{addr: "::1", loopbackAllow: true},
		{addr: "::ffff:127.0.0.1", loopbackAllow: true},
		{addr: "169.254.169.254", refused: true},
		{addr: "::ffff:169.254.169.254", refused: true},
		{addr: "64:ff9b::a9fe:a9fe", refused: true}, // NAT64 of 169.254.169.254
		{addr: "fe80::1", refused: true},
		{addr: "0.0.0.0", refused: true},
		{addr: "0.1.2.3", refused: true},
		{addr: "::", refused: true},
		{addr: "224.0.0.1", refused: true},
		{addr: "ff02::1", refused: true},
		{addr: "fd00:ec2::254", refused: true},   // AWS IPv6 metadata
		{addr: "100.100.100.200", refused: true}, // Alibaba Cloud metadata
		{addr: "fd20:ce::254", refused: true},    // GCP IPv6 metadata
		{addr: "168.63.129.16", refused: true},   // Azure wire server
		{addr: "::ffff:168.63.129.16", refused: true},
		{addr: "2002:a83f:8110::1", refused: true}, // 6to4 of 168.63.129.16
		{addr: "fd20:ce::253"},
		{addr: "168.63.129.17"},
		{addr: "64:ff9b::7f00:1", loopbackAllow: true},
		{addr: "64:ff9b:1::a9fe:a9fe", refused: true}, // NAT64 local-use
		{addr: "64:ff9b:1::7f00:1", loopbackAllow: true},
		{addr: "64:ff9b:1::a00:1"},
		{addr: "::169.254.169.254", refused: true}, // IPv4-compatible
		{addr: "::127.0.0.1", loopbackAllow: true},
		{addr: "::10.0.0.1"},
		{addr: "2002:a9fe:a9fe::1", refused: true}, // 6to4
		{addr: "2002:7f00:1::1", loopbackAllow: true},
		{addr: "2002:a00:1::1"},
		{addr: "100.100.100.201"},
		{addr: "fd00:ec2::253"},
		{addr: "10.0.0.1"},
		{addr: "172.16.0.1"},
		{addr: "192.168.1.1"},
		{addr: "fd00::1"},
		{addr: "8.8.8.8"},
		{addr: "2001:4860:4860::8888"},
	} {
		ip := netip.MustParseAddr(tc.addr)
		variants := []netip.Addr{ip}
		if ip.Is6() {
			// A zone must not change the verdict.
			variants = append(variants, ip.WithZone("eth0"), ip.WithZone("lo0"))
		}
		for _, v := range variants {
			strict := checkAddr(v, false)
			lax := checkAddr(v, true)
			switch {
			case tc.refused:
				assert.Error(t, strict, v.String())
				assert.Error(t, lax, v.String())
				if strict != nil {
					assert.Contains(t, strict.Error(), "not allowed", v.String())
				}
			case tc.loopbackAllow:
				assert.Error(t, strict, v.String())
				assert.NoError(t, lax, v.String())
			default:
				assert.NoError(t, strict, v.String())
				assert.NoError(t, lax, v.String())
			}
		}
	}
}

func TestLoopbackRefused(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/x:v1"), image(t, nil, nil, ""))
	_, port, err := net.SplitHostPort(tr.host)
	require.NoError(t, err)
	before := tr.count("", "")

	r := New(Options{Insecure: true}).(*resolver)
	for _, ref := range []string{tr.ref("app/x:v1"), "localhost:" + port + "/app/x:v1"} {
		_, err := r.Resolve(context.Background(), ref, nil)
		require.ErrorIs(t, err, ErrNotFound, ref)
		require.Contains(t, err.Error(), "not allowed", ref)
	}
	require.Equal(t, before, tr.count("", ""), "no request may reach the server")
}

func TestMetadataAddressRefused(t *testing.T) {
	r := newResolver(Options{}) // even with AllowLoopback
	_, err := r.Resolve(context.Background(), "169.254.169.254/app/x:v1", nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "not allowed")
}

// tokenServer issues "test-token" and counts requests.
func tokenServer(t *testing.T) (*httptest.Server, *int32) {
	t.Helper()
	var n int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&n, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"token":"test-token"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

func TestTokenRealmUsesGuardedTransport(t *testing.T) {
	tokens, tokenRequests := tokenServer(t)
	_, tokenPort, err := net.SplitHostPort(strings.TrimPrefix(tokens.URL, "http://"))
	require.NoError(t, err)

	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/tok:v1"), image(t, []string{"/ep"}, nil, ""))
	// "localhost", not the registry's "127.0.0.1": a realm on another host.
	tr.mu.Lock()
	tr.realm = "http://localhost:" + tokenPort + "/token"
	tr.mu.Unlock()

	// The guard sees the token server's address: the realm fetch goes
	// through the guarded transport.
	var mu sync.Mutex
	var dialed []netip.AddrPort
	r := newResolver(Options{})
	r.dialHook = func(a netip.AddrPort) error {
		mu.Lock()
		defer mu.Unlock()
		dialed = append(dialed, a)
		return nil
	}
	info, err := r.Resolve(context.Background(), tr.ref("app/tok:v1"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"/ep"}, info.Entrypoint)
	require.Positive(t, atomic.LoadInt32(tokenRequests))
	mu.Lock()
	sawToken := false
	for _, a := range dialed {
		if strconv.Itoa(int(a.Port())) == tokenPort {
			sawToken = true
		}
	}
	mu.Unlock()
	require.True(t, sawToken, "dialled %v", dialed)

	// When the guard refuses the token server, no request reaches it.
	atomic.StoreInt32(tokenRequests, 0)
	r = newResolver(Options{})
	r.dialHook = func(a netip.AddrPort) error {
		if strconv.Itoa(int(a.Port())) == tokenPort {
			return &addrRefusedError{addr: a.Addr()}
		}
		return nil
	}
	_, err = r.Resolve(context.Background(), tr.ref("app/tok:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "not allowed")
	require.Zero(t, atomic.LoadInt32(tokenRequests))
}

func TestHostAllowed(t *testing.T) {
	for _, tc := range []struct {
		host  string
		allow []string
		want  bool
	}{
		{"example.com", nil, true},
		{"example.com", []string{"example.com"}, true},
		{"EXAMPLE.com:5000", []string{"example.COM"}, true},
		{"reg.corp.example", []string{".corp.example"}, true},
		{"a.reg.corp.example:443", []string{".corp.example"}, true},
		{"corp.example", []string{".corp.example"}, false},
		{"evilcorp.example", []string{".corp.example"}, false},
		{"example.com.evil.io", []string{"example.com"}, false},
		{"other.io", []string{"example.com", ".corp.example"}, false},
		{"[::1]:5000", []string{"::1"}, true},
	} {
		require.Equal(t, tc.want, HostAllowed(tc.host, tc.allow), "%s %v", tc.host, tc.allow)
	}
}

func TestAllowHosts(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/x:v1"), image(t, []string{"/ep"}, nil, ""))
	before := tr.count("", "")

	_, err := newResolver(Options{AllowHosts: []string{"example.com", ".corp.example"}}).
		Resolve(context.Background(), tr.ref("app/x:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "not allowed")
	require.Equal(t, before, tr.count("", ""), "no request may reach the server")

	info, err := newResolver(Options{AllowHosts: []string{"example.com", "127.0.0.1"}}).
		Resolve(context.Background(), tr.ref("app/x:v1"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"/ep"}, info.Entrypoint)
}

const marker = "SECRET-MARKER"

func TestErrorsSanitised(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		is     error
	}{
		{http.StatusNotFound, `{"errors":[{"code":"MANIFEST_UNKNOWN","message":"` + marker + `","detail":"` + marker + `"}]}`, ErrNotFound},
		{http.StatusNotFound, marker, ErrNotFound},
		{http.StatusForbidden, `{"errors":[{"code":"DENIED","message":"` + marker + `"}]}`, ErrUnauthorized},
		{http.StatusBadRequest, `{"errors":[{"code":"` + marker + `","message":"` + marker + `"}]}`, nil},
		{http.StatusServiceUnavailable, marker, nil},
		{http.StatusTeapot, marker, nil},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Leak", marker)
			w.Header().Set("Location", "http://"+marker+"/")
			if r.URL.Path == "/v2/" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		ref := strings.TrimPrefix(srv.URL, "http://") + "/app/x:v1"
		_, err := newResolver(Options{}).Resolve(context.Background(), ref, nil)
		srv.Close()
		require.Error(t, err, tc.status)
		require.NotContains(t, err.Error(), marker, tc.status)
		require.Contains(t, err.Error(), strconv.Itoa(tc.status))
		if tc.is != nil {
			require.ErrorIs(t, err, tc.is, tc.status)
		} else {
			require.False(t, errors.Is(err, ErrNotFound) || errors.Is(err, ErrUnauthorized), tc.status)
		}
	}
}

func TestResultIsCopy(t *testing.T) {
	tr := newTestRegistry(t)
	label := `{"name":"echo","version":"1","category":"transformer","input":{"mediaType":"text/plain"},` +
		`"outputs":["out"],"configSchema":{"type":"object"},` +
		`"needs":[{"kind":"gcp","scopes":["s"]},{"kind":"aws","permissions":{"actions":["a"],"resources":["r"]}}]}`
	push(t, tr, tr.ref("app/copy:v1"), image(t, []string{"/ep"}, []string{"arg"}, label))
	r := newResolver(Options{})

	first, err := r.Resolve(context.Background(), tr.ref("app/copy:v1"), nil)
	require.NoError(t, err)
	first.Pinned = "x"
	first.Entrypoint[0] = "x"
	first.Cmd[0] = "x"
	first.Descriptor.Name = "x"
	first.Descriptor.Input.MediaType = "x"
	first.Descriptor.Outputs[0].Name = "x"
	first.Descriptor.ConfigSchema[0] = 'x'
	first.Descriptor.Needs[0].Scopes[0] = "x"
	first.Descriptor.Needs[1].Permissions.Actions[0] = "x"

	again, err := r.Resolve(context.Background(), tr.ref("app/copy:v1"), nil)
	require.NoError(t, err)
	require.Contains(t, again.Pinned, "@sha256:")
	require.Equal(t, []string{"/ep"}, again.Entrypoint)
	require.Equal(t, []string{"arg"}, again.Cmd)
	require.Equal(t, "echo", again.Descriptor.Name)
	require.Equal(t, "text/plain", again.Descriptor.Input.MediaType)
	require.Equal(t, "out", again.Descriptor.Outputs[0].Name)
	require.JSONEq(t, `{"type":"object"}`, string(again.Descriptor.ConfigSchema))
	require.Equal(t, "s", again.Descriptor.Needs[0].Scopes[0])
	require.Equal(t, "a", again.Descriptor.Needs[1].Permissions.Actions[0])
}

func TestTransientErrors(t *testing.T) {
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unavailable.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	closedHost := strings.TrimPrefix(closed.URL, "http://")
	closed.Close()

	for _, ref := range []string{
		strings.TrimPrefix(unavailable.URL, "http://") + "/app/x:v1",
		closedHost + "/app/x:v1",
	} {
		_, err := newResolver(Options{}).Resolve(context.Background(), ref, nil)
		require.Error(t, err, ref)
		require.NotErrorIs(t, err, ErrNotFound, ref)
		require.NotErrorIs(t, err, ErrUnauthorized, ref)
	}
}

func TestNestedIndex(t *testing.T) {
	tr := newTestRegistry(t)
	inner := mutate.AppendManifests(empty.Index, mutate.IndexAddendum{Add: image(t, []string{"/ep"}, nil, "")})
	outer := mutate.AppendManifests(empty.Index, mutate.IndexAddendum{Add: inner})
	r, err := name.ParseReference(tr.ref("app/nested:v1"), name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.WriteIndex(r, outer))

	_, err = newResolver(Options{}).Resolve(context.Background(), tr.ref("app/nested:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "nested")
}

func TestRealmLiteralRefused(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/realm:v1"), image(t, nil, nil, ""))
	tr.mu.Lock()
	tr.realm = "http://169.254.169.254/token"
	tr.mu.Unlock()

	_, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/realm:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "not allowed")
	require.NotContains(t, err.Error(), "169.254.169.254")
	require.NotContains(t, err.Error(), "www-authenticate")
}

// redirectServer is a registry stand-in that redirects every manifest
// request to location.
func redirectServer(t *testing.T, location string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, location, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// The library refuses redirects to private and link-local literals itself;
// that refusal is permanent too.
func TestRedirectToPrivateLiteralRefused(t *testing.T) {
	host := redirectServer(t, "http://[fd00:ec2::254%25lo0]/latest/meta-data")
	_, err := newResolver(Options{}).Resolve(context.Background(), host+"/app/x:v1", nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "redirect target address is not allowed")
	require.NotContains(t, err.Error(), "meta-data")
	require.NotContains(t, err.Error(), "fd00")
}

// A zoned 6to4 literal is not one the library recognises; the dial guard
// refuses it.
func TestRedirectToZonedLiteralRefused(t *testing.T) {
	host := redirectServer(t, "http://[2002:a9fe:a9fe::1%25lo0]/latest/meta-data")
	_, err := newResolver(Options{}).Resolve(context.Background(), host+"/app/x:v1", nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "address 2002:a9fe:a9fe::1%lo0 is not allowed")
	require.NotContains(t, err.Error(), "meta-data")
}

func TestTokenRedirectRefused(t *testing.T) {
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/token", http.StatusFound)
	}))
	defer tokens.Close()
	_, tokenPort, err := net.SplitHostPort(strings.TrimPrefix(tokens.URL, "http://"))
	require.NoError(t, err)

	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/tr:v1"), image(t, nil, nil, ""))
	tr.mu.Lock()
	tr.realm = "http://localhost:" + tokenPort + "/token"
	tr.mu.Unlock()

	_, err = newResolver(Options{}).Resolve(context.Background(), tr.ref("app/tr:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "not allowed")
	require.NotContains(t, err.Error(), "169.254.169.254")
	require.NotContains(t, err.Error(), "refusing")
}

func TestRealmSchemeRefused(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("app/scheme:v1"), image(t, nil, nil, ""))
	tr.mu.Lock()
	tr.realm = "ftp://example.com/token"
	tr.mu.Unlock()

	_, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/scheme:v1"), nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Contains(t, err.Error(), "token realm scheme is not allowed")
	require.NotContains(t, err.Error(), "ftp")
}

// TestClassifyTimeoutBeforeText: the operator's own timeout, and a typed
// registry error, are judged by type before any library text is matched;
// a matched phrase inside a URL or a response body never turns them into a
// permanent refusal. Texts match only as the prefix of an error in the
// chain.
func TestClassifyTimeoutBeforeText(t *testing.T) {
	for _, phrase := range []string{realmRejected, realmRedirectRejected, redirectRejected} {
		for name, err := range map[string]error{
			"deadline in URL": &url.Error{Op: "Get", URL: "http://reg.example/" + phrase, Err: context.DeadlineExceeded},
			"cancel in URL":   fmt.Errorf("Get %q: %w", "http://reg.example/"+phrase, context.Canceled),
			"body":            &transport.Error{StatusCode: http.StatusServiceUnavailable, Errors: []transport.Diagnostic{{Code: transport.UnavailableErrorCode, Message: phrase + " x"}}},
			"not a prefix":    fmt.Errorf("something about %s here", phrase),
		} {
			got := classify("reg.example/a:b", "reg.example", err)
			require.NotErrorIs(t, got, ErrNotFound, "%s %q", name, phrase)
			require.NotErrorIs(t, got, ErrUnauthorized, "%s %q", name, phrase)
		}
	}
	// The library's own refusals, as the prefix of an error in the chain,
	// stay permanent.
	for _, err := range []error{
		fmt.Errorf("ping: %w", fmt.Errorf("invalid realm in www-authenticate: %w", errors.New(`realm scheme "ftp" not allowed`))),
		&url.Error{Op: "Get", URL: "http://reg.example/x", Err: errors.New(`SSRF protection: redirect from "a" to private/link-local host "10.0.0.1" denied`)},
		&url.Error{Op: "Get", URL: "http://reg.example/x", Err: fmt.Errorf(`refusing token-server redirect to "http://10.0.0.1": %w`, errors.New("x"))},
	} {
		require.ErrorIs(t, classify("reg.example/a:b", "reg.example", err), ErrNotFound, "%v", err)
	}
	require.Contains(t, classify("r/a:b", "r", fmt.Errorf("invalid realm in www-authenticate: %w", errors.New(`realm scheme "ftp" not allowed`))).Error(),
		"token realm scheme is not allowed")
}

// TestRegistryThatNeverAnswers: a registry that accepts the request and
// never answers is given up on after the response-header timeout, as a
// transient error.
func TestRegistryThatNeverAnswers(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	r := newResolver(Options{})
	r.headerTimeout = 200 * time.Millisecond
	r.transport = r.schemeGuard(r.guardedTransport())
	start := time.Now()
	_, err := r.Resolve(context.Background(), strings.TrimPrefix(srv.URL, "http://")+"/app/x:v1", nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNotFound)
	require.NotErrorIs(t, err, ErrUnauthorized)
	require.Less(t, time.Since(start), 10*time.Second)

	// The production transport has the timeouts set.
	tr := New(Options{}).(*resolver).transport.(*schemeGuard).next.(*http.Transport)
	require.Equal(t, 15*time.Second, tr.ResponseHeaderTimeout)
	require.Positive(t, tr.IdleConnTimeout)
	require.Positive(t, tr.ExpectContinueTimeout)
}
