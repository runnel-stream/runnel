package install

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

func TestValidatePlatformFlags(t *testing.T) {
	accepted := map[string]func(*Options){
		"https and token": func(o *Options) { o.PlatformURL, o.PlatformToken = "https://app.runnel.stream", "t-1" },
		"trailing slash":  func(o *Options) { o.PlatformURL, o.PlatformToken = "https://app.runnel.stream/", "t-1" },
		"loopback http":   func(o *Options) { o.PlatformURL, o.PlatformToken = "http://127.0.0.1:9", "t-1" },
		"localhost http":  func(o *Options) { o.PlatformURL, o.PlatformToken = "http://localhost:9", "t-1" },
		"ipv6 loopback":   func(o *Options) { o.PlatformURL, o.PlatformToken = "http://[::1]:9", "t-1" },
		"disconnect":      func(o *Options) { o.PlatformDisconnect = true },
		"none":            func(o *Options) {},
	}
	for name, set := range accepted {
		t.Run("accepts "+name, func(t *testing.T) {
			o := baseOptions()
			set(&o)
			require.NoError(t, o.Validate())
		})
	}
	refused := map[string]struct {
		set func(*Options)
		msg string
	}{
		"url alone":          {func(o *Options) { o.PlatformURL = "https://x" }, "--platform and --platform-token go together"},
		"token alone":        {func(o *Options) { o.PlatformToken = "t-1" }, "--platform and --platform-token go together"},
		"plain http":         {func(o *Options) { o.PlatformURL, o.PlatformToken = "http://example.com", "t-1" }, "--platform must be an https:// URL"},
		"other scheme":       {func(o *Options) { o.PlatformURL, o.PlatformToken = "ftp://x", "t-1" }, "--platform must be an https:// URL"},
		"path":               {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://x/y", "t-1" }, "--platform must not have a path"},
		"query":              {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://x?a=b", "t-1" }, "--platform must not have a query"},
		"fragment":           {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://x#f", "t-1" }, "--platform must not have a query"},
		"user info":          {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://u:p@x", "t-1" }, "--platform must not have user info"},
		"no host":            {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://", "t-1" }, "--platform must be an https:// URL"},
		"token with space":   {func(o *Options) { o.PlatformURL, o.PlatformToken = "https://x", "t 1" }, "--platform-token is not a token"},
		"disconnect and url": {func(o *Options) { o.PlatformDisconnect, o.PlatformURL = true, "https://x" }, "--platform-disconnect goes without --platform and --platform-token"},
		"disconnect and token": {func(o *Options) { o.PlatformDisconnect, o.PlatformToken = true, "t-1" },
			"--platform-disconnect goes without --platform and --platform-token"},
	}
	for name, c := range refused {
		t.Run("refuses "+name, func(t *testing.T) {
			o := baseOptions()
			c.set(&o)
			err := o.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), c.msg)
			require.NotContains(t, err.Error(), "p@", "user info is not echoed")
		})
	}
}

func TestValidClusterSlug(t *testing.T) {
	for _, s := range []string{"cluster-1", "a", "a1", strings.Repeat("a", 63)} {
		require.True(t, validCluster(s), s)
	}
	for _, s := range []string{"", "Cluster", "-a", "a-", "a b", "a_b", "a.b", strings.Repeat("a", 64), "a\n"} {
		require.False(t, validCluster(s), s)
	}
}

// fakePlatform answers enrolments with the next of answers (status, body)
// and records the requests.
type fakePlatform struct {
	*httptest.Server
	mu      sync.Mutex
	answers []fakeAnswer
	seen    []*http.Request
	bodies  []string
}

type fakeAnswer struct {
	status   int
	body     string
	location string // a Location header, when set
}

func newFakePlatform(t *testing.T, answers ...fakeAnswer) *fakePlatform {
	f := &fakePlatform{answers: answers}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.seen = append(f.seen, r.Clone(context.Background()))
		f.bodies = append(f.bodies, string(b))
		if r.Method != http.MethodPost || r.URL.Path != names.PlatformEnrolPath {
			http.NotFound(w, r)
			return
		}
		a := fakeAnswer{status: http.StatusUnauthorized, body: "no more answers"}
		if len(f.answers) > 0 {
			a, f.answers = f.answers[0], f.answers[1:]
		}
		if a.location != "" {
			w.Header().Set("Location", a.location)
		}
		w.WriteHeader(a.status)
		_, _ = io.WriteString(w, a.body)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fakePlatform) requests() []*http.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen
}

func enrolled(cluster, credential string) fakeAnswer {
	b, _ := json.Marshal(map[string]string{"cluster": cluster, "credential": credential})
	return fakeAnswer{status: http.StatusOK, body: string(b)}
}

func platformSecret(t *testing.T, c client.Client) (*corev1.Secret, bool) {
	t.Helper()
	var s corev1.Secret
	err := c.Get(context.Background(), types.NamespacedName{Namespace: names.SystemNamespace, Name: names.PlatformSecret}, &s)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	require.NoError(t, err)
	return &s, true
}

func withPlatform(f *fakePlatform, token string) Options {
	opt := baseOptions()
	opt.PlatformURL, opt.PlatformToken = f.URL, token
	opt.HTTPClient = f.Client()
	return opt
}

func TestInstallEnrols(t *testing.T) {
	cfg, c := envtest.Start(t)
	f := newFakePlatform(t, enrolled(" cluster-1\n", " c-1 "))
	out := install(t, cfg, withPlatform(f, "t-1"))

	s, ok := platformSecret(t, c)
	require.True(t, ok)
	require.Equal(t, map[string][]byte{
		names.PlatformKeyURL:        []byte(f.URL),
		names.PlatformKeyCluster:    []byte("cluster-1"),
		names.PlatformKeyCredential: []byte("c-1"),
	}, s.Data)
	require.Equal(t, names.Product, s.Labels[partOfLabel])
	require.Equal(t, corev1.SecretTypeOpaque, s.Type)

	reqs := f.requests()
	require.Len(t, reqs, 1)
	require.Equal(t, "Bearer t-1", reqs[0].Header.Get("Authorization"))
	require.Equal(t, "v0.2.0", reqs[0].Header.Get(names.HeaderConsoleVersion))
	require.Equal(t, "{}", f.bodies[0])
	require.Empty(t, reqs[0].URL.RawQuery)

	require.Contains(t, out, "connected to platform "+f.URL+" as cluster cluster-1")
	require.NotContains(t, out, "t-1")
	require.NotContains(t, out, "c-1")
}

// The flags reach the enrolment through the command, with its own client.
func TestCommandPlatformFlags(t *testing.T) {
	cfg, c := envtest.Start(t)
	kc := envtest.WriteKubeconfig(t, cfg)
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"))
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0",
		"--platform", f.URL + "/", "--platform-token", "t-1"},
		strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	s, ok := platformSecret(t, c)
	require.True(t, ok)
	require.Equal(t, f.URL, string(s.Data[names.PlatformKeyURL]), "the trailing slash is dropped")
	require.Contains(t, stdout.String(), "connected to platform "+f.URL+" as cluster cluster-1")

	stdout.Reset()
	code = run(context.Background(), []string{"--kubeconfig", kc, "--context", "envtest", "--dev-minio", "--wait", "0",
		"--platform-disconnect"},
		strings.NewReader(""), &stdout, &stderr, noEnv, func(any) bool { return false })
	require.Equal(t, 0, code, "stdout: %s\nstderr: %s", stdout.String(), stderr.String())
	_, ok = platformSecret(t, c)
	require.False(t, ok)
}

func TestInstallEnrolRefused(t *testing.T) {
	cfg, c := envtest.Start(t)
	// The redirect's target: the token must never reach it.
	elsewhere := newFakePlatform(t, enrolled("cluster-9", "c-9"))
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"),
		fakeAnswer{status: http.StatusUnauthorized, body: "token t-2 is unknown"},
		fakeAnswer{status: http.StatusOK, body: `{"cluster":"cluster-1","credential":"  "}`},
		fakeAnswer{status: http.StatusOK, body: `{"cluster":"Bad Name","credential":"c-3"}`},
		fakeAnswer{status: http.StatusOK, body: `not json`},
		fakeAnswer{status: http.StatusFound, location: elsewhere.URL + names.PlatformEnrolPath})
	install(t, cfg, withPlatform(f, "t-1"))
	before, _ := platformSecret(t, c)

	check := func(token, msg string, reapply bool, more ...string) {
		t.Helper()
		opt := withPlatform(f, token)
		opt.Reapply = reapply
		var out bytes.Buffer
		err := Install(context.Background(), cfg, opt, &out)
		require.Error(t, err)
		require.Contains(t, err.Error(), msg)
		for _, m := range more {
			require.Contains(t, err.Error(), m)
		}
		require.NotContains(t, err.Error()+out.String(), token, "the token is never printed")
		after, ok := platformSecret(t, c)
		require.True(t, ok)
		require.Equal(t, before.ResourceVersion, after.ResourceVersion, "the Secret is untouched")
		require.Equal(t, before.Data, after.Data)
	}
	// The Secret names this platform: the token was likely spent already.
	check("t-2", "platform refused the enrolment token: 401", false,
		"; the cluster is already connected to "+f.URL+" as cluster-1; this token was probably used by an earlier run")
	check("t-3", "no credential", true)
	check("t-4", "not a cluster name", false)
	check("t-5", "read the platform's answer", true)
	check("t-6", "platform refused the enrolment token: 302", false)
	require.Empty(t, elsewhere.requests(), "the redirect is not followed")
}

// A 401 from a platform other than the one the Secret names says nothing
// about an earlier run.
func TestEnrolRefusedOtherPlatform(t *testing.T) {
	f := newFakePlatform(t, fakeAnswer{status: http.StatusUnauthorized, body: "no"})
	kube := k8sfake.NewClientset(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: names.SystemNamespace, Name: names.PlatformSecret},
		Data: map[string][]byte{names.PlatformKeyURL: []byte("https://other.example"),
			names.PlatformKeyCluster: []byte("cluster-1"), names.PlatformKeyCredential: []byte("c-1")},
	})
	opt := baseOptions()
	opt.PlatformURL, opt.PlatformToken = f.URL, "t-1"
	err := configurePlatform(context.Background(), kube, opt, f.Client(), io.Discard)
	require.ErrorContains(t, err, "platform refused the enrolment token: 401")
	require.NotContains(t, err.Error(), "already connected")
}

// A Secret write that fails after the platform accepted the token says the
// token is spent.
func TestEnrolSecretWriteFails(t *testing.T) {
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"))
	kube := k8sfake.NewClientset()
	kube.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("etcd is down")
	})
	opt := baseOptions()
	opt.PlatformURL, opt.PlatformToken = f.URL, "t-1"
	err := configurePlatform(context.Background(), kube, opt, f.Client(), io.Discard)
	require.ErrorContains(t, err, "etcd is down")
	require.ErrorContains(t, err, "the enrolment token is now used: enrol again with a new --platform-token")
	require.NotContains(t, err.Error(), "t-1")
	require.NotContains(t, err.Error(), "c-1")
}

func TestInstallKeepsPlatform(t *testing.T) {
	cfg, c := envtest.Start(t)
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"))
	install(t, cfg, withPlatform(f, "t-1"))
	before, _ := platformSecret(t, c)

	// The up-to-date path.
	out := install(t, cfg, baseOptions())
	require.Contains(t, out, "already up to date")
	require.Contains(t, out, "connected to platform "+f.URL+" as cluster cluster-1")
	require.NotContains(t, out, "c-1")
	after, _ := platformSecret(t, c)
	require.Equal(t, before.ResourceVersion, after.ResourceVersion)
	require.Equal(t, before.Data, after.Data)

	// The apply path.
	opt := baseOptions()
	opt.Reapply = true
	out = install(t, cfg, opt)
	require.NotContains(t, out, "already up to date")
	require.Contains(t, out, "connected to platform "+f.URL+" as cluster cluster-1")
	after, _ = platformSecret(t, c)
	require.Equal(t, before.ResourceVersion, after.ResourceVersion)
	require.Equal(t, before.Data, after.Data)
	require.Len(t, f.requests(), 1, "no enrolment without a token")
}

func TestInstallWithoutPlatformPrintsNothing(t *testing.T) {
	cfg, c := envtest.Start(t)
	out := install(t, cfg, baseOptions())
	require.NotContains(t, out, "platform")
	_, ok := platformSecret(t, c)
	require.False(t, ok)
}

func TestInstallReplacesCredential(t *testing.T) {
	cfg, c := envtest.Start(t)
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"), enrolled("cluster-1", "c-2"))
	install(t, cfg, withPlatform(f, "t-1"))
	s, _ := platformSecret(t, c)
	require.Equal(t, "c-1", string(s.Data[names.PlatformKeyCredential]))

	// A Secret someone edited loses its stray keys; the label comes back.
	s.Data["stray"] = []byte("x")
	delete(s.Labels, partOfLabel)
	require.NoError(t, c.Update(context.Background(), s))

	out := install(t, cfg, withPlatform(f, "t-2"))
	require.Contains(t, out, "already up to date", "the enrolment runs on the up-to-date path too")
	s, _ = platformSecret(t, c)
	require.Equal(t, map[string][]byte{
		names.PlatformKeyURL:        []byte(f.URL),
		names.PlatformKeyCluster:    []byte("cluster-1"),
		names.PlatformKeyCredential: []byte("c-2"),
	}, s.Data)
	require.Equal(t, names.Product, s.Labels[partOfLabel])
	require.Equal(t, "Bearer t-2", f.requests()[1].Header.Get("Authorization"))
}

func TestInstallDisconnects(t *testing.T) {
	cfg, c := envtest.Start(t)
	f := newFakePlatform(t, enrolled("cluster-1", "c-1"))
	install(t, cfg, withPlatform(f, "t-1"))
	_, ok := platformSecret(t, c)
	require.True(t, ok)

	opt := baseOptions()
	opt.PlatformDisconnect = true
	out := install(t, cfg, opt)
	require.Contains(t, out, "disconnected from the platform")
	_, ok = platformSecret(t, c)
	require.False(t, ok)

	out = install(t, cfg, opt)
	require.Contains(t, out, "disconnected from the platform")
	out = install(t, cfg, baseOptions())
	require.NotContains(t, out, "connected to platform")
}

// A platform Secret written by hand with a bad cluster name is reported
// without echoing it.
func TestReportPlatformMalformed(t *testing.T) {
	var out bytes.Buffer
	reportPlatform(&out, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: names.PlatformSecret}, Data: map[string][]byte{
		names.PlatformKeyURL: []byte("https://x"), names.PlatformKeyCluster: []byte("bad\x1b[2Jname"),
	}})
	require.NotContains(t, out.String(), "\x1b")
	require.Contains(t, out.String(), "malformed")
}
