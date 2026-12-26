package rills

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/test/envtest"
)

// The API server is started by the first test that needs one and shared;
// Rills and RillRegistries are cluster-scoped, so each test uses names of
// its own.
var (
	serverOnce sync.Once
	server     *envtest.Server
	serverErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if server != nil {
		if err := server.Stop(); err != nil {
			fmt.Fprintln(os.Stderr, "envtest:", err)
			if code == 0 {
				code = 1
			}
		}
	}
	os.Exit(code)
}

func kube(t *testing.T) client.Client {
	t.Helper()
	serverOnce.Do(func() { server, serverErr = envtest.StartServer() })
	if serverErr != nil {
		t.Fatalf("envtest: %v", serverErr)
	}
	return server.Client
}

// installEnv is a test's registry, its RillRegistry object and a client.
type installEnv struct {
	ctx context.Context
	c   client.Client
	reg *testRegistry
	// name of the RillRegistry, whose URL is the registry host and prefix.
	name   string
	prefix string
}

func newInstallEnv(t *testing.T, registryName string) *installEnv {
	t.Helper()
	c := kube(t)
	e := &installEnv{ctx: context.Background(), c: c, reg: newTestRegistry(t), name: registryName, prefix: "org"}
	rr := &v1alpha1.RillRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: registryName},
		Spec:       v1alpha1.RillRegistrySpec{URL: e.reg.host + "/" + e.prefix},
	}
	require.NoError(t, c.Create(e.ctx, rr))
	t.Cleanup(func() { _ = c.Delete(context.Background(), rr) })
	return e
}

func (e *installEnv) push(t *testing.T, repoTag, label string) {
	t.Helper()
	e.reg.push(t, e.prefix+"/"+repoTag, label)
}

func (e *installEnv) cleanupRill(t *testing.T, name string) {
	t.Helper()
	t.Cleanup(func() {
		_ = e.c.Delete(context.Background(), &v1alpha1.Rill{ObjectMeta: metav1.ObjectMeta{Name: name}})
	})
}

func (e *installEnv) get(t *testing.T, name string) *v1alpha1.Rill {
	t.Helper()
	var r v1alpha1.Rill
	require.NoError(t, e.c.Get(e.ctx, types.NamespacedName{Name: name}, &r))
	return &r
}

func label(name, version string) string {
	return fmt.Sprintf(`{"name":%q,"version":%q,"category":"transform","title":"T","input":{"mediaType":"*/*"}}`, name, version)
}

func versionsOf(r *v1alpha1.Rill) []string {
	var out []string
	for _, v := range r.Spec.Versions {
		out = append(out, v.Version)
	}
	return out
}

func TestInstallNew(t *testing.T) {
	e := newInstallEnv(t, "reg-new")
	e.push(t, "tools/shaper:1.2.0", label("", "1.2.0"))
	e.cleanupRill(t, "shaper")

	got, err := Install(e.ctx, e.c, newResolver(), e.name, "tools/shaper", "1.2.0")
	require.NoError(t, err)
	assert.Equal(t, "shaper", got.Name, "no descriptor name: last path element of the repository")

	r := e.get(t, "shaper")
	assert.Equal(t, e.name, r.Spec.Registry)
	require.Len(t, r.Spec.Versions, 1)
	v := r.Spec.Versions[0]
	assert.Equal(t, "1.2.0", v.Version)
	assert.Regexp(t, `^`+e.reg.host+`/org/tools/shaper@sha256:[a-f0-9]{64}$`, v.Image)
	assert.Equal(t, []string{"/rill"}, v.Entrypoint)
	assert.Equal(t, []string{"run"}, v.Cmd)
	assert.False(t, v.Installed.IsZero())
	var d map[string]any
	require.NoError(t, json.Unmarshal(v.Descriptor.Raw, &d))
	assert.Equal(t, "transform", d["category"])
	parsed, err := pipeline.ParseDescriptor(string(v.Descriptor.Raw))
	require.NoError(t, err, "the operator reads the stored descriptor back")
	assert.Equal(t, "*/*", parsed.Input.MediaType)
}

// TestInstallKeepsSharedMemory: install writes the descriptor again, and
// sharedMemory survives it.
func TestInstallKeepsSharedMemory(t *testing.T) {
	e := newInstallEnv(t, "reg-shm")
	e.push(t, "trainer:1.0.0", `{"name":"trainer","version":"1.0.0","category":"transform","sharedMemory":true}`)
	e.cleanupRill(t, "trainer")

	_, err := Install(e.ctx, e.c, newResolver(), e.name, "trainer", "1.0.0")
	require.NoError(t, err)
	d, err := pipeline.ParseDescriptor(string(e.get(t, "trainer").Spec.Versions[0].Descriptor.Raw))
	require.NoError(t, err)
	assert.True(t, d.SharedMemory)
}

func TestInstallDescriptorName(t *testing.T) {
	e := newInstallEnv(t, "reg-dname")
	e.push(t, "img-x:1.0.0", label("named-x", "1.0.0"))
	e.cleanupRill(t, "named-x")

	got, err := Install(e.ctx, e.c, newResolver(), e.name, "img-x", "1.0.0")
	require.NoError(t, err)
	assert.Equal(t, "named-x", got.Name)
}

func TestInstallSecondVersion(t *testing.T) {
	e := newInstallEnv(t, "reg-second")
	for _, v := range []string{"1.10.0", "1.2.0", "v1.3.0-rc.1"} {
		e.push(t, "seconds:"+v, label("", v))
	}
	e.cleanupRill(t, "seconds")
	res := newResolver()

	for _, tag := range []string{"1.10.0", "1.2.0", "v1.3.0-rc.1"} {
		_, err := Install(e.ctx, e.c, res, e.name, "seconds", tag)
		require.NoError(t, err, tag)
	}
	assert.Equal(t, []string{"1.2.0", "v1.3.0-rc.1", "1.10.0"}, versionsOf(e.get(t, "seconds")), "ordered by semver")
}

func TestInstallIdempotent(t *testing.T) {
	e := newInstallEnv(t, "reg-idem")
	e.push(t, "idem:1.0.0", label("", "1.0.0"))
	e.push(t, "idem:2.0.0", label("", "2.0.0"))
	e.cleanupRill(t, "idem")
	res := newResolver()

	_, err := Install(e.ctx, e.c, res, e.name, "idem", "1.0.0")
	require.NoError(t, err)
	before := e.get(t, "idem")
	_, err = Install(e.ctx, e.c, res, e.name, "idem", "1.0.0")
	require.NoError(t, err)
	after := e.get(t, "idem")
	assert.Equal(t, before.ResourceVersion, after.ResourceVersion, "the same version again changes nothing")

	// Concurrent installs of both versions, several times each: one entry
	// per version, conflicts retried.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		tag := []string{"1.0.0", "2.0.0"}[i%2]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := Install(e.ctx, e.c, newResolver(), e.name, "idem", tag)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"1.0.0", "2.0.0"}, versionsOf(e.get(t, "idem")))
}

func TestInstallConcurrentNew(t *testing.T) {
	e := newInstallEnv(t, "reg-cnew")
	e.push(t, "cnew:1.0.0", label("", "1.0.0"))
	e.cleanupRill(t, "cnew")

	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := Install(e.ctx, e.c, newResolver(), e.name, "cnew", "1.0.0")
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, []string{"1.0.0"}, versionsOf(e.get(t, "cnew")))
}

func TestInstallNoLabel(t *testing.T) {
	e := newInstallEnv(t, "reg-nolabel")
	e.push(t, "plain:1.0.0", "")

	_, err := Install(e.ctx, e.c, newResolver(), e.name, "plain", "1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not a rill: no stream.runnel.descriptor label")
	var r v1alpha1.Rill
	assert.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, types.NamespacedName{Name: "plain"}, &r)))
}

// overLimitSchema is a config schema over a schema limit (a required
// list of 101 names), and overLimitText CheckSchema's text for it.
var overLimitSchema = func() string {
	list := make([]string, params.MaxSchemaRequired+1)
	for i := range list {
		list[i] = fmt.Sprintf(`"f%d"`, i)
	}
	return `{"type":"object","required":[` + strings.Join(list, ",") + `]}`
}()

const overLimitText = "schema has a required list of more than 100 names"

// TestInstallSchemaOverLimit: an image whose descriptor's config schema is
// over a schema limit is refused, naming the limit, and nothing is
// written.
func TestInstallSchemaOverLimit(t *testing.T) {
	e := newInstallEnv(t, "reg-heavy")
	e.push(t, "heavy:1.0.0", `{"category":"sink","configSchema":`+overLimitSchema+`,"input":{"mediaType":"*/*"}}`)

	_, err := Install(e.ctx, e.c, newResolver(), e.name, "heavy", "1.0.0")
	require.EqualError(t, err, "heavy:1.0.0: image label "+names.DescriptorLabel+": configSchema: "+overLimitText)
	var r v1alpha1.Rill
	assert.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, types.NamespacedName{Name: "heavy"}, &r)))
}

func TestInstallRefusals(t *testing.T) {
	e := newInstallEnv(t, "reg-refuse")
	e.push(t, "ok:1.0.0", label("", "1.0.0"))
	e.push(t, "ok:latest", label("", "1.0.0"))
	e.push(t, "badname:1.0.0", label("Not_A_Label", "1.0.0"))
	res := newResolver()

	cases := []struct {
		registry, repo, tag, want string
	}{
		{"reg-missing", "ok", "1.0.0", "registry reg-missing"},
		{e.name, "ok", "latest", "not a semver tag"},
		{e.name, "../escape", "1.0.0", "not a valid repository"},
		{e.name, "badname", "1.0.0", "DNS label"},
		{e.name, "absent", "1.0.0", "absent"},
	}
	for _, tc := range cases {
		_, err := Install(e.ctx, e.c, res, tc.registry, tc.repo, tc.tag)
		require.Error(t, err, tc.repo+":"+tc.tag)
		assert.Contains(t, err.Error(), tc.want, tc.repo+":"+tc.tag)
	}
}

func TestInstallOtherRegistry(t *testing.T) {
	e := newInstallEnv(t, "reg-first")
	e.push(t, "shared:1.0.0", label("", "1.0.0"))
	e.cleanupRill(t, "shared")
	other := newInstallEnv(t, "reg-second-src")
	other.push(t, "shared:2.0.0", label("", "2.0.0"))

	_, err := Install(e.ctx, e.c, newResolver(), e.name, "shared", "1.0.0")
	require.NoError(t, err)
	_, err = Install(e.ctx, e.c, newResolver(), other.name, "shared", "2.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "installed from registry reg-first")
}

func TestInstallTooBig(t *testing.T) {
	e := newInstallEnv(t, "reg-big")
	e.cleanupRill(t, "big")
	// Each label carries ~200 KiB of description; six versions pass the
	// 1 MiB cap.
	bulk := strings.Repeat("d", 200<<10)
	res := newResolver()
	var err error
	installed := 0
	for i := range 6 {
		v := fmt.Sprintf("1.%d.0", i)
		lbl := fmt.Sprintf(`{"category":"sink","description":%q,"input":{"mediaType":"*/*"}}`, bulk)
		e.push(t, "big:"+v, lbl)
		if _, err = Install(e.ctx, e.c, res, e.name, "big", v); err != nil {
			break
		}
		installed++
	}
	require.Error(t, err)
	assert.Contains(t, err.Error(), "remove old versions")
	assert.Less(t, installed, 6)
	assert.Len(t, e.get(t, "big").Spec.Versions, installed, "the refused version is not written")
}

func TestCheckCandidateLimits(t *testing.T) {
	long := strings.Repeat("x", maxArgLen+1)
	assert.ErrorContains(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), []string{long}, nil), "entrypoint[0]")
	assert.ErrorContains(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), nil, []string{"ok", long}), "cmd[1]")
	assert.ErrorContains(t, checkLimits("r", "1.0.0", strings.Repeat("a", maxImageLen)+"@sha256:"+strings.Repeat("a", 64), nil, nil), "image")
	assert.ErrorContains(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), make([]string, maxArgs+1), nil), "entrypoint has 257")
	assert.ErrorContains(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), nil, make([]string, maxArgs+1)), "cmd has 257")
	assert.NoError(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), make([]string, maxArgs), nil))
	assert.NoError(t, checkLimits("r", "1.0.0", "a/b@sha256:"+strings.Repeat("a", 64), []string{"/x"}, []string{"y"}))
}

// bundle writes the Bundle of namespace ns with the Pipelines given as
// name → node rills.
func bundle(t *testing.T, c client.Client, ns string, pipelines map[string][]string) {
	t.Helper()
	ctx := context.Background()
	nsObj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
	if err := c.Create(ctx, nsObj); err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err)
	}
	var objs []runtime.RawExtension
	for name, rills := range pipelines {
		var nodes []map[string]any
		for i, r := range rills {
			nodes = append(nodes, map[string]any{"id": fmt.Sprintf("n%d", i), "rill": r})
		}
		raw, err := json.Marshal(map[string]any{
			"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline",
			"metadata": map[string]any{"name": name, "namespace": ns},
			"spec":     map[string]any{"nodes": nodes},
		})
		require.NoError(t, err)
		objs = append(objs, runtime.RawExtension{Raw: raw})
	}
	// A Queue and something that is not JSON a Pipeline decodes into are
	// skipped.
	objs = append(objs, runtime.RawExtension{Raw: []byte(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Queue","metadata":{"name":"q"},"spec":{"nodes":[{"rill":"router@1.0.0"}]}}`)})
	b := &v1alpha1.Bundle{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName},
		Spec:       v1alpha1.BundleSpec{Objects: objs},
	}
	require.NoError(t, c.Create(ctx, b))
	t.Cleanup(func() { _ = c.Delete(context.Background(), b) })
}

func TestRemoveInUse(t *testing.T) {
	e := newInstallEnv(t, "reg-inuse")
	e.push(t, "router:1.0.0", label("", "1.0.0"))
	e.push(t, "router:1.1.0", label("", "1.1.0"))
	e.cleanupRill(t, "router")
	res := newResolver()
	for _, v := range []string{"1.0.0", "1.1.0"} {
		_, err := Install(e.ctx, e.c, res, e.name, "router", v)
		require.NoError(t, err)
	}
	bundle(t, e.c, "p-dev", map[string][]string{"route-it": {"random@1.0.0", "router@1.0.0"}, "other": {"router@1.1.0"}})
	bundle(t, e.c, "p-prod", map[string][]string{"route-it": {"router@1.0.0"}})

	users, err := Users(e.ctx, e.c, "router", "1.0.0")
	require.NoError(t, err)
	assert.Equal(t, []string{"p-dev/route-it", "p-prod/route-it"}, users)

	err = Remove(e.ctx, e.c, "router", "1.0.0")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInUse)
	assert.Contains(t, err.Error(), "p-dev/route-it")
	assert.Contains(t, err.Error(), "p-prod/route-it")
	assert.Equal(t, []string{"1.0.0", "1.1.0"}, versionsOf(e.get(t, "router")), "nothing removed")
}

func TestRemoveVersion(t *testing.T) {
	e := newInstallEnv(t, "reg-rmv")
	e.push(t, "rmv:1.0.0", label("", "1.0.0"))
	e.push(t, "rmv:2.0.0", label("", "2.0.0"))
	e.cleanupRill(t, "rmv")
	res := newResolver()
	for _, v := range []string{"1.0.0", "2.0.0"} {
		_, err := Install(e.ctx, e.c, res, e.name, "rmv", v)
		require.NoError(t, err)
	}
	require.NoError(t, Remove(e.ctx, e.c, "rmv", "1.0.0"))
	assert.Equal(t, []string{"2.0.0"}, versionsOf(e.get(t, "rmv")))

	err := Remove(e.ctx, e.c, "rmv", "1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rill rmv@1.0.0 is not installed")
	assert.False(t, errors.Is(err, ErrInUse))
	assert.ErrorIs(t, err, ErrNotInstalled)
	assert.ErrorIs(t, Remove(e.ctx, e.c, "nosuchrill", "1.0.0"), ErrNotInstalled)
}

func TestRemoveLastVersion(t *testing.T) {
	e := newInstallEnv(t, "reg-last")
	e.push(t, "last:1.0.0", label("", "1.0.0"))
	e.cleanupRill(t, "last")
	_, err := Install(e.ctx, e.c, newResolver(), e.name, "last", "1.0.0")
	require.NoError(t, err)

	require.NoError(t, Remove(e.ctx, e.c, "last", "1.0.0"))
	var r v1alpha1.Rill
	assert.True(t, apierrors.IsNotFound(e.c.Get(e.ctx, types.NamespacedName{Name: "last"}, &r)), "the Rill object is deleted")
}
