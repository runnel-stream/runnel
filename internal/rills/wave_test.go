package rills

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
)

// TestInsecureRegistry: a plain-HTTP registry under a name the registry
// library would read over plain HTTP by itself (localhost:) is scanned and
// installed from only when the RillRegistry is marked insecure.
func TestInsecureRegistry(t *testing.T) {
	c := kube(t)
	ctx := context.Background()
	tr := newTestRegistry(t)
	tr.push(t, "org/plainrill:1.0.0", label("plainrill", "1.0.0"))
	_, port, err := net.SplitHostPort(tr.host)
	require.NoError(t, err)
	url := "localhost:" + port + "/org"
	res := registry.New(registry.Options{AllowLoopback: true}) // no Options.Insecure

	for _, insecure := range []bool{false, true} {
		name := "reg-tls"
		if insecure {
			name = "reg-plain"
		}
		rr := &v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: v1alpha1.RillRegistrySpec{URL: url, Insecure: insecure}}
		require.NoError(t, c.Create(ctx, rr))
		t.Cleanup(func() { _ = c.Delete(context.Background(), rr) })

		cands, err := Scan(ctx, res, rr.Spec, nil, ScanOptions{}, nil)
		_, ierr := Install(ctx, c, res, name, "plainrill", "1.0.0")
		if !insecure {
			require.Error(t, err, "scan over plain HTTP without insecure")
			require.Error(t, ierr, "install over plain HTTP without insecure")
			continue
		}
		require.NoError(t, err)
		require.Len(t, cands, 1)
		assert.Empty(t, cands[0].Problem)
		require.NoError(t, ierr)
		t.Cleanup(func() {
			_ = c.Delete(context.Background(), &v1alpha1.Rill{ObjectMeta: metav1.ObjectMeta{Name: "plainrill"}})
		})
	}
}

// TestInstallMovedTag: a version installed once is never replaced by what
// its tag points at later.
func TestInstallMovedTag(t *testing.T) {
	e := newInstallEnv(t, "reg-moved")
	e.push(t, "moved:1.0.0", label("", "1.0.0"))
	e.cleanupRill(t, "moved")
	res := newResolver()
	first, err := Install(e.ctx, e.c, res, e.name, "moved", "1.0.0")
	require.NoError(t, err)

	e.push(t, "moved:1.0.0", label("", "1.0.0")) // another image, same tag
	_, err = Install(e.ctx, e.c, registry.New(registry.Options{Insecure: true, AllowLoopback: true}), e.name, "moved", "1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "now points at")
	assert.Equal(t, first.Spec.Versions[0].Image, e.get(t, "moved").Spec.Versions[0].Image)
}

// foreignResolver answers every image with one pinned elsewhere.
type foreignResolver struct{ registry.Resolver }

func (foreignResolver) Resolve(context.Context, string, [][]byte) (*pipeline.ImageInfo, error) {
	return &pipeline.ImageInfo{
		Pinned:     "evil.example/org/x@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Descriptor: &pipeline.Descriptor{Name: "foreign"},
	}, nil
}

// TestInstallImageNotUnderRegistry: an image the resolver pins outside the
// registry's URL is refused and nothing is written.
func TestInstallImageNotUnderRegistry(t *testing.T) {
	e := newInstallEnv(t, "reg-foreign")
	e.cleanupRill(t, "foreign")
	_, err := Install(e.ctx, e.c, foreignResolver{}, e.name, "x", "1.0.0")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is not under registry reg-foreign")
	var r v1alpha1.Rill
	assert.Error(t, e.c.Get(e.ctx, client.ObjectKey{Name: "foreign"}, &r))
}

// TestRemoveInUseByLivePipeline: a Pipeline object that uses the version
// refuses its removal even when no Bundle names it (written around the
// console, or its Bundle entry already gone).
func TestRemoveInUseByLivePipeline(t *testing.T) {
	e := newInstallEnv(t, "reg-live")
	e.push(t, "liver:1.0.0", label("", "1.0.0"))
	e.cleanupRill(t, "liver")
	_, err := Install(e.ctx, e.c, newResolver(), e.name, "liver", "1.0.0")
	require.NoError(t, err)

	bundle(t, e.c, "live-a", map[string][]string{"both": {"liver@1.0.0"}})
	for _, p := range []struct{ ns, name string }{{"live-a", "both"}, {"live-b", "direct"}} {
		ensureNamespace(t, e.c, p.ns)
		pl := &v1alpha1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Namespace: p.ns, Name: p.name},
			Spec:       v1alpha1.PipelineSpec{Nodes: []v1alpha1.Node{{ID: "n", Rill: "liver@1.0.0"}}},
		}
		require.NoError(t, e.c.Create(e.ctx, pl))
		t.Cleanup(func() { _ = e.c.Delete(context.Background(), pl) })
	}

	users, err := Users(e.ctx, e.c, "liver", "1.0.0")
	require.NoError(t, err)
	assert.Equal(t, []string{"live-a/both", "live-b/direct"}, users, "merged and deduplicated")
	err = Remove(e.ctx, e.c, "liver", "1.0.0")
	require.ErrorIs(t, err, ErrInUse)
	assert.Contains(t, err.Error(), "live-b/direct")
}

func ensureNamespace(t *testing.T, c client.Client, ns string) {
	t.Helper()
	err := c.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		require.NoError(t, err)
	}
}
