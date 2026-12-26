package v1alpha1_test

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

// TestRillValidation: RillRegistry and Rill are cluster-scoped and named by
// DNS labels; a Pipeline node has exactly one of image and rill, and rill
// is <name>@<exact semver>.
func TestRillValidation(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	reg := &v1.RillRegistry{
		ObjectMeta: metav1.ObjectMeta{Name: "starter"},
		Spec:       v1.RillRegistrySpec{URL: "ghcr.io/runnel-stream"},
	}
	require.NoError(t, c.Create(ctx, reg))
	var gotReg v1.RillRegistry
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(reg), &gotReg))
	require.Empty(t, gotReg.Namespace)
	require.Equal(t, "ghcr.io/runnel-stream", gotReg.Spec.URL)

	// The status is a subresource.
	gotReg.Status = v1.RillRegistryStatus{Outcome: "ok", Repositories: 3, Rills: 2, LastScan: &metav1.Time{}}
	require.NoError(t, c.Status().Update(ctx, &gotReg))

	// A registry needs a URL; its name is a DNS label.
	require.Error(t, c.Create(ctx, &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "nourl"}}))
	err := c.Create(ctx, &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "a.b"}, Spec: v1.RillRegistrySpec{URL: "x"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DNS label")

	// A pull secret is named <registry>-pull.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(reg), &gotReg))
	gotReg.Spec.PullSecretName = "starter-pull"
	require.NoError(t, c.Update(ctx, &gotReg))
	gotReg.Spec.PullSecretName = "other"
	err = c.Update(ctx, &gotReg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "<registry>-pull")
	require.Error(t, c.Create(ctx, &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "private"},
		Spec: v1.RillRegistrySpec{URL: "x", PullSecretName: "starter-pull"}}))

	// The URL never changes: the registry's stored credential cannot be
	// pointed at another host by editing it.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(reg), &gotReg))
	gotReg.Spec.URL = "evil.example/steal"
	err = c.Update(ctx, &gotReg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "url is immutable")

	// A URL has no scheme.
	err = c.Create(ctx, &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "scheme"},
		Spec: v1.RillRegistrySpec{URL: "https://ghcr.io/x"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "url has no scheme")

	// insecure is set at creation and never changes, either way.
	plain := &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "plain"},
		Spec: v1.RillRegistrySpec{URL: "10.0.0.5:5000/rills", Insecure: true}}
	require.NoError(t, c.Create(ctx, plain))
	var gotPlain v1.RillRegistry
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(plain), &gotPlain))
	require.True(t, gotPlain.Spec.Insecure)
	gotPlain.Spec.Insecure = false
	err = c.Update(ctx, &gotPlain)
	require.Error(t, err)
	require.Contains(t, err.Error(), "insecure is immutable")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(reg), &gotReg))
	gotReg.Spec.Insecure = true
	err = c.Update(ctx, &gotReg)
	require.Error(t, err)
	require.Contains(t, err.Error(), "insecure is immutable")

	// A version's entrypoint and cmd are bounded.
	long := &v1.Rill{ObjectMeta: metav1.ObjectMeta{Name: "long"}, Spec: v1.RillSpec{Registry: "starter",
		Versions: []v1.RillVersion{{
			Version: "1.0.0", Image: "ghcr.io/runnel-stream/long@sha256:" + strings.Repeat("a", 64),
			Cmd:        []string{strings.Repeat("x", 256)},
			Descriptor: apiextensionsv1.JSON{Raw: []byte(`{}`)}, Installed: metav1.Now(),
		}}}}
	require.Error(t, c.Create(ctx, long), "cmd item over 255 characters")
	long.Spec.Versions[0].Cmd = nil
	long.Spec.Versions[0].Entrypoint = make([]string, 257)
	require.Error(t, c.Create(ctx, long), "entrypoint of 257 items")

	router := &v1.Rill{
		ObjectMeta: metav1.ObjectMeta{Name: "router"},
		Spec: v1.RillSpec{
			Registry: "starter",
			Versions: []v1.RillVersion{{
				Version:    "1.2.0",
				Image:      "ghcr.io/runnel-stream/router@sha256:" + strings.Repeat("a", 64),
				Entrypoint: []string{"/router"},
				Descriptor: apiextensionsv1.JSON{Raw: []byte(`{"kind":"transform"}`)},
				Installed:  metav1.Now(),
			}},
		},
	}
	require.NoError(t, c.Create(ctx, router))
	var gotRill v1.Rill
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(router), &gotRill))
	require.Empty(t, gotRill.Namespace)
	require.Len(t, gotRill.Spec.Versions, 1)
	require.JSONEq(t, `{"kind":"transform"}`, string(gotRill.Spec.Versions[0].Descriptor.Raw))
	require.Equal(t, []string{"/router"}, gotRill.Spec.Versions[0].Entrypoint)
	// The registry a rill came from never changes.
	moved := gotRill.DeepCopy()
	moved.Spec.Registry = "elsewhere"
	err = c.Update(ctx, moved)
	require.Error(t, err)
	require.Contains(t, err.Error(), "registry")
	require.Contains(t, err.Error(), "immutable")

	// Installed versions are immutable; versions may be added and removed.
	changed := gotRill.DeepCopy()
	changed.Spec.Versions[0].Image = "ghcr.io/runnel-stream/router@sha256:" + strings.Repeat("b", 64)
	err = c.Update(ctx, changed)
	require.Error(t, err)
	require.Contains(t, err.Error(), "immutable")
	for _, mutate := range []func(*v1.RillVersion){
		func(v *v1.RillVersion) { v.Entrypoint = []string{"/other"} },
		func(v *v1.RillVersion) { v.Cmd = []string{"--x"} },
		func(v *v1.RillVersion) { v.Descriptor = apiextensionsv1.JSON{Raw: []byte(`{"kind":"sink"}`)} },
	} {
		changed = gotRill.DeepCopy()
		mutate(&changed.Spec.Versions[0])
		require.Error(t, c.Update(ctx, changed))
	}
	added := gotRill.DeepCopy()
	added.Spec.Versions = append(added.Spec.Versions, v1.RillVersion{
		Version:    "1.3.0",
		Image:      "ghcr.io/runnel-stream/router@sha256:" + strings.Repeat("c", 64),
		Descriptor: apiextensionsv1.JSON{Raw: []byte(`{"kind":"transform"}`)},
		Installed:  metav1.Now(),
	})
	require.NoError(t, c.Update(ctx, added), "a second version is added")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(router), &gotRill))
	require.Len(t, gotRill.Spec.Versions, 2)
	gotRill.Spec.Versions = gotRill.Spec.Versions[1:]
	require.NoError(t, c.Update(ctx, &gotRill), "a version is removed")
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(router), &gotRill))
	require.Len(t, gotRill.Spec.Versions, 1)
	require.Equal(t, "1.3.0", gotRill.Spec.Versions[0].Version)

	err = c.Create(ctx, &v1.Rill{ObjectMeta: metav1.ObjectMeta{Name: "a.b"}, Spec: v1.RillSpec{Registry: "starter"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "DNS label")

	pl := func(name string, node v1.Node) *v1.Pipeline {
		node.ID = "n"
		return &v1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       v1.PipelineSpec{Nodes: []v1.Node{node}},
		}
	}
	require.NoError(t, c.Create(ctx, pl("rill", v1.Node{Rill: "router@1.2.0"})))
	require.NoError(t, c.Create(ctx, pl("rill-v", v1.Node{Rill: "router@v1.2.0-rc.1"})))
	require.NoError(t, c.Create(ctx, pl("image", v1.Node{Image: "x:1"})))

	err = c.Create(ctx, pl("both", v1.Node{Image: "x:1", Rill: "router@1.2.0"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "image or rill")
	err = c.Create(ctx, pl("neither", v1.Node{}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "image or rill")
	for name, ref := range map[string]string{
		"latest": "router@latest", "upper": "Router@1.0.0", "range": "router@^1.2.0",
		"short": "router@1.2", "noversion": "router", "build": "router@1.2.0+abc",
	} {
		err = c.Create(ctx, pl(name, v1.Node{Rill: ref}))
		require.Error(t, err, ref)
		require.Contains(t, err.Error(), "rill", ref)
	}
}
