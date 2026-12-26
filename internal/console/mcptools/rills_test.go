package mcptools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	pl "runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
)

const regURL = "reg.example.com/org"

// fakeImages is a registry.Resolver over fixed images under regURL.
type fakeImages struct {
	mu     sync.Mutex
	images map[string]*pl.ImageInfo
	tags   map[string][]string
	repos  []string
}

func (f *fakeImages) Resolve(_ context.Context, ref string, _ [][]byte) (*pl.ImageInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.images[ref]
	if !ok {
		return nil, fmt.Errorf("%w: %s", registry.ErrNotFound, ref)
	}
	cp := *info
	return &cp, nil
}

func (f *fakeImages) Repositories(context.Context, string, []byte) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.repos, nil
}

func (f *fakeImages) Tags(_ context.Context, repo string, _ []byte) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tags[repo], nil
}

func (f *fakeImages) add(repo, tag string, d byte, desc *pl.Descriptor) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.images == nil {
		f.images, f.tags = map[string]*pl.ImageInfo{}, map[string][]string{}
	}
	full := regURL + "/" + repo
	f.images[full+":"+tag] = &pl.ImageInfo{Pinned: full + "@sha256:" + strings.Repeat(string(d), 64), Descriptor: desc}
	f.tags[full] = append(f.tags[full], tag)
	f.repos = append(f.repos, repo)
}

func TestMCPRillTools(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	require.NoError(t, e.c.Create(ctx, &v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "starter"},
		Spec: v1alpha1.RillRegistrySpec{URL: regURL}}))
	e.images.add("router", "1.0.0", 'a', &pl.Descriptor{Name: "router", Version: "1.0.0", Category: pl.CategoryTransform,
		Title: "Router", Description: "Routes records", Docs: "# Router\n\nRoutes by a field."})
	cs := e.session()

	regs := decodeOK[map[string]any](t, call(t, cs, "list_registries", map[string]any{}))
	require.Len(t, regs["registries"], 1)
	require.Equal(t, "starter", regs["registries"].([]any)[0].(map[string]any)["name"])

	scan := decodeOK[map[string]any](t, call(t, cs, "scan_registry", map[string]any{"registry": "starter"}))
	cands := scan["candidates"].([]any)
	require.Len(t, cands, 1)
	c := cands[0].(map[string]any)
	require.Equal(t, "router", c["name"])
	require.Equal(t, "1.0.0", c["tag"])
	require.Equal(t, false, c["installed"])

	inst := decodeOK[map[string]any](t, call(t, cs, "install_rill", map[string]any{"registry": "starter", "repository": "router", "tag": "1.0.0"}))
	require.Equal(t, "router@1.0.0", inst["rill"])

	list := decodeOK[map[string]any](t, call(t, cs, "list_rills", map[string]any{}))
	rl := list["rills"].([]any)
	require.Len(t, rl, 1)
	require.Equal(t, "Router", rl[0].(map[string]any)["title"])
	require.Equal(t, false, list["truncated"])

	one := decodeOK[map[string]any](t, call(t, cs, "get_rill", map[string]any{"name": "router", "version": "1.0.0"}))
	require.Contains(t, one["descriptor"].(map[string]any)["docs"], "Routes by a field")

	res := call(t, cs, "get_rill", map[string]any{"name": "router", "version": "9.0.0"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "not installed")

	// In use: the tool's error names the Pipelines.
	require.NoError(t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-dev"}}))
	b := &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: "team-dev", Name: names.BundleName}}
	obj, _ := json.Marshal(map[string]any{"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": map[string]any{"name": "flow"},
		"spec": map[string]any{"nodes": []any{map[string]any{"id": "a", "rill": "router@1.0.0"}}}})
	b.Spec.Objects = []runtime.RawExtension{{Raw: obj}}
	require.NoError(t, e.c.Create(ctx, b))
	res = call(t, cs, "remove_rill_version", map[string]any{"name": "router", "version": "1.0.0"})
	require.True(t, res.IsError)
	require.Contains(t, text(t, res), "team-dev/flow")

	require.NoError(t, e.c.Delete(ctx, b))
	res = call(t, cs, "remove_rill_version", map[string]any{"name": "router", "version": "1.0.0"})
	require.False(t, res.IsError, text(t, res))
	list = decodeOK[map[string]any](t, call(t, cs, "list_rills", map[string]any{}))
	require.Empty(t, list["rills"])
}

func TestApplyPipelinePrefersRills(t *testing.T) {
	e := start(t)
	res, err := e.session().ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, tl := range res.Tools {
		if tl.Name == "apply_pipeline" {
			require.Contains(t, tl.Description, "Prefer an installed rill (`rill: name@version`, from list_rills) over a raw image.")
			return
		}
	}
	t.Fatal("no apply_pipeline")
}
