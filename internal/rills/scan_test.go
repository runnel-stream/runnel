package rills

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	ggcrregistry "github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/registry"
)

const labelA = `{"name":"a","version":"1.1.0","category":"source","title":"A"}`

// testRegistry is an in-process registry that logs GET requests and can
// refuse _catalog.
type testRegistry struct {
	srv  *httptest.Server
	host string

	mu        sync.Mutex
	gets      []string
	noCatalog bool
	configs   map[string]bool // config blob digests pushed
}

func newTestRegistry(t *testing.T) *testRegistry {
	t.Helper()
	tr := &testRegistry{configs: map[string]bool{}}
	inner := ggcrregistry.New(ggcrregistry.Logger(log.New(io.Discard, "", 0)))
	tr.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.mu.Lock()
		if r.Method == http.MethodGet {
			tr.gets = append(tr.gets, r.URL.Path)
		}
		noCatalog := tr.noCatalog
		tr.mu.Unlock()
		if noCatalog && strings.HasSuffix(r.URL.Path, "/_catalog") {
			http.NotFound(w, r)
			return
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(tr.srv.Close)
	tr.host = strings.TrimPrefix(tr.srv.URL, "http://")
	return tr
}

func (tr *testRegistry) push(t *testing.T, repoTag, label string) {
	t.Helper()
	img, err := random.Image(512, 2)
	require.NoError(t, err)
	cfg := v1.Config{Entrypoint: []string{"/rill"}, Cmd: []string{"run"}}
	if label != "" {
		cfg.Labels = map[string]string{names.DescriptorLabel: label}
	}
	img, err = mutate.Config(img, cfg)
	require.NoError(t, err)
	ref, err := name.ParseReference(tr.host+"/"+repoTag, name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, img))
	m, err := img.Manifest()
	require.NoError(t, err)
	tr.mu.Lock()
	tr.configs[m.Config.Digest.String()] = true
	tr.mu.Unlock()
}

// tag points another tag at an existing image.
func (tr *testRegistry) tag(t *testing.T, from, to string) {
	t.Helper()
	src, err := name.ParseReference(tr.host+"/"+from, name.Insecure)
	require.NoError(t, err)
	desc, err := remote.Get(src)
	require.NoError(t, err)
	dst, err := name.NewTag(tr.host+"/"+to, name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.Tag(dst, desc))
}

func (tr *testRegistry) reset() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.gets = nil
}

// count returns how many GETs since reset contain sub.
func (tr *testRegistry) count(sub string) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	n := 0
	for _, p := range tr.gets {
		if strings.Contains(p, sub) {
			n++
		}
	}
	return n
}

// layerGets returns the blob GETs since reset that are not of a config.
func (tr *testRegistry) layerGets() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []string
	for _, p := range tr.gets {
		i := strings.Index(p, "/blobs/")
		if i < 0 {
			continue
		}
		if !tr.configs[p[i+len("/blobs/"):]] {
			out = append(out, p)
		}
	}
	return out
}

func newResolver() registry.Resolver {
	return registry.New(registry.Options{Insecure: true, AllowLoopback: true})
}

type progressLog struct {
	mu  sync.Mutex
	got []Progress
}

func (p *progressLog) add(pr Progress) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.got = append(p.got, pr)
}

func (p *progressLog) repos() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, pr := range p.got {
		out = append(out, pr.Repository)
	}
	return out
}

func byRepo(cs []Candidate) map[string][]Candidate {
	out := map[string][]Candidate{}
	for _, c := range cs {
		out[c.Repository] = append(out[c.Repository], c)
	}
	return out
}

func TestScanFindsRills(t *testing.T) {
	tr := newTestRegistry(t)
	tr.push(t, "rills/a:1.0.0", labelA)
	tr.push(t, "rills/a:1.1.0", labelA)
	tr.tag(t, "rills/a:1.1.0", "rills/a:latest")
	tr.push(t, "rills/b:0.1.0", "")
	tr.push(t, "rills/c:latest", labelA)
	tr.push(t, "other/d:1.0.0", labelA) // outside the URL's path
	tr.reset()

	var pl progressLog
	got, err := Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}, nil, ScanOptions{}, pl.add)
	require.NoError(t, err)

	m := byRepo(got)
	require.Len(t, m, 3, "%+v", got)
	require.Len(t, m["a"], 1)
	a := m["a"][0]
	assert.Equal(t, "1.1.0", a.Tag)
	assert.Equal(t, "1.1.0", a.Version)
	assert.Empty(t, a.Problem)
	require.NotNil(t, a.Descriptor)
	assert.Equal(t, "A", a.Descriptor.Title)
	assert.Equal(t, "source", a.Descriptor.Category)
	assert.Regexp(t, `^`+tr.host+`/rills/a@sha256:[a-f0-9]{64}$`, a.Image)
	assert.Equal(t, []string{"/rill"}, a.Entrypoint)
	assert.Equal(t, []string{"run"}, a.Cmd)
	assert.Positive(t, a.Size)

	require.Len(t, m["b"], 1)
	assert.Equal(t, "0.1.0", m["b"][0].Tag)
	assert.Equal(t, "no stream.runnel.descriptor label", m["b"][0].Problem)
	assert.Nil(t, m["b"][0].Descriptor)

	require.Len(t, m["c"], 1)
	assert.Equal(t, "no semver tags", m["c"][0].Problem)
	assert.Empty(t, m["c"][0].Tag)

	assert.ElementsMatch(t, []string{"a", "b", "c"}, pl.repos())
	for _, p := range pl.got {
		if p.Repository == "a" {
			assert.Equal(t, 3, p.Tags)
		}
		assert.Empty(t, p.Err)
	}
	assert.Empty(t, tr.layerGets(), "a layer blob was fetched")
}

func TestScanRepositoriesList(t *testing.T) {
	tr := newTestRegistry(t)
	tr.push(t, "rills/a:1.0.0", labelA)
	tr.push(t, "rills/b:1.0.0", labelA)
	tr.mu.Lock()
	tr.noCatalog = true
	tr.mu.Unlock()

	got, err := Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills", Repositories: []string{"a"}}, nil, ScanOptions{}, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "a", got[0].Repository)
	assert.Zero(t, tr.count("_catalog"), "catalog must not be asked when repositories are listed")

	_, err = Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}, nil, ScanOptions{}, nil)
	require.ErrorIs(t, err, registry.ErrCatalogUnsupported)
	assert.Equal(t, "registry has no catalog; list its repositories", err.Error())
}

func TestScanHidden(t *testing.T) {
	tr := newTestRegistry(t)
	tr.push(t, "rills/a:1.0.0", labelA)
	tr.push(t, "rills/b:1.0.0", labelA)
	tr.reset()

	var pl progressLog
	got, err := Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills", Hidden: []string{"b"}}, nil, ScanOptions{}, pl.add)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "a", got[0].Repository)
	assert.Equal(t, []string{"a"}, pl.repos())
	assert.Zero(t, tr.count("/rills/b/"))
}

func TestScanManyTags(t *testing.T) {
	tr := newTestRegistry(t)
	tr.push(t, "rills/many:0.0.0", labelA)
	for i := 1; i < 500; i++ {
		tr.tag(t, "rills/many:0.0.0", "rills/many:0."+itoa(i/10)+"."+itoa(i%10))
	}
	tr.reset()

	got, err := Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}, nil, ScanOptions{}, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "0.49.9", got[0].Version)
	assert.Equal(t, 1, tr.count("/manifests/"), "only the newest tag's manifest")
	assert.Equal(t, 1, tr.count("/blobs/"), "only the newest tag's config")

	got, err = Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}, nil, ScanOptions{AllTags: true}, nil)
	require.NoError(t, err)
	require.Len(t, got, 500)
	assert.Equal(t, "0.49.9", got[0].Version, "newest first")
	assert.Equal(t, "0.0.0", got[499].Version)
	for _, c := range got {
		assert.Empty(t, c.Problem)
		assert.NotNil(t, c.Descriptor)
	}
}

func itoa(i int) string {
	if i < 10 {
		return string(rune('0' + i))
	}
	return itoa(i/10) + string(rune('0'+i%10))
}

func TestScanBadLabel(t *testing.T) {
	tr := newTestRegistry(t)
	tr.push(t, "rills/a:1.0.0", labelA)
	tr.push(t, "rills/big:1.0.0", `{"name":"big","category":"sink","docs":"`+strings.Repeat("x", 70<<10)+`"}`)
	tr.push(t, "rills/heavy:1.0.0", `{"name":"heavy","category":"sink","configSchema":`+overLimitSchema+`}`)

	var pl progressLog
	got, err := Scan(context.Background(), newResolver(),
		v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}, nil, ScanOptions{}, pl.add)
	require.NoError(t, err)
	m := byRepo(got)
	require.Len(t, m["a"], 1)
	assert.Empty(t, m["a"][0].Problem)
	require.Len(t, m["big"], 1)
	big := m["big"][0]
	assert.Contains(t, big.Problem, "docs")
	assert.Contains(t, big.Problem, "big")
	assert.Contains(t, big.Problem, "1.0.0")
	assert.Nil(t, big.Descriptor)
	require.Len(t, m["heavy"], 1)
	heavy := m["heavy"][0]
	assert.Equal(t, "heavy:1.0.0: image label "+names.DescriptorLabel+": configSchema: "+overLimitText, heavy.Problem)
	assert.Nil(t, heavy.Descriptor)
	assert.ElementsMatch(t, []string{"a", "big", "heavy"}, pl.repos())
}

func TestScanConcurrent(t *testing.T) {
	tr := newTestRegistry(t)
	for _, r := range []string{"a", "b", "c", "d", "e"} {
		tr.push(t, "rills/"+r+":1.0.0", strings.Replace(labelA, `"a"`, `"`+r+`"`, 1))
		tr.push(t, "rills/"+r+":1.2.0", strings.Replace(labelA, `"a"`, `"`+r+`"`, 1))
	}
	tr.push(t, "rills/plain:1.0.0", "")
	res := newResolver()
	spec := v1alpha1.RillRegistrySpec{URL: tr.host + "/rills"}

	var wg sync.WaitGroup
	results := make([][]Candidate, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = Scan(context.Background(), res, spec, nil, ScanOptions{Concurrency: 3}, nil)
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Len(t, results[0], 6)
	assert.Equal(t, results[0], results[1])
}

func TestParseVersion(t *testing.T) {
	for _, tag := range []string{"v1.2.3", "1.2.3", "1.2.3-rc.1", "1.2.3+build", "0.0.0"} {
		_, ok := ParseVersion(tag)
		assert.True(t, ok, tag)
	}
	for _, tag := range []string{"1.2", "latest", "", "v1", "1.2.3.4", "1.2.3-", "1.2.3-rc..1", "x1.2.3", "1.2.3+"} {
		_, ok := ParseVersion(tag)
		assert.False(t, ok, tag)
	}
	v := func(s string) Version {
		t.Helper()
		got, ok := ParseVersion(s)
		require.True(t, ok, s)
		return got
	}
	assert.True(t, v("1.2.3-rc.1").Less(v("1.2.3")))
	assert.False(t, v("1.2.3").Less(v("1.2.3-rc.1")))
	assert.True(t, v("1.2.3-rc.1").Less(v("1.2.3-rc.2")))
	assert.True(t, v("1.2.3-rc.2").Less(v("1.2.3-rc.10")))
	assert.True(t, v("1.2.3-1").Less(v("1.2.3-alpha")))
	assert.True(t, v("1.2.3-alpha").Less(v("1.2.3-alpha.1")))
	assert.True(t, v("1.9.0").Less(v("1.10.0")))
	assert.True(t, v("0.9.9").Less(v("v1.0.0")))
	assert.False(t, v("1.2.3+a").Less(v("1.2.3+b")))
	assert.False(t, v("1.2.3+b").Less(v("1.2.3+a")))
}
