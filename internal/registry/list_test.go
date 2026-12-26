package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listServer answers /v2/ and serves list pages from page(path, last).
func listServer(t *testing.T, page func(w http.ResponseWriter, r *http.Request)) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/" {
			w.WriteHeader(http.StatusOK)
			return
		}
		page(w, r)
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

func TestRepositoriesFromCatalog(t *testing.T) {
	tr := newTestRegistry(t)
	push(t, tr, tr.ref("rills/a:1.0.0"), image(t, nil, nil, goodLabel))
	push(t, tr, tr.ref("rills/b/c:1.0.0"), image(t, nil, nil, goodLabel))
	push(t, tr, tr.ref("rillsx/d:1.0.0"), image(t, nil, nil, goodLabel))
	push(t, tr, tr.ref("rills:1.0.0"), image(t, nil, nil, goodLabel))

	r := newResolver(Options{})
	got, err := r.Repositories(context.Background(), tr.host+"/rills", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b/c"}, got)

	got, err = r.Repositories(context.Background(), tr.host, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"rills", "rills/a", "rills/b/c", "rillsx/d"}, got)

	tags, err := r.Tags(context.Background(), tr.host+"/rills/a", nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"1.0.0"}, tags)
}

func TestRepositoriesPaginated(t *testing.T) {
	all := []string{"a", "b", "c", "d", "e"}
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v2/_catalog", r.URL.Path)
		start := 0
		if last := r.URL.Query().Get("last"); last != "" {
			for i, n := range all {
				if n == last {
					start = i + 1
				}
			}
		}
		end := min(start+2, len(all))
		if end < len(all) {
			// A hostile Link pointing elsewhere: only its last is used.
			w.Header().Set("Link", fmt.Sprintf(`<http://169.254.169.254/v2/_catalog?last=%s&n=2>; rel="next"`, all[end-1]))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"repositories": all[start:end]})
	})
	got, err := newResolver(Options{}).Repositories(context.Background(), host, nil)
	require.NoError(t, err)
	assert.Equal(t, all, got)
}

func TestListPageCap(t *testing.T) {
	var calls int32
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		w.Header().Set("Link", fmt.Sprintf(`</v2/x/tags/list?last=t%05d&n=1000>; rel="next"`, n))
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "x", "tags": []string{fmt.Sprintf("t%05d", n)}})
	})
	_, err := newResolver(Options{}).Tags(context.Background(), host+"/x", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "more than")
	assert.EqualValues(t, maxListPages, atomic.LoadInt32(&calls))
}

func TestListNoProgressStops(t *testing.T) {
	var calls int32
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.Header().Set("Link", `</v2/x/tags/list?last=same&n=1000>; rel="next"`)
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "x", "tags": []string{"same"}})
	})
	got, err := newResolver(Options{}).Tags(context.Background(), host+"/x", nil)
	require.NoError(t, err)
	assert.Contains(t, got, "same")
	assert.LessOrEqual(t, atomic.LoadInt32(&calls), int32(2))
}

func TestListBodyCap(t *testing.T) {
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"repositories":["`))
		chunk := []byte(strings.Repeat("a", 64<<10))
		for range (maxListBody / len(chunk)) + 4 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
		_, _ = w.Write([]byte(`"]}`))
	})
	_, err := newResolver(Options{}).Repositories(context.Background(), host, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "more than")
}

func TestListEntriesCap(t *testing.T) {
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		tags := make([]string, maxListEntries+1)
		for i := range tags {
			tags[i] = fmt.Sprint(i)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"tags": tags})
	})
	_, err := newResolver(Options{}).Tags(context.Background(), host+"/x", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "more than")
}

func TestListSlowBody(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"tags":[`))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	r := newResolver(Options{})
	r.listTimeout = 200 * time.Millisecond
	start := time.Now()
	_, err := r.Tags(context.Background(), host+"/x", nil)
	require.Error(t, err)
	assert.Less(t, time.Since(start), 10*time.Second)
}

func TestCatalogUnsupported(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
		host := listServer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) })
		_, err := newResolver(Options{}).Repositories(context.Background(), host+"/ns", nil)
		require.ErrorIs(t, err, ErrCatalogUnsupported, "status %d", status)
		assert.Equal(t, "registry has no catalog; list its repositories", err.Error())
	}
}

func TestTagsNotFound(t *testing.T) {
	tr := newTestRegistry(t)
	_, err := newResolver(Options{}).Tags(context.Background(), tr.host+"/nope", nil)
	require.ErrorIs(t, err, ErrNotFound)
	assert.Contains(t, err.Error(), tr.host+"/nope")
}

func TestListUnauthorized(t *testing.T) {
	tr := newTestRegistry(t)
	tr.user, tr.pass = "u", "p"
	r := newResolver(Options{})
	_, err := r.Tags(context.Background(), tr.host+"/x", nil)
	require.ErrorIs(t, err, ErrUnauthorized)

	push(t, tr, tr.ref("x:1.0.0"), image(t, nil, nil, goodLabel))
	tags, err := r.Tags(context.Background(), tr.host+"/x", dockerConfig(tr.host, "u", "p"))
	require.NoError(t, err)
	assert.Equal(t, []string{"1.0.0"}, tags)
	repos, err := r.Repositories(context.Background(), tr.host, dockerConfig(tr.host, "u", "p"))
	require.NoError(t, err)
	assert.Equal(t, []string{"x"}, repos)

	_, err = r.Tags(context.Background(), tr.host+"/x", []byte("not json"))
	require.ErrorIs(t, err, ErrUnauthorized)
}

func TestListHostRules(t *testing.T) {
	tr := newTestRegistry(t)
	r := newResolver(Options{AllowHosts: []string{"reg.example"}})
	_, err := r.Repositories(context.Background(), tr.host, nil)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = r.Tags(context.Background(), tr.host+"/x", nil)
	require.ErrorIs(t, err, ErrNotFound)

	// Loopback refused without AllowLoopback.
	r2 := New(Options{Insecure: true}).(*resolver)
	_, err = r2.Repositories(context.Background(), tr.host, nil)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = newResolver(Options{}).Repositories(context.Background(), "UPPER case/..", nil)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = newResolver(Options{}).Repositories(context.Background(), "https://"+tr.host, nil)
	require.ErrorIs(t, err, ErrNotFound)
	_, _, err = newResolver(Options{}).parseRegistryURL(context.Background(), "myreg/foo") // not a host
	require.ErrorIs(t, err, ErrNotFound)
	reg, prefix, err := newResolver(Options{}).parseRegistryURL(context.Background(), "docker.io/foo/")
	require.NoError(t, err)
	assert.Equal(t, "index.docker.io", reg.RegistryStr())
	assert.Equal(t, "foo", prefix)
}

// TestManifestTooLarge: a manifest over maxManifestBytes is refused
// without reading it all.
func TestManifestTooLarge(t *testing.T) {
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		_, _ = w.Write([]byte(`{"schemaVersion":2,"x":"`))
		chunk := []byte(strings.Repeat("a", 64<<10))
		for range (maxManifestBytes / len(chunk)) + 4 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
		_, _ = w.Write([]byte(`"}`))
	})
	_, err := newResolver(Options{}).Resolve(context.Background(), host+"/x:1.0.0", nil)
	require.ErrorIs(t, err, ErrNotFound)
	assert.Contains(t, err.Error(), "manifest is over the")
}

// TestConfigTooLarge: a manifest declaring a config over maxConfigBytes is
// refused before the config is fetched.
func TestConfigTooLarge(t *testing.T) {
	var blobGets int32
	manifest := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json",`+
		`"config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":%d,"digest":"sha256:%064d"},"layers":[]}`,
		int64(1)<<34, 0)
	host := listServer(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/blobs/") {
			atomic.AddInt32(&blobGets, 1)
		}
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		_, _ = w.Write([]byte(manifest))
	})
	_, err := newResolver(Options{}).Resolve(context.Background(), host+"/x:1.0.0", nil)
	require.ErrorIs(t, err, ErrNotFound)
	assert.Contains(t, err.Error(), "config")
	assert.Zero(t, atomic.LoadInt32(&blobGets))
}

func TestResolveSize(t *testing.T) {
	tr := newTestRegistry(t)
	img := image(t, nil, nil, goodLabel)
	push(t, tr, tr.ref("app/s:v1"), img)
	m, err := img.Manifest()
	require.NoError(t, err)
	want := m.Config.Size
	for _, l := range m.Layers {
		want += l.Size
	}
	info, err := newResolver(Options{}).Resolve(context.Background(), tr.ref("app/s:v1"), nil)
	require.NoError(t, err)
	assert.Equal(t, want, info.Size)
}
