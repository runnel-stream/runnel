package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/console/server"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	pl "runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/test/envtest"
)

// fakeImages is a registry.Resolver over a fixed set of images, keyed by
// reference (host/path:tag), and repositories under one registry URL.
type fakeImages struct {
	mu       sync.Mutex
	images   map[string]*pl.ImageInfo
	tags     map[string][]string // full repository → tags
	tagErr   map[string]error    // full repository → error listing tags
	repos    []string
	reposErr error
	secrets  [][]byte // pull secrets seen, in order
}

func (f *fakeImages) Resolve(_ context.Context, ref string, pullSecrets [][]byte) (*pl.ImageInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.secrets = append(f.secrets, pullSecrets...)
	info, ok := f.images[ref]
	if !ok {
		return nil, fmt.Errorf("%w: %s", registry.ErrNotFound, ref)
	}
	cp := *info
	return &cp, nil
}

func (f *fakeImages) Repositories(_ context.Context, _ string, pullSecret []byte) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if pullSecret != nil {
		f.secrets = append(f.secrets, pullSecret)
	}
	return f.repos, f.reposErr
}

func (f *fakeImages) Tags(_ context.Context, repo string, _ []byte) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.tagErr[repo]; err != nil {
		return nil, err
	}
	return f.tags[repo], nil
}

const regURL = "reg.example.com/org"

func digest(c byte) string { return "sha256:" + strings.Repeat(string(c), 64) }

// add makes repo:tag (relative to regURL) an image whose descriptor is
// desc (nil: no label).
func (f *fakeImages) add(repo, tag string, d byte, desc *pl.Descriptor) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.images == nil {
		f.images, f.tags = map[string]*pl.ImageInfo{}, map[string][]string{}
	}
	full := regURL + "/" + repo
	f.images[full+":"+tag] = &pl.ImageInfo{Pinned: full + "@" + digest(d), Cmd: []string{"/rill"}, Descriptor: desc, Size: 1234}
	f.tags[full] = append(f.tags[full], tag)
}

func routerDesc(version string) *pl.Descriptor {
	return &pl.Descriptor{Name: "router", Version: version, Category: pl.CategoryTransform,
		Title: "Router", Description: "Routes records", Docs: "# Router\n\nRoutes each record by a field.",
		Network: true, ConfigSchema: json.RawMessage(`{"type":"object"}`)}
}

// rillEnv is env with a fake registry and the audit log captured.
type rillEnv struct {
	*env
	images *fakeImages
	audit  *syncBuffer
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func startRills(t *testing.T) *rillEnv {
	t.Helper()
	return startRillsWith(t, func(*Config) {})
}

// startRillsWith is startRills with the API's Config changed by edit.
func startRillsWith(t *testing.T, edit func(*Config)) *rillEnv {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	cs, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(file, []byte(testToken), 0o600))
	s := server.New(server.Config{Addr: "127.0.0.1:0", TokenFile: file, Client: c})
	e := &rillEnv{env: &env{t: t, cfg: cfg, c: c, clock: time.Unix(1_800_000_000, 0)}, images: &fakeImages{}, audit: &syncBuffer{}}
	conf := Config{Client: c, Reader: c, Pods: cs.CoreV1(), Now: func() time.Time { return e.clock },
		Images: e.images, Audit: slog.New(slog.NewTextHandler(e.audit, nil))}
	edit(&conf)
	Register(s, conf)
	e.h = s.Handler()
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.RegistriesNamespace}}))
	return e
}

func (e *rillEnv) registry(name string) {
	e.t.Helper()
	w := e.do("PUT", "/api/registries/"+name, `{"url":"`+regURL+`"}`)
	require.Equal(e.t, http.StatusCreated, w.Code, w.Body.String())
}

// usePipeline writes into a Bundle of namespace ns a Pipeline whose node
// names rill ref.
func (e *rillEnv) usePipeline(ns, pipeline, ref string) {
	e.t.Helper()
	ctx := e.t.Context()
	require.NoError(e.t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	obj := fmt.Sprintf(`{"apiVersion":"runnel.stream/v1alpha1","kind":"Pipeline","metadata":{"name":%q},"spec":{"nodes":[{"id":"a","rill":%q}]}}`, pipeline, ref)
	b := &v1alpha1.Bundle{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: names.BundleName}}
	b.Spec.Objects = []runtime.RawExtension{{Raw: []byte(obj)}}
	require.NoError(e.t, e.c.Create(ctx, b))
}

func TestRillsAPI(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	require.Contains(t, e.audit.String(), "registry put starter")
	e.images.add("router", "1.0.0", 'a', routerDesc("1.0.0"))
	e.images.add("router", "1.1.0", 'b', routerDesc("1.1.0"))

	w := e.do("GET", "/api/rills", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `[]`, w.Body.String())

	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got := decodeBody[map[string]string](t, w)
	require.Equal(t, "router", got["name"])
	require.Equal(t, "1.0.0", got["version"])
	require.Equal(t, regURL+"/router@"+digest('a'), got["image"])
	require.Contains(t, e.audit.String(), "rill install router@1.0.0 from starter")
	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.1.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	w = e.do("GET", "/api/rills", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	list := decodeBody[[]map[string]any](t, w)
	require.Len(t, list, 1)
	require.Equal(t, "router", list[0]["name"])
	require.Equal(t, "Router", list[0]["title"])
	require.Equal(t, "transform", list[0]["category"])
	require.Equal(t, "starter", list[0]["registry"])
	require.Equal(t, true, list[0]["network"])
	require.Equal(t, []any{"1.0.0", "1.1.0"}, list[0]["versions"])
	require.NotContains(t, w.Body.String(), "Routes each record", "docs only in the full descriptor")

	w = e.do("GET", "/api/rills/router/1.0.0", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	one := decodeBody[map[string]any](t, w)
	require.Equal(t, regURL+"/router@"+digest('a'), one["image"])
	desc := one["descriptor"].(map[string]any)
	require.Contains(t, desc["docs"], "Routes each record")
	require.Equal(t, map[string]any{"type": "object"}, desc["configSchema"])
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/rills/router/9.9.9", "").Code)
	require.Equal(t, http.StatusNotFound, e.do("GET", "/api/rills/nope/1.0.0", "").Code)

	// Refusals: unknown registry, not a semver tag, unknown tag.
	w = e.do("POST", "/api/rills/install", `{"registry":"nope","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"latest"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"2.0.0"}`)
	require.Equal(t, http.StatusBadGateway, w.Code, w.Body.String())

	// Same-origin rule: a browser's cross-origin write is refused before
	// any route.
	r := newRequest("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	r.Header.Set("Origin", "https://evil.example")
	rw := serve(e.h, r)
	require.Equal(t, http.StatusForbidden, rw.Code, rw.Body.String())

	// Remove: in use is refused naming the Pipeline; then removed.
	e.usePipeline("team-dev", "flow", "router@1.0.0")
	w = e.do("DELETE", "/api/rills/router/1.0.0", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	inUse := decodeBody[map[string]any](t, w)
	require.Contains(t, inUse["error"], "team-dev/flow")
	require.Equal(t, []any{"team-dev/flow"}, inUse["users"])

	w = e.do("DELETE", "/api/rills/router/1.1.0", "")
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Contains(t, e.audit.String(), "rill remove router@1.1.0")
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/rills/router/1.1.0", "").Code)
}

// TestRillListClamped: a descriptor's title and description are untrusted
// and clamped in the list.
func TestRillListClamped(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	d := routerDesc("1.0.0")
	d.Title, d.Description = strings.Repeat("t", 500), strings.Repeat("ü", 500)
	e.images.add("router", "1.0.0", 'a', d)
	w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	list := decodeBody[[]map[string]any](t, e.do("GET", "/api/rills", ""))
	require.Len(t, list, 1)
	require.Equal(t, maxListText, len([]rune(list[0]["title"].(string))))
	require.Equal(t, maxListText, len([]rune(list[0]["description"].(string))))
}

func TestRegistriesAPI(t *testing.T) {
	e := startRills(t)
	w := e.do("PUT", "/api/registries/starter", `{"url":"`+regURL+`","repositories":["router"],"hidden":["old"]}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	w = e.do("PUT", "/api/registries/starter", `{"url":"`+regURL+`","repositories":["router","devnull"]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	w = e.do("PUT", "/api/registries/starter", `{"url":"other.example.com/org"}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "immutable")
	w = e.do("PUT", "/api/registries/starter", `{"url":""}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())

	w = e.do("GET", "/api/registries", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	list := decodeBody[[]map[string]any](t, w)
	require.Len(t, list, 1)
	require.Equal(t, "starter", list[0]["name"])
	require.Equal(t, regURL, list[0]["url"])
	require.Equal(t, []any{"router", "devnull"}, list[0]["repositories"])
	require.Equal(t, false, list[0]["private"])

	// A registry with installed rills is not deleted.
	e.images.add("router", "1.0.0", 'a', routerDesc("1.0.0"))
	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	w = e.do("DELETE", "/api/registries/starter", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "router")
	require.Equal(t, http.StatusNoContent, e.do("DELETE", "/api/rills/router/1.0.0", "").Code)

	// Delete removes its pull secret too.
	w = e.do("PUT", "/api/registries/starter/credentials", `{"dockerconfigjson":"{\"auths\":{}}"}`)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	w = e.do("DELETE", "/api/registries/starter", "")
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Contains(t, e.audit.String(), "registry delete starter")
	err := e.c.Get(t.Context(), client.ObjectKey{Namespace: names.RegistriesNamespace, Name: "starter-pull"}, &corev1.Secret{})
	require.True(t, apierrors.IsNotFound(err), "%v", err)
	require.Equal(t, http.StatusNotFound, e.do("DELETE", "/api/registries/starter", "").Code)
}

func TestRegistryCredentialsWriteOnly(t *testing.T) {
	e := startRills(t)
	const value = `{"auths":{"reg.example.com":{"auth":"c2VjcmV0LXZhbHVlOnRvcHNlY3JldA=="}}}`
	body, err := json.Marshal(map[string]string{"dockerconfigjson": value})
	require.NoError(t, err)

	w := e.do("PUT", "/api/registries/starter/credentials", string(body))
	require.Equal(t, http.StatusNotFound, w.Code, "no such registry: %s", w.Body.String())

	e.registry("starter")
	w = e.do("PUT", "/api/registries/starter/credentials", string(body))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Empty(t, w.Body.String())
	require.Contains(t, e.audit.String(), "registry credentials starter")
	require.NotContains(t, e.audit.String(), "c2VjcmV0")

	var s corev1.Secret
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: names.RegistriesNamespace, Name: "starter-pull"}, &s))
	require.Equal(t, corev1.SecretTypeDockerConfigJson, s.Type)
	require.Equal(t, "starter", s.Labels[names.LabelRillRegistry])
	require.Equal(t, "reg.example.com", s.Annotations[names.AnnotationRegistryHost])
	require.Equal(t, value, string(s.Data[corev1.DockerConfigJsonKey]))
	var reg v1alpha1.RillRegistry
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "starter"}, &reg))
	require.Equal(t, "starter-pull", reg.Spec.PullSecretName)

	w = e.do("GET", "/api/registries", "")
	require.Equal(t, http.StatusOK, w.Code)
	require.NotContains(t, w.Body.String(), "c2VjcmV0")
	require.Equal(t, true, decodeBody[[]map[string]any](t, w)[0]["private"])

	// Written again: replaced; the scan sends it to the registry.
	const value2 = `{"auths":{"reg.example.com":{"auth":"bmV3Om5ldw=="}}}`
	body, _ = json.Marshal(map[string]string{"dockerconfigjson": value2})
	require.Equal(t, http.StatusNoContent, e.do("PUT", "/api/registries/starter/credentials", string(body)).Code)
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Namespace: names.RegistriesNamespace, Name: "starter-pull"}, &s))
	require.Equal(t, value2, string(s.Data[corev1.DockerConfigJsonKey]))
	e.images.repos = []string{"router"}
	w = e.do("POST", "/api/registries/starter/scan?wait=1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotContains(t, w.Body.String(), "bmV3")
	require.Contains(t, e.images.secrets, []byte(value2))

	// Not a dockerconfigjson: refused without echoing it.
	w = e.do("PUT", "/api/registries/starter/credentials", `{"dockerconfigjson":"hunter2"}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.NotContains(t, w.Body.String(), "hunter2")
	w = e.do("PUT", "/api/registries/starter/credentials", `{"dockerconfigjson":"hunter2","x":1}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.NotContains(t, w.Body.String(), "hunter2")

	// A Secret of that name that Runnel did not make is not overwritten.
	e.registry("mine")
	require.NoError(t, e.c.Create(t.Context(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: names.RegistriesNamespace, Name: "mine-pull"}}))
	w = e.do("PUT", "/api/registries/mine/credentials", string(body))
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
}

// newRequest is a request as do sends it, for a test to change.
func newRequest(method, path, body string) *http.Request {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Host = "127.0.0.1:8081"
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

type scanEvent struct {
	name string
	data string
}

func readEvents(t *testing.T, body string) []scanEvent {
	t.Helper()
	var out []scanEvent
	var cur scanEvent
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if cur.name != "" {
				out = append(out, cur)
			}
			cur = scanEvent{}
		case strings.HasPrefix(line, "event: "):
			cur.name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			cur.data = strings.TrimPrefix(line, "data: ")
		}
	}
	return out
}

func TestScanStream(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	e.images.repos = []string{"broken", "plain", "router"}
	e.images.add("router", "1.0.0", 'a', routerDesc("1.0.0"))
	e.images.add("plain", "2.0.0", 'c', nil)
	e.images.tagErr = map[string]error{regURL + "/broken": errors.New("tags: boom")}
	w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	w = e.do("POST", "/api/registries/starter/scan", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "text/event-stream", w.Header().Get("Content-Type"))
	evs := readEvents(t, w.Body.String())
	require.Len(t, evs, 4, w.Body.String())
	seen := map[string]map[string]any{}
	for _, ev := range evs[:3] {
		require.Equal(t, "progress", ev.name)
		var p map[string]any
		require.NoError(t, json.Unmarshal([]byte(ev.data), &p))
		seen[p["repository"].(string)] = p
	}
	require.Contains(t, seen["broken"]["error"], "boom", "a repository's error is an event, not a 500")
	require.Equal(t, float64(1), seen["router"]["tags"])
	require.Contains(t, seen["router"], "ms")
	require.Equal(t, "result", evs[3].name)

	var res struct {
		Candidates []map[string]any `json:"candidates"`
	}
	require.NoError(t, json.Unmarshal([]byte(evs[3].data), &res))
	require.Len(t, res.Candidates, 3)
	by := map[string]map[string]any{}
	for _, c := range res.Candidates {
		by[c["repository"].(string)] = c
	}
	require.Equal(t, true, by["router"]["installed"])
	require.Equal(t, "router", by["router"]["name"])
	require.Equal(t, "Router", by["router"]["title"])
	require.Equal(t, "1.0.0", by["router"]["version"])
	require.Equal(t, false, by["plain"]["installed"])
	require.Contains(t, by["plain"]["problem"], "label")
	require.Contains(t, by["broken"]["problem"], "boom")

	require.Contains(t, e.audit.String(), "registry scan starter")
	require.Contains(t, e.audit.String(), "allTags=false")
	require.Contains(t, e.audit.String(), "candidates=3")
	require.Contains(t, e.audit.String(), "problems=2")

	// wait=1: the result alone, as JSON.
	w = e.do("POST", "/api/registries/starter/scan?wait=1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Equal(t, "application/json", w.Header().Get("Content-Type"))
	require.Len(t, decodeBody[map[string]any](t, w)["candidates"], 3)

	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/registries/nope/scan?wait=1", "").Code)
}

// TestScanCatalogRefused: a registry that does not list its repositories
// tells the user to name them in the registry.
func TestScanCatalogRefused(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	for _, err := range []error{registry.ErrCatalogUnsupported, fmt.Errorf("%w: catalog", registry.ErrUnauthorized)} {
		e.images.reposErr = err
		w := e.do("POST", "/api/registries/starter/scan?wait=1", "")
		require.Equal(t, http.StatusBadGateway, w.Code, w.Body.String())
		require.Contains(t, errorOf(t, w), "repositories")

		w = e.do("POST", "/api/registries/starter/scan", "")
		require.Equal(t, http.StatusOK, w.Code)
		evs := readEvents(t, w.Body.String())
		require.Len(t, evs, 1, w.Body.String())
		require.Equal(t, "error", evs[0].name)
		require.Contains(t, evs[0].data, "repositories")
	}
	require.Contains(t, e.audit.String(), "registry scan starter")
	require.Contains(t, e.audit.String(), "outcome=error")
}

// TestDeleteRegistryLeavesForeignSecret: a Secret named <name>-pull that
// Runnel did not make for the registry survives the registry's deletion,
// and the answer says so.
func TestDeleteRegistryLeavesForeignSecret(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: names.RegistriesNamespace, Name: "starter-pull"},
		Data: map[string][]byte{"k": []byte("v")}}
	require.NoError(t, e.c.Create(t.Context(), foreign))
	w := e.do("DELETE", "/api/registries/starter", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, decodeBody[map[string]string](t, w)["warning"], "left")
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKeyFromObject(foreign), &corev1.Secret{}))
	require.Contains(t, e.audit.String(), "registry delete starter")
	require.Contains(t, e.audit.String(), "secretLeft")
	err := e.c.Get(t.Context(), client.ObjectKey{Name: "starter"}, &v1alpha1.RillRegistry{})
	require.True(t, apierrors.IsNotFound(err), "%v", err)
}

// TestScanStalePullSecret: a pull secret left by a deleted registry of the
// same name and another URL is refused, never sent.
func TestScanStalePullSecret(t *testing.T) {
	e := startRills(t)
	w := e.do("PUT", "/api/registries/starter", `{"url":"old.example.com/org"}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, http.StatusNoContent, e.do("PUT", "/api/registries/starter/credentials", `{"dockerconfigjson":"{\"auths\":{}}"}`).Code)
	// Delete the registry but leave its Secret, then make it again.
	require.NoError(t, e.c.Delete(t.Context(), &v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "starter"}}))
	require.NoError(t, e.c.Create(t.Context(), &v1alpha1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: "starter"},
		Spec: v1alpha1.RillRegistrySpec{URL: regURL, PullSecretName: "starter-pull"}}))
	e.images.repos = []string{"router"}
	w = e.do("POST", "/api/registries/starter/scan?wait=1", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "old.example.com")
	require.Empty(t, e.images.secrets)
}

// TestEnvironmentSecretRefusesPullPrefix: an environment Secret may not be
// named runnel-pull-*: the operator writes registry credentials there.
func TestEnvironmentSecretRefusesPullPrefix(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	w := e.do("PUT", "/api/envs/cinelabs/dev/secrets/"+names.PullSecretPrefix+"starter", `{"data":{"k":"v"}}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
}

// TestViewRillNode: a rill node shows its rill and the image the newest Run
// resolved it to.
func TestViewRillNode(t *testing.T) {
	e := start(t)
	e.readyEnv("cinelabs", "dev", "cinelabs-dev")
	ctx := t.Context()
	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "flow"}}
	p.Spec.Nodes = []v1alpha1.Node{{ID: "a", Rill: "router@1.0.0"}, {ID: "b", Image: "busybox:1.36"}}
	require.NoError(t, e.c.Create(ctx, p))

	view := func() []map[string]any {
		w := e.do("GET", "/api/envs/cinelabs/dev", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		v := decodeBody[map[string]any](t, w)
		var out []map[string]any
		for _, n := range v["pipelines"].([]any)[0].(map[string]any)["nodes"].([]any) {
			out = append(out, n.(map[string]any))
		}
		return out
	}
	nodes := view()
	require.Equal(t, "router@1.0.0", nodes[0]["rill"])
	require.Equal(t, "", nodes[0]["image"])
	require.Equal(t, "busybox:1.36", nodes[1]["image"])

	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "flow-1"}}
	run.Spec.PipelineRef.Name = "flow"
	require.NoError(t, e.c.Create(ctx, run))
	run.Status.Resolved = []v1alpha1.ResolvedNode{{ID: "a", Rill: "router@1.0.0", Image: regURL + "/router@" + digest('a')}}
	require.NoError(t, e.c.Status().Update(ctx, run))
	nodes = view()
	require.Equal(t, "router@1.0.0", nodes[0]["rill"])
	require.Equal(t, regURL+"/router@"+digest('a'), nodes[0]["image"])
}

// TestRegistryInsecureAndValidation: insecure is set at creation, shown,
// and never changed (409); a URL that is not host[/path] and repository
// names that step outside it are refused (400).
func TestRegistryInsecureAndValidation(t *testing.T) {
	e := startRills(t)
	w := e.do("PUT", "/api/registries/plain", `{"url":"10.0.0.5:5000/rills","insecure":true}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, true, decodeBody[map[string]any](t, w)["insecure"])
	var reg v1alpha1.RillRegistry
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "plain"}, &reg))
	require.True(t, reg.Spec.Insecure)

	w = e.do("PUT", "/api/registries/plain", `{"url":"10.0.0.5:5000/rills","repositories":["a"],"insecure":true}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	w = e.do("PUT", "/api/registries/plain", `{"url":"10.0.0.5:5000/rills","repositories":["a"]}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "insecure")

	e.registry("tls")
	w = e.do("PUT", "/api/registries/tls", `{"url":"`+regURL+`","insecure":true}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	w = e.do("GET", "/api/registries", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	for _, r := range decodeBody[[]map[string]any](t, w) {
		require.Equal(t, r["name"] == "plain", r["insecure"], r["name"])
	}

	for _, body := range []string{
		`{"url":"https://reg.example.com/org"}`,
		`{"url":"notahost/org"}`,
		`{"url":"reg.example.com//org"}`,
		`{"url":"reg.example.com/org","repositories":["../x"]}`,
		`{"url":"reg.example.com/org","hidden":["a//b"]}`,
	} {
		w = e.do("PUT", "/api/registries/bad", body)
		require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", body, w.Body.String())
	}
}

// TestListRillsPorts: the list carries each installed version's ports, in
// the order of versions.
func TestListRillsPorts(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	first := routerDesc("1.0.0")
	first.Outputs = []v1alpha1.Output{{Name: "out"}}
	first.ConfigSchema = nil
	second := routerDesc("1.1.0")
	second.Input = &v1alpha1.PortSpec{MediaType: "application/json"}
	second.Outputs = []v1alpha1.Output{{Name: "ok", MediaType: "text/plain"}, {Name: "err"}}
	second.DynamicOutputs = true
	third := routerDesc("1.2.0")
	third.ConfigSchema = json.RawMessage("null")
	e.images.add("router", "1.0.0", 'a', first)
	e.images.add("router", "1.1.0", 'b', second)
	e.images.add("router", "1.2.0", 'c', third)
	for _, tag := range []string{"1.0.0", "1.1.0", "1.2.0"} {
		w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"`+tag+`"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}

	w := e.do("GET", "/api/rills", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var list []struct {
		Versions []string        `json:"versions"`
		Ports    json.RawMessage `json:"ports"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &list))
	require.Len(t, list, 1)
	require.Equal(t, []string{"1.0.0", "1.1.0", "1.2.0"}, list[0].Versions)
	require.JSONEq(t, `[
		{"version":"1.0.0","input":null,"outputs":[{"name":"out","mediaType":""}],"dynamicOutputs":false,"hasConfigSchema":false},
		{"version":"1.1.0","input":{"mediaType":"application/json"},
		 "outputs":[{"name":"ok","mediaType":"text/plain"},{"name":"err","mediaType":""}],"dynamicOutputs":true,"hasConfigSchema":true},
		{"version":"1.2.0","input":null,"outputs":[],"dynamicOutputs":false,"hasConfigSchema":false}
	]`, string(list[0].Ports))
}

// TestValidateRillConfig: POST /api/rills/{name}/{version}/validate checks
// a config against the version's configSchema and never logs or echoes it.
func TestValidateRillConfig(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	withSchema := routerDesc("1.0.0")
	withSchema.ConfigSchema = json.RawMessage(`{"type":"object","required":["url"],"properties":{
		"url":{"type":"string"},"n":{"type":"integer","minimum":1},
		"token":{"type":"string","minLength":20,"x-sensitive":true}}}`)
	without := routerDesc("1.1.0")
	without.ConfigSchema = nil
	e.images.add("router", "1.0.0", 'a', withSchema)
	e.images.add("router", "1.1.0", 'b', without)
	for _, tag := range []string{"1.0.0", "1.1.0"} {
		w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"`+tag+`"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}
	auditBefore := len(e.audit.String())

	w := e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{"url":"x","n":"{{$.count}}"}}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":true,"errors":[]}`, w.Body.String())

	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{"n":0,"token":"hunter2"}}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":false,"errors":[
		{"path":"/n","message":"must be at least 1"},
		{"path":"/token","message":"must be at least 20 characters long"},
		{"path":"/url","message":"required: url"}]}`, w.Body.String())
	require.NotContains(t, w.Body.String(), "hunter2")

	// No config is the empty object, as at run start.
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":false,"errors":[{"path":"/url","message":"required: url"}]}`, w.Body.String())

	// A version without a configSchema accepts anything.
	w = e.do("POST", "/api/rills/router/1.1.0/validate", `{"config":[1,"x"]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":true,"errors":[]}`, w.Body.String())

	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/rills/router/9.9.9/validate", `{"config":{}}`).Code)
	require.Equal(t, http.StatusNotFound, e.do("POST", "/api/rills/nope/1.0.0/validate", `{"config":{}}`).Code)

	// A body over 300 KiB (the config's own limit is 256 KiB) is refused
	// as a body, without quoting it.
	for _, n := range []int{301 << 10, 1 << 20} {
		big := `{"config":{"url":"hunter2` + strings.Repeat("x", n) + `"}}`
		w = e.do("POST", "/api/rills/router/1.0.0/validate", big)
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.JSONEq(t, `{"error":"invalid JSON body"}`, w.Body.String())
	}
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{"token":"hunter2"},"x":1}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.NotContains(t, w.Body.String(), "hunter2")

	// A browser's cross-origin call is refused, as for every POST.
	r := newRequest("POST", "/api/rills/router/1.0.0/validate", `{"config":{}}`)
	r.Header.Set("Origin", "https://evil.example")
	require.Equal(t, http.StatusForbidden, serve(e.h, r).Code)

	require.NotContains(t, e.audit.String()[auditBefore:], "hunter2")
}

// TestValidateRillConfigEdges: an explicit null config, a schema that does
// not compile, and an answer cut at 100 errors.
func TestValidateRillConfigEdges(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	many := routerDesc("1.0.0")
	many.ConfigSchema = json.RawMessage(`{"type":"object","required":["url"],
		"additionalProperties":{"type":"integer"}}`)
	e.images.add("router", "1.0.0", 'a', many)
	w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// null is checked as {}.
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":null}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":false,"errors":[{"path":"/url","message":"required: url"}]}`, w.Body.String())

	// 150 wrong values and a missing url: the first 100 by path, truncated.
	props := make([]string, 150)
	for i := range props {
		props[i] = fmt.Sprintf(`"k%03d":"hunter2"`, i)
	}
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{`+strings.Join(props, ",")+`}}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var got struct {
		Valid     bool `json:"valid"`
		Truncated bool `json:"truncated"`
		Errors    []struct {
			Path, Message string
		} `json:"errors"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.False(t, got.Valid)
	require.True(t, got.Truncated)
	require.Len(t, got.Errors, 100)
	require.Equal(t, "/k000", got.Errors[0].Path)
	require.Equal(t, "/k099", got.Errors[99].Path)
	require.NotContains(t, w.Body.String(), "hunter2")
	// Under the cap there is no truncated.
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{"k":"x"}}`)
	require.NotContains(t, w.Body.String(), "truncated")

	// Nested past params.MaxConfigDepth: 400, not checked.
	deep := strings.Repeat(`{"a":`, 33) + `"hunter2"` + strings.Repeat("}", 33)
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+deep+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.JSONEq(t, `{"error":"config nests objects and arrays more than 32 deep: not checked"}`, w.Body.String())
	// 32 deep is checked.
	deep = strings.Repeat(`{"a":`, 31) + `{}` + strings.Repeat("}", 31)
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+deep+`}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	// Over params.MaxConfigBytes, inside the 300 KiB body cap: 400 with the
	// fixed message, none of the config.
	for _, n := range []int{params.MaxConfigBytes, 290 << 10} {
		large := `{"url":"hunter2` + strings.Repeat("x", n) + `"}`
		w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+large+`}`)
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.JSONEq(t, `{"error":"config is larger than 256 KiB: not checked"}`, w.Body.String())
	}
	// More than params.MaxConfigValues values, or a key longer than
	// params.MaxConfigKeyBytes: 400 with the fixed message, none of the
	// config.
	tooMany := `{"url":"hunter2","list":[` + strings.TrimSuffix(strings.Repeat("1,", params.MaxConfigValues), ",") + `]}`
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+tooMany+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.JSONEq(t, `{"error":"config holds more than 10000 values: not checked"}`, w.Body.String())
	longKey := `{"hunter2` + strings.Repeat("k", params.MaxConfigKeyBytes) + `":1}`
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+longKey+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.JSONEq(t, `{"error":"config has a key longer than 256 bytes: not checked"}`, w.Body.String())

	// A number with an exponent over params.MaxConfigExponent: 400 with
	// the fixed message, none of the config.
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":{"url":"hunter2","n":1e401}}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.JSONEq(t, `{"error":"config has a number longer than 64 bytes or with an exponent over 400: not checked"}`, w.Body.String())

	// A config of exactly params.MaxConfigBytes is checked.
	exact := `{"url":"` + strings.Repeat("x", params.MaxConfigBytes-10) + `"}`
	require.Len(t, exact, params.MaxConfigBytes)
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+exact+`}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"valid":false`) // url is not an integer

	// A version without a configSchema does not look at the config, large
	// or deep.
	noSchema := routerDesc("1.1.0")
	noSchema.ConfigSchema = nil
	e.images.add("router", "1.1.0", 'b', noSchema)
	w = e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.1.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	w = e.do("POST", "/api/rills/router/1.1.0/validate", `{"config":["`+strings.Repeat("x", 290<<10)+`",`+strings.Repeat("[", 100)+strings.Repeat("]", 100)+`]}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":true,"errors":[]}`, w.Body.String())

	// A version whose schema does not compile (written past install's
	// checks): 500, without the config.
	var rl v1alpha1.Rill
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "router"}, &rl))
	bad := rl.Spec.Versions[0]
	bad.Version = "9.0.0"
	var d map[string]any
	require.NoError(t, json.Unmarshal(bad.Descriptor.Raw, &d))
	d["version"] = "9.0.0"
	d["configSchema"] = map[string]any{"properties": map[string]any{"a": map[string]any{"minLength": "x"}}}
	bad.Descriptor.Raw, _ = json.Marshal(d)
	rl.Spec.Versions = append(rl.Spec.Versions, bad)
	// A version whose schema is outside the subset: 500, naming the
	// keyword, without the config.
	ref := rl.Spec.Versions[0]
	ref.Version = "9.0.1"
	d["version"] = "9.0.1"
	d["configSchema"] = map[string]any{"properties": map[string]any{"a": map[string]any{"$ref": "https://example.com/s.json"}}}
	ref.Descriptor.Raw, _ = json.Marshal(d)
	rl.Spec.Versions = append(rl.Spec.Versions, ref)
	require.NoError(t, e.c.Update(t.Context(), &rl))
	w = e.do("POST", "/api/rills/router/9.0.0/validate", `{"config":{"a":"hunter2"}}`)
	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "router@9.0.0")
	require.NotContains(t, w.Body.String(), "hunter2")
	w = e.do("POST", "/api/rills/router/9.0.1/validate", `{"config":{"a":"hunter2"}}`)
	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `router@9.0.1: invalid schema: schema uses the keyword \"$ref\", which is not allowed`)
	require.NotContains(t, w.Body.String(), "hunter2")
	// A config over a limit is answered with the limit's 400 before the
	// schema is compiled, even one that does not compile.
	deep = strings.Repeat(`{"a":`, 33) + `"hunter2"` + strings.Repeat("}", 33)
	w = e.do("POST", "/api/rills/router/9.0.0/validate", `{"config":`+deep+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.JSONEq(t, `{"error":"config nests objects and arrays more than 32 deep: not checked"}`, w.Body.String())
	w = e.do("POST", "/api/rills/router/9.0.0/validate", `{"config":`+tooMany+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.JSONEq(t, `{"error":"config holds more than 10000 values: not checked"}`, w.Body.String())
}

// TestValidateRillConfigTooCostly: a config inside every shape limit but
// too large to check against its schema (params.MaxCheckBytes) is
// answered 400 with the fixed message, as the other limits are; a smaller
// one is checked.
func TestValidateRillConfigTooCostly(t *testing.T) {
	e := startRills(t)
	e.registry("starter")
	wide := routerDesc("1.0.0")
	names := make([]string, 100)
	for i := range names {
		names[i] = fmt.Sprintf(`"n%03d"`, i)
	}
	wide.ConfigSchema = json.RawMessage(`{"items":{"required":[` + strings.Join(names, ",") + `]}}`)
	e.images.add("router", "1.0.0", 'a', wide)
	w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	objects := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat(`{"k":"hunter2"},`, n), ",") + "]" }
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+objects(4900)+`}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.JSONEq(t, `{"error":"config is too large to check against this schema: not checked"}`, w.Body.String())
	w = e.do("POST", "/api/rills/router/1.0.0/validate", `{"config":`+objects(100)+`}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), `"valid":false`)
	require.NotContains(t, w.Body.String(), "hunter2")
}

// TestValidateRillConfigOneAtATime: two validations never run at the same
// time in one console, and a request waiting for its turn returns as soon
// as its context ends. The API's validateConfig is replaced by a hook
// that blocks until released.
func TestValidateRillConfigOneAtATime(t *testing.T) {
	var running, most atomic.Int32
	entered, release := make(chan struct{}, 3), make(chan struct{})
	e := startRillsWith(t, func(c *Config) {
		c.validateConfig = func(schema, config []byte) ([]params.ConfigError, error) {
			n := running.Add(1)
			defer running.Add(-1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			entered <- struct{}{}
			<-release
			return params.ValidateConfig(schema, config)
		}
	})
	e.registry("starter")
	e.images.add("router", "1.0.0", 'a', routerDesc("1.0.0"))
	w := e.do("POST", "/api/rills/install", `{"registry":"starter","repository":"router","tag":"1.0.0"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	validate := func(ctx context.Context) <-chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- serve(e.h, newRequest("POST", "/api/rills/router/1.0.0/validate", `{"config":{"url":"x"}}`).WithContext(ctx))
		}()
		return done
	}
	first := validate(t.Context())
	<-entered
	second := validate(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	third := validate(ctx)
	select {
	case <-entered:
		t.Fatal("a second validation started while the first ran")
	case <-time.After(300 * time.Millisecond):
	}

	// The third gives up when its context ends, without an answer.
	cancel()
	select {
	case w := <-third:
		require.Empty(t, w.Body.String())
	case <-time.After(2 * time.Second):
		t.Fatal("a cancelled request kept waiting")
	}

	release <- struct{}{}
	require.Equal(t, http.StatusOK, (<-first).Code)
	<-entered // the second's turn
	release <- struct{}{}
	w = <-second
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"valid":true,"errors":[]}`, w.Body.String())
	require.Equal(t, int32(1), most.Load())
	require.Empty(t, entered, "the cancelled request never validated")
}
