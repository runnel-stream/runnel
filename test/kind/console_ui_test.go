//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// consoleScriptRE finds the built index's module script: a hashed file
// under assets/, named relatively.
var consoleScriptRE = regexp.MustCompile(`<script[^>]*\ssrc="(\./assets/[^"/]+-[A-Za-z0-9_-]{6,}\.js)"`)

// TestConsoleUIServed: through runnel console, its port-forward and the
// console's loopback listener (the path a browser takes), / is the built
// UI, its hashed script loads with the immutable cache header, and the
// API still answers beside it.
func TestConsoleUIServed(t *testing.T) {
	c := openConsole(t)

	code, body := c.call(http.MethodGet, "", nil)
	require.Equal(t, http.StatusOK, code, "GET /: %s", body)
	index := string(body)
	require.Contains(t, index, `<div id="root">`, "GET / is not the built UI (placeholder?): %s", index)
	m := consoleScriptRE.FindStringSubmatch(index)
	require.NotNil(t, m, "GET /: no hashed script in %s", index)

	cctx := ctx(t)
	resp := c.do(cctx, http.MethodGet, m[1], nil)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "GET %s", m[1])
	require.Equal(t, "public, max-age=31536000, immutable", resp.Header.Get("Cache-Control"), "GET %s", m[1])
	require.Equal(t, "text/javascript; charset=utf-8", resp.Header.Get("Content-Type"), "GET %s", m[1])

	code, body = c.call(http.MethodGet, "api/ping", nil)
	require.Equal(t, http.StatusOK, code, "GET api/ping: %s", body)
}

// What TestConsoleLayoutKept makes: a Project with one environment, and
// there a Pipeline written through the console's Bundle object route.
const (
	layoutProject     = "layout-e2e"
	layoutEnvironment = "dev"
	layoutNamespace   = layoutProject + "-" + layoutEnvironment
	layoutPipeline    = "seq-cat"
	// layoutRill is the rill the validate half installs from the kind
	// cluster's local registry when no installed rill has a config
	// schema: make kind-up pushes it there, and its schema requires mode.
	layoutRill = "random"
)

// TestConsoleLayoutKept: through runnel console (the path a browser
// takes), a Pipeline written with the canvas's layout annotation and then
// written again without it still holds the layout; written with the
// annotation {} it holds none. And POST api/rills/{name}/{version}/validate
// answers valid: false, with errors, for a config that breaks an installed
// rill's config schema.
func TestConsoleLayoutKept(t *testing.T) {
	c := openConsole(t)

	t.Run("layout", func(t *testing.T) {
		deleteNamedProject(t, layoutProject, layoutNamespace) // left by a killed run
		t.Cleanup(func() { deleteNamedProject(t, layoutProject, layoutNamespace) })

		code, body := c.call(http.MethodPost, "api/projects", map[string]any{
			"name":         layoutProject,
			"environments": []map[string]string{{"name": layoutEnvironment}},
		})
		require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
		envPath := "api/envs/" + layoutProject + "/" + layoutEnvironment
		waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
			code, body := c.call(http.MethodGet, envPath, nil)
			if code != http.StatusOK {
				return false
			}
			var env consoleEnvView
			require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
			return env.Phase == string(v1.EnvironmentReady)
		})

		objPath := envPath + "/bundle/pipeline/" + layoutPipeline + "?wait=60"
		getPath := envPath + "/pipelines/" + layoutPipeline
		put := func(annotations map[string]string) {
			t.Helper()
			pl := v1.Pipeline{
				TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
				ObjectMeta: metav1.ObjectMeta{Name: layoutPipeline, Annotations: annotations},
				Spec: chain(nil,
					source("seq", busybox, v1.RecoveryReplay, "seq", "1", "10"),
					sink("cat", busybox, v1.RecoveryReplay, "cat"),
				),
			}
			waitFor(t, bundleAppliedWait, "PUT "+objPath+" to be applied", func() bool {
				code, body := c.call(http.MethodPut, objPath, pl)
				if code == http.StatusConflict || code == http.StatusGatewayTimeout { // the Bundle not there yet, or slow
					t.Logf("PUT %s: %d %s; retrying", objPath, code, body)
					return false
				}
				require.Equal(t, http.StatusOK, code, "PUT %s: %s", objPath, body)
				var written struct {
					Applied bool   `json:"applied"`
					Message string `json:"message"`
				}
				require.NoError(t, json.Unmarshal(body, &written), "PUT %s: %s", objPath, body)
				require.True(t, written.Applied, "applied: %s", written.Message)
				return true
			})
		}
		storedLayout := func() (string, bool) {
			t.Helper()
			code, body := c.call(http.MethodGet, getPath, nil)
			require.Equal(t, http.StatusOK, code, "GET %s: %s", getPath, body)
			var got struct {
				Object v1.Pipeline `json:"object"`
			}
			require.NoError(t, json.Unmarshal(body, &got), "GET %s: %s", getPath, body)
			l, ok := got.Object.Annotations[names.AnnotationLayout]
			return l, ok
		}

		const layout = `{"seq":{"x":10,"y":20},"cat":{"x":300,"y":20.5}}`
		put(map[string]string{names.AnnotationLayout: layout})
		l, ok := storedLayout()
		require.True(t, ok, "the layout written with the Pipeline is stored")
		require.JSONEq(t, layout, l)

		put(nil)
		l, ok = storedLayout()
		require.True(t, ok, "a write without the annotation keeps the stored layout")
		require.JSONEq(t, layout, l)

		put(map[string]string{names.AnnotationLayout: "{}"})
		l, ok = storedLayout()
		require.False(t, ok, "a write of the annotation {} removes the layout; stored %q", l)
	})

	t.Run("validate", func(t *testing.T) {
		name, version, config := breakingConfig(t, c)
		path := "api/rills/" + name + "/" + version + "/validate"
		code, body := c.call(http.MethodPost, path, map[string]any{"config": config})
		require.Equal(t, http.StatusOK, code, "POST %s: %s", path, body)
		var got struct {
			Valid  bool `json:"valid"`
			Errors []struct {
				Path    string `json:"path"`
				Message string `json:"message"`
			} `json:"errors"`
		}
		require.NoError(t, json.Unmarshal(body, &got), "POST %s: %s", path, body)
		require.False(t, got.Valid, "POST %s with %v: %s", path, config, body)
		require.NotEmpty(t, got.Errors, "POST %s with %v: %s", path, config, body)
		t.Logf("%s@%s refuses %v: %s", name, version, config, body)
	})
}

// breakingConfig is an installed rill version with a config schema and a
// config that schema refuses: a required property left out, else a typed
// property of the wrong type. With no such rill installed it installs
// layoutRill from the kind cluster's local registry (removed again at the
// end), and skips when it cannot.
func breakingConfig(t *testing.T, c *consoleClient) (name, version string, config map[string]any) {
	t.Helper()
	type rillList []struct {
		Name  string `json:"name"`
		Ports []struct {
			Version         string `json:"version"`
			HasConfigSchema bool   `json:"hasConfigSchema"`
		} `json:"ports"`
	}
	find := func() (string, string, map[string]any, bool) {
		code, body := c.call(http.MethodGet, "api/rills", nil)
		require.Equal(t, http.StatusOK, code, "GET api/rills: %s", body)
		var list rillList
		require.NoError(t, json.Unmarshal(body, &list), "GET api/rills: %s", body)
		for _, r := range list {
			for _, p := range r.Ports {
				if !p.HasConfigSchema {
					continue
				}
				path := "api/rills/" + r.Name + "/" + p.Version
				code, body := c.call(http.MethodGet, path, nil)
				require.Equal(t, http.StatusOK, code, "GET %s: %s", path, body)
				var got struct {
					Descriptor struct {
						ConfigSchema json.RawMessage `json:"configSchema"`
					} `json:"descriptor"`
				}
				require.NoError(t, json.Unmarshal(body, &got), "GET %s: %s", path, body)
				if cfg, ok := refusedBy(got.Descriptor.ConfigSchema); ok {
					return r.Name, p.Version, cfg, true
				}
			}
		}
		return "", "", nil, false
	}
	if n, v, cfg, ok := find(); ok {
		return n, v, cfg
	}

	raw, err := os.ReadFile(filepath.Join(cluster.root, rillsRegistryFile))
	if err != nil || strings.TrimSpace(string(raw)) == "" {
		t.Skipf("no installed rill has a config schema this test can break, and there is no local registry to install %s from (%s: run make kind-up)", layoutRill, rillsRegistryFile)
	}
	var rl v1.Rill
	switch err := cluster.c.Get(ctx(t), types.NamespacedName{Name: layoutRill}, &rl); {
	case err == nil:
		t.Skipf("no installed rill has a config schema this test can break; rill %s is installed and not touched", layoutRill)
	case !apierrors.IsNotFound(err):
		require.NoError(t, err, "read rill %s", layoutRill)
	}
	// A registry of that name already there is used as it is.
	switch err := cluster.c.Get(ctx(t), types.NamespacedName{Name: rillsRegistry}, &v1.RillRegistry{}); {
	case apierrors.IsNotFound(err):
		regURL := strings.TrimSpace(string(raw)) + "/rills"
		code, body := c.call(http.MethodPut, "api/registries/"+rillsRegistry, map[string]any{"url": regURL, "insecure": true})
		require.Equal(t, http.StatusCreated, code, "PUT api/registries/%s: %s", rillsRegistry, body)
		t.Cleanup(func() {
			if err := cluster.c.Delete(context.Background(), &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: rillsRegistry}}); err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("delete registry %s: %v", rillsRegistry, err)
			}
		})
	case err != nil:
		require.NoError(t, err, "read registry %s", rillsRegistry)
	}
	code, body := c.call(http.MethodPost, "api/registries/"+rillsRegistry+"/scan?wait=1", struct{}{})
	require.Equal(t, http.StatusOK, code, "scan: %s", body)
	var scan struct {
		Candidates []struct {
			Repository string `json:"repository"`
			Tag        string `json:"tag"`
		} `json:"candidates"`
	}
	require.NoError(t, json.Unmarshal(body, &scan), "scan: %s", body)
	tag := ""
	for _, cd := range scan.Candidates {
		if cd.Repository == layoutRill {
			tag = cd.Tag
		}
	}
	require.NotEmpty(t, tag, "the scan found %s: %s", layoutRill, body)
	code, body = c.call(http.MethodPost, "api/rills/install", map[string]string{"registry": rillsRegistry, "repository": layoutRill, "tag": tag})
	require.Equal(t, http.StatusOK, code, "install %s:%s: %s", layoutRill, tag, body)
	t.Cleanup(func() {
		if err := cluster.c.Delete(context.Background(), &v1.Rill{ObjectMeta: metav1.ObjectMeta{Name: layoutRill}}); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete rill %s: %v", layoutRill, err)
		}
	})
	n, v, cfg, ok := find()
	require.True(t, ok, "rill %s installed, but no config of its schema could be built to break it", layoutRill)
	return n, v, cfg
}

// refusedBy is a config schema refuses: {} when the schema requires a
// property, else an object whose one typed property has a value of
// another type; false when the schema has neither.
func refusedBy(schema json.RawMessage) (map[string]any, bool) {
	var s struct {
		Required   []string `json:"required"`
		Properties map[string]struct {
			Type any `json:"type"`
		} `json:"properties"`
	}
	if json.Unmarshal(schema, &s) != nil {
		return nil, false
	}
	if len(s.Required) > 0 {
		return map[string]any{}, true
	}
	keys := make([]string, 0, len(s.Properties))
	for k := range s.Properties {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		typ, _ := s.Properties[k].Type.(string)
		switch typ {
		case "string":
			return map[string]any{k: 12345}, true
		case "number", "integer", "boolean", "object", "array":
			return map[string]any{k: "not a " + typ}, true
		}
	}
	return nil, false
}
