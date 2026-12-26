//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// What TestRillPipelineE2E makes: a RillRegistry on the kind cluster's
// local registry, and a Project whose Pipeline runs two of its rills.
const (
	rillsRegistry    = "kind-local"
	rillsProject     = "rills-e2e"
	rillsEnvironment = "dev"
	rillsNamespace   = rillsProject + "-" + rillsEnvironment
	rillsPipeline    = "random-devnull"
	// rillsRegistryFile, under the module root, holds the local
	// registry's address in the cluster; make kind-up writes it.
	rillsRegistryFile = "bin/kind-registry"
	// rillsRunWait bounds the Run reaching a final phase: two small
	// images pulled from the local registry and 1000 lines.
	rillsRunWait = 5 * time.Minute
)

// rillsUnderTest are the rills make kind-up pushes to the local registry.
var rillsUnderTest = []string{"devnull", "random"}

// TestRillPipelineE2E: the rills devnull and random, pushed by make kind-up
// to the kind cluster's local registry, are found by a scan through the
// console's API and installed through it; a Pipeline random → devnull of
// rill nodes is written through the console's PUT of a Bundle object and
// judged valid; a Run of it Succeeds, its nodes frozen to the images the
// install pinned.
func TestRillPipelineE2E(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(cluster.root, rillsRegistryFile))
	require.NoError(t, err, "the local registry's address: run make kind-up")
	regHost := strings.TrimSpace(string(raw))
	require.NotEmpty(t, regHost, "%s is empty: run make kind-up", rillsRegistryFile)
	regURL := regHost + "/rills"

	removeRillsLeftovers(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, rillsProject, rillsEnvironment)
		}
		deleteNamedProject(t, rillsProject, rillsNamespace)
		removeRillsLeftovers(t)
	})

	c := openConsole(t)

	// 1. The registry.
	code, body := c.call(http.MethodPut, "api/registries/"+rillsRegistry, map[string]any{"url": regURL, "insecure": true})
	require.Contains(t, []int{http.StatusCreated, http.StatusOK}, code, "PUT api/registries/%s: %s", rillsRegistry, body)

	// 2. The scan, waited for.
	code, body = c.call(http.MethodPost, "api/registries/"+rillsRegistry+"/scan?wait=1", struct{}{})
	require.Equal(t, http.StatusOK, code, "scan: %s", body)
	var scan struct {
		Candidates []struct {
			Repository string `json:"repository"`
			Tag        string `json:"tag"`
			Version    string `json:"version"`
			Name       string `json:"name"`
			Category   string `json:"category"`
			Problem    string `json:"problem"`
		} `json:"candidates"`
	}
	require.NoError(t, json.Unmarshal(body, &scan), "scan: %s", body)
	tags := map[string]string{}
	for _, cd := range scan.Candidates {
		require.Empty(t, cd.Problem, "candidate %s:%s", cd.Repository, cd.Tag)
		tags[cd.Repository] = cd.Tag
		t.Logf("scan: %s:%s is rill %s %s (%s)", cd.Repository, cd.Tag, cd.Name, cd.Version, cd.Category)
	}
	for _, r := range rillsUnderTest {
		require.NotEmpty(t, tags[r], "the scan found %s: %s", r, body)
	}

	// 3. Install both.
	versions := map[string]string{}
	for _, r := range rillsUnderTest {
		code, body := c.call(http.MethodPost, "api/rills/install", map[string]string{
			"registry": rillsRegistry, "repository": r, "tag": tags[r],
		})
		require.Equal(t, http.StatusOK, code, "install %s:%s: %s", r, tags[r], body)
		var got struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		}
		require.NoError(t, json.Unmarshal(body, &got))
		require.Equal(t, r, got.Name)
		versions[r] = got.Version
	}
	pinned := map[string]string{}
	for _, r := range rillsUnderTest {
		var rl v1.Rill
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: r}, &rl))
		require.Equal(t, rillsRegistry, rl.Spec.Registry)
		require.Len(t, rl.Spec.Versions, 1)
		require.True(t, strings.HasPrefix(rl.Spec.Versions[0].Image, regURL+"/"+r+"@sha256:"), "pinned image %s", rl.Spec.Versions[0].Image)
		pinned[r] = rl.Spec.Versions[0].Image
	}

	// 4. The Project, Ready.
	code, body = c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         rillsProject,
		"environments": []map[string]string{{"name": rillsEnvironment}},
	})
	require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
	envPath := "api/envs/" + rillsProject + "/" + rillsEnvironment
	waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		if code != http.StatusOK {
			return false
		}
		var env consoleEnvView
		require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
		return env.Phase == string(v1.EnvironmentReady)
	})

	// 5. The Pipeline of rill nodes, through PUT of the Bundle object.
	pl := v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: rillsPipeline},
		Spec: v1.PipelineSpec{
			Nodes: []v1.Node{
				{ID: "gen", Rill: "random@" + versions["random"],
					Config: &apiextensionsv1.JSON{Raw: []byte(`{"mode":"lines","count":1000}`)}},
				{ID: "sink", Rill: "devnull@" + versions["devnull"]},
			},
			Edges: []v1.Edge{{From: "gen", Port: pipeline.DefaultPort, To: "sink"}},
		},
	}
	objPath := envPath + "/bundle/pipeline/" + rillsPipeline + "?wait=60"
	var written struct {
		Applied      bool   `json:"applied"`
		Message      string `json:"message"`
		Valid        *bool  `json:"valid"`
		ValidMessage string `json:"validMessage"`
	}
	waitFor(t, bundleAppliedWait, "PUT "+objPath+" to be applied and valid", func() bool {
		code, body := c.call(http.MethodPut, objPath, pl)
		if code == http.StatusConflict || code == http.StatusGatewayTimeout { // the Bundle not there yet, or slow
			t.Logf("PUT %s: %d %s; retrying", objPath, code, body)
			return false
		}
		require.Equal(t, http.StatusOK, code, "PUT %s: %s", objPath, body)
		require.NoError(t, json.Unmarshal(body, &written), "PUT %s: %s", objPath, body)
		return true
	})
	require.True(t, written.Applied, "applied: %s", written.Message)
	require.NotNil(t, written.Valid, "the operator's verdict")
	require.True(t, *written.Valid, "valid: %s", written.ValidMessage)
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, rillsNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	// 6. A Run, Succeeded.
	code, body = c.call(http.MethodPost, envPath+"/runs", map[string]string{"pipeline": rillsPipeline})
	require.Equal(t, http.StatusCreated, code, "POST %s/runs: %s", envPath, body)
	var started struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(body, &started))
	require.NotEmpty(t, started.Name)
	t.Logf("started run %s/%s through the console", rillsNamespace, started.Name)
	t.Cleanup(func() {
		if t.Failed() {
			var r v1.Run
			if err := cluster.c.Get(context.Background(), types.NamespacedName{Namespace: rillsNamespace, Name: started.Name}, &r); err == nil {
				dump(t, &r)
			}
		}
	})
	var run v1.Run
	waitFor(t, rillsRunWait, "run "+started.Name+" to finish", func() bool {
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: rillsNamespace, Name: started.Name}, &run))
		return run.Status.Phase == v1.RunSucceeded || run.Status.Phase == v1.RunFailed
	})
	require.Equal(t, v1.RunSucceeded, run.Status.Phase, "run %s: %s", started.Name, run.Status.Message)
	frozen := map[string]v1.ResolvedNode{}
	for _, n := range run.Status.Resolved {
		frozen[n.ID] = n
	}
	require.Equal(t, pinned["random"], frozen["gen"].Image)
	require.Equal(t, "random@"+versions["random"], frozen["gen"].Rill)
	require.Equal(t, pinned["devnull"], frozen["sink"].Image)
	require.Equal(t, "devnull@"+versions["devnull"], frozen["sink"].Rill)
}

// openConsole runs runnel console against the kind cluster until the test
// ends and returns a client holding the session its link opened.
func openConsole(t *testing.T) *consoleClient {
	t.Helper()
	cctx, cancel := context.WithCancel(context.Background())
	out := &syncBuffer{}
	done := make(chan error, 1)
	go func() {
		done <- consolecli.Run(cctx, consolecli.Options{Kubeconfig: cluster.kubeconfig, Context: KubeContext, Port: 0}, out)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("runnel console: %v", err)
			}
		case <-time.After(consoleStopWait):
			t.Errorf("runnel console still running %v after its context ended", consoleStopWait)
		}
	})

	var link, port string
	deadline := time.Now().Add(consoleStartWait)
	for {
		if m := consoleLinkRE.FindStringSubmatch(out.String()); m != nil {
			link, port = m[1], m[2]
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runnel console printed no link within %v; output:\n%s", consoleStartWait, out.String())
		}
		time.Sleep(200 * time.Millisecond)
	}
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	hc := &http.Client{Jar: jar, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx(t), http.MethodGet, link, nil)
	require.NoError(t, err)
	req.Header.Set("Sec-Fetch-Site", "none")
	resp, err := hc.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusSeeOther, resp.StatusCode, "opening the console's link")
	base, err := url.Parse("http://127.0.0.1:" + port + "/")
	require.NoError(t, err)
	return &consoleClient{t: t, base: base, origin: "http://127.0.0.1:" + port, hc: hc}
}

// removeRillsLeftovers deletes the rills under test and the registry of
// TestRillPipelineE2E, left by an earlier run or by this one.
func removeRillsLeftovers(t *testing.T) {
	removeRegistryRills(t, rillsRegistry, rillsUnderTest)
}

// removeRegistryRills deletes the rills named and then the registry. A
// rill of one of the names from another registry is not the caller's: the
// test fails rather than delete it. It may run at cleanup, where t's
// context has ended, so it uses its own.
func removeRegistryRills(t *testing.T, registry string, rills []string) {
	t.Helper()
	bg := context.Background()
	for _, r := range rills {
		var rl v1.Rill
		err := cluster.c.Get(bg, types.NamespacedName{Name: r}, &rl)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			t.Errorf("read rill %s: %v", r, err)
			continue
		case rl.Spec.Registry != registry:
			t.Errorf("rill %s exists from registry %s, not %s: remove it before this test", r, rl.Spec.Registry, registry)
			continue
		}
		if err := cluster.c.Delete(bg, &rl); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("delete rill %s: %v", r, err)
		}
	}
	reg := &v1.RillRegistry{ObjectMeta: metav1.ObjectMeta{Name: registry}}
	if err := cluster.c.Delete(bg, reg); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("delete registry %s: %v", registry, err)
	}
}
