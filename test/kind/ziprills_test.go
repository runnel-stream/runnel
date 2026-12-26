//go:build kind

package kind

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// What TestZipRillsOnKind makes: the registry of TestRillPipelineE2E (the
// kind cluster's local registry), a namespace with the zip server
// (test/progs/zipserve) and a Project whose Pipelines run the zip rills.
const (
	zipProject     = "ziprills-e2e"
	zipEnvironment = "dev"
	zipNamespace   = zipProject + "-" + zipEnvironment
	// zipServeNamespace holds the zip server: a plain namespace, not an
	// environment.
	zipServeNamespace = "ziprills-e2e-serve"
	zipServeName      = "zipserve"
	zipServePort      = 8080
	// zipFaceRill is pushed only by make kind-up KIND_HEAVY=1.
	zipFaceRill = "face-landmarks"
	// zipRunWait bounds a Run reaching a final phase: the face-landmarks
	// image (about 670 MB) pulled from the local registry the first time.
	zipRunWait = 10 * time.Minute
)

// zipRills are the rills the test installs; zipFaceRill among them only
// when the scan finds it.
var zipRills = []string{"zip-list", "zip-read", "devnull", zipFaceRill}

// TestZipRillsOnKind: zip-list, zip-read and face-landmarks, pushed by make
// kind-up to the local registry, are installed through the console and run
// against a zip served inside the cluster over plain HTTP with range
// support (test/progs/zipserve: note.txt and clip.avi, a 2-second
// plain-colour Motion-JPEG clip).
//
//	(a) zip-list → devnull with match *.txt: one row, naming note.txt.
//	(b) zip-read (clip.avi) → face-landmarks → devnull: face-landmarks'
//	    last row is a summary with processed > 0 and withFace 0. Skipped
//	    when face-landmarks is not in the registry (make kind-up without
//	    KIND_HEAVY=1).
func TestZipRillsOnKind(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(cluster.root, rillsRegistryFile))
	require.NoError(t, err, "the local registry's address: run make kind-up")
	regHost := strings.TrimSpace(string(raw))
	require.NotEmpty(t, regHost, "%s is empty: run make kind-up", rillsRegistryFile)
	regURL := regHost + "/rills"

	deleteNamedProject(t, zipProject, zipNamespace)
	removeZipLeftovers(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, zipProject, zipEnvironment)
			out, _ := cluster.kubectl("-n", zipServeNamespace, "logs", zipServeName, "--tail", "50").CombinedOutput()
			t.Logf("zipserve's log:\n%s", out)
		}
		deleteNamedProject(t, zipProject, zipNamespace)
		removeZipLeftovers(t)
	})

	startZipServe(t)
	zipURL := fmt.Sprintf("http://%s.%s.svc:%d/a.zip", zipServeName, zipServeNamespace, zipServePort)

	c := openConsole(t)

	// 1. The registry and its scan.
	code, body := c.call(http.MethodPut, "api/registries/"+rillsRegistry, map[string]any{"url": regURL, "insecure": true})
	require.Contains(t, []int{http.StatusCreated, http.StatusOK}, code, "PUT api/registries/%s: %s", rillsRegistry, body)
	code, body = c.call(http.MethodPost, "api/registries/"+rillsRegistry+"/scan?wait=1", struct{}{})
	require.Equal(t, http.StatusOK, code, "scan: %s", body)
	var scan struct {
		Candidates []struct {
			Repository string `json:"repository"`
			Tag        string `json:"tag"`
			Problem    string `json:"problem"`
		} `json:"candidates"`
	}
	require.NoError(t, json.Unmarshal(body, &scan), "scan: %s", body)
	// tags holds every repository the scan listed; zipFaceRill may be
	// absent (make kind-up without KIND_HEAVY=1), but one that is listed
	// must have no problem.
	tags := map[string]string{}
	for _, cd := range scan.Candidates {
		for _, r := range zipRills {
			if cd.Repository == r {
				require.Empty(t, cd.Problem, "candidate %s:%s", cd.Repository, cd.Tag)
			}
		}
		tags[cd.Repository] = cd.Tag
	}
	for _, r := range zipRills {
		if r == zipFaceRill && tags[r] == "" {
			continue
		}
		require.NotEmpty(t, tags[r], "the scan found %s: %s", r, body)
	}

	// 2. Install them.
	versions := map[string]string{}
	for _, r := range zipRills {
		if tags[r] == "" {
			continue
		}
		code, body := c.call(http.MethodPost, "api/rills/install", map[string]string{
			"registry": rillsRegistry, "repository": r, "tag": tags[r],
		})
		require.Equal(t, http.StatusOK, code, "install %s:%s: %s", r, tags[r], body)
		var got struct {
			Version string `json:"version"`
		}
		require.NoError(t, json.Unmarshal(body, &got))
		versions[r] = got.Version
	}

	// 3. The Project, Ready.
	code, body = c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         zipProject,
		"environments": []map[string]string{{"name": zipEnvironment}},
	})
	require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
	envPath := "api/envs/" + zipProject + "/" + zipEnvironment
	waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		if code != http.StatusOK {
			return false
		}
		var env consoleEnvView
		require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
		return env.Phase == string(v1.EnvironmentReady)
	})

	t.Run("list", func(t *testing.T) {
		cfg, err := json.Marshal(map[string]string{"url": zipURL, "match": "*.txt"})
		require.NoError(t, err)
		run := runZipPipeline(t, c, envPath, "zip-list-devnull", v1.PipelineSpec{
			Nodes: []v1.Node{
				{ID: "list", Rill: "zip-list@" + versions["zip-list"], Config: &apiextensionsv1.JSON{Raw: cfg}},
				{ID: "sink", Rill: "devnull@" + versions["devnull"]},
			},
			Edges: []v1.Edge{{From: "list", Port: pipeline.DefaultPort, To: "sink"}},
		})
		rows := ndjsonRows(t, streamBytes(t, run, "list", pipeline.DefaultPort))
		require.Len(t, rows, 1, "zip-list's rows")
		var row struct {
			URL    string `json:"url"`
			Name   string `json:"name"`
			Size   int64  `json:"size"`
			Method string `json:"method"`
		}
		require.NoError(t, json.Unmarshal(rows[0], &row))
		require.Equal(t, zipURL, row.URL)
		require.Equal(t, "note.txt", row.Name)
		require.Equal(t, "deflate", row.Method)
		require.Positive(t, row.Size)
	})

	t.Run("face", func(t *testing.T) {
		if versions[zipFaceRill] == "" {
			t.Skipf("%s is not in the local registry: run make kind-up KIND_HEAVY=1", zipFaceRill)
		}
		cfg, err := json.Marshal(map[string]string{"url": zipURL, "member": "clip.avi"})
		require.NoError(t, err)
		run := runZipPipeline(t, c, envPath, "zip-read-face", v1.PipelineSpec{
			Nodes: []v1.Node{
				{ID: "read", Rill: "zip-read@" + versions["zip-read"], Config: &apiextensionsv1.JSON{Raw: cfg}},
				{ID: "face", Rill: zipFaceRill + "@" + versions[zipFaceRill]},
				{ID: "sink", Rill: "devnull@" + versions["devnull"]},
			},
			Edges: []v1.Edge{
				{From: "read", Port: pipeline.DefaultPort, To: "face"},
				{From: "face", Port: pipeline.DefaultPort, To: "sink"},
			},
		})
		clip := streamBytes(t, run, "read", pipeline.DefaultPort)
		require.True(t, bytes.HasPrefix(clip, []byte("RIFF")) && len(clip) > 12 && string(clip[8:12]) == "AVI ",
			"zip-read wrote the clip (%d bytes)", len(clip))
		rows := ndjsonRows(t, streamBytes(t, run, "face", pipeline.DefaultPort))
		require.NotEmpty(t, rows, "face-landmarks' rows")
		var last struct {
			Summary *struct {
				Frames    int `json:"frames"`
				Processed int `json:"processed"`
				WithFace  int `json:"withFace"`
			} `json:"summary"`
		}
		require.NoError(t, json.Unmarshal(rows[len(rows)-1], &last))
		require.NotNil(t, last.Summary, "the last row is a summary: %s", rows[len(rows)-1])
		t.Logf("face-landmarks: %d rows, summary %s", len(rows), rows[len(rows)-1])
		require.Positive(t, last.Summary.Processed)
		require.Zero(t, last.Summary.WithFace)
		require.Len(t, rows, last.Summary.Processed+1, "one row per processed frame, then the summary")
	})
}

// runZipPipeline writes the Pipeline through the console's PUT of a
// Bundle object, waits for it to be applied and valid, starts a Run of it
// and waits for it to Succeed.
func runZipPipeline(t *testing.T, c *consoleClient, envPath, name string, spec v1.PipelineSpec) *v1.Run {
	t.Helper()
	pl := v1.Pipeline{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       spec,
	}
	objPath := envPath + "/bundle/pipeline/" + name + "?wait=60"
	var written struct {
		Applied      bool   `json:"applied"`
		Message      string `json:"message"`
		Valid        *bool  `json:"valid"`
		ValidMessage string `json:"validMessage"`
	}
	waitFor(t, bundleAppliedWait, "PUT "+objPath+" to be applied and valid", func() bool {
		code, body := c.call(http.MethodPut, objPath, pl)
		if code == http.StatusConflict || code == http.StatusGatewayTimeout {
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
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, zipNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	code, body := c.call(http.MethodPost, envPath+"/runs", map[string]string{"pipeline": name})
	require.Equal(t, http.StatusCreated, code, "POST %s/runs: %s", envPath, body)
	var started struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(body, &started))
	require.NotEmpty(t, started.Name)
	t.Logf("started run %s/%s of %s", zipNamespace, started.Name, name)
	t.Cleanup(func() {
		if t.Failed() {
			var r v1.Run
			if err := cluster.c.Get(context.Background(), types.NamespacedName{Namespace: zipNamespace, Name: started.Name}, &r); err == nil {
				dump(t, &r)
			}
		}
	})
	var run v1.Run
	begun := time.Now()
	waitFor(t, zipRunWait, "run "+started.Name+" to finish", func() bool {
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: zipNamespace, Name: started.Name}, &run))
		return run.Status.Phase == v1.RunSucceeded || run.Status.Phase == v1.RunFailed
	})
	require.Equal(t, v1.RunSucceeded, run.Status.Phase, "run %s: %s", started.Name, run.Status.Message)
	t.Logf("run %s succeeded in %v", started.Name, time.Since(begun).Round(time.Second))
	return &run
}

// ndjsonRows splits b into its non-empty lines.
func ndjsonRows(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var rows [][]byte
	for _, l := range bytes.Split(b, []byte("\n")) {
		if len(bytes.TrimSpace(l)) > 0 {
			rows = append(rows, l)
		}
	}
	return rows
}

// startZipServe creates zipServeNamespace with the zipserve Pod and its
// Service, and waits until the Pod is Ready (its probe reads /a.zip).
func startZipServe(t *testing.T) {
	t.Helper()
	require.NoError(t, cluster.c.Create(ctx(t), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: zipServeNamespace}}))
	labels := map[string]string{names.LabelAppName: zipServeName}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: zipServeName, Namespace: zipServeNamespace, Labels: labels},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  ptr(false),
			TerminationGracePeriodSeconds: ptr(int64(5)),
			Containers: []corev1.Container{{
				Name: zipServeName, Image: testprogs,
				Command:   []string{"zipserve", "-listen", fmt.Sprintf(":%d", zipServePort)},
				Ports:     []corev1.ContainerPort{{ContainerPort: zipServePort}},
				Resources: smallResources(),
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
						Path: "/a.zip", Port: intstr.FromInt32(zipServePort)}},
					PeriodSeconds: 1,
				},
			}},
		},
	}
	require.NoError(t, cluster.c.Create(ctx(t), pod))
	require.NoError(t, cluster.c.Create(ctx(t), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: zipServeName, Namespace: zipServeNamespace},
		Spec: corev1.ServiceSpec{Selector: labels, Ports: []corev1.ServicePort{{
			Port: zipServePort, TargetPort: intstr.FromInt32(zipServePort)}}},
	}))
	waitForState(t, 2*time.Minute, "zipserve to be ready", func() (bool, string) {
		var p corev1.Pod
		require.NoError(t, cluster.c.Get(ctx(t), client.ObjectKeyFromObject(pod), &p))
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				return true, ""
			}
		}
		return false, fmt.Sprintf("phase %s %s", p.Status.Phase, p.Status.Message)
	})
}

// removeZipLeftovers deletes the zip server's namespace, the rills under
// test and the registry, left by an earlier run or by this one
// (removeRegistryRills).
func removeZipLeftovers(t *testing.T) {
	t.Helper()
	bg := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: zipServeNamespace}}
	if err := cluster.c.Delete(bg, ns); err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting namespace %s: %v", zipServeNamespace, err)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for !apierrors.IsNotFound(cluster.c.Get(bg, client.ObjectKeyFromObject(ns), &corev1.Namespace{})) {
		if time.Now().After(deadline) {
			t.Errorf("namespace %s still there 2m after its deletion", zipServeNamespace)
			break
		}
		time.Sleep(pollEvery)
	}
	removeRegistryRills(t, rillsRegistry, zipRills)
}
