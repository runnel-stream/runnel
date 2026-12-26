//go:build kind

package kind

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// The engine hardening end to end (make test-kind-hardening): the strict
// schema subset at install, x-sensitive config values masked in every
// history view, the shape limit on run params, and conditional Bundle
// object writes.

// What TestHardening makes: a RillRegistry on its own prefix of the kind
// cluster's local registry, two rill images the test builds and pushes
// there, and a Project in whose environment the runs and writes happen.
const (
	hardRegistry  = "kind-hardening"
	hardPrefix    = "hardening"
	hardProject   = "hardening-e2e"
	hardEnv       = "dev"
	hardNamespace = hardProject + "-" + hardEnv
	// hardPushHost is the local registry as the test (on the Docker host)
	// reaches it: make kind-up publishes it on 127.0.0.1:5001
	// (KIND_REGISTRY_PORT).
	hardPushHost = "127.0.0.1:5001"
	// hardLeak is a rill whose config field token is x-sensitive;
	// hardAnyOf one whose config schema uses anyOf, outside the subset.
	hardLeak    = "hardening-leak"
	hardAnyOf   = "hardening-anyof"
	hardVersion = "0.1.0"
	// hardPipeline is the Pipeline the conditional writes edit.
	hardPipeline = "hardening-match"
	// hardRunWait bounds a run that fails at its first attempt (or at
	// start): the rill image pulled from the local registry.
	hardRunWait = 3 * time.Minute
	// hardAnyOfRefusal is the subset's refusal of anyOf.
	hardAnyOfRefusal = `schema uses the keyword "anyOf", which is not allowed`
	// hardDepthRefusal is the operator's refusal of params nested 33 deep.
	hardDepthRefusal = "params nest objects and arrays more than 32 deep"
)

// hardLeakDescriptor is hardLeak's descriptor label: a source whose config
// holds token (x-sensitive) and mode (not).
var hardLeakDescriptor = `{"name":"` + hardLeak + `","version":"` + hardVersion + `","category":"source","recovery":"replay",
"title":"Hardening leak","description":"A rill whose token config field is sensitive.",
"configSchema":{"type":"object","additionalProperties":false,"properties":{
"token":{"type":"string","x-sensitive":true},"mode":{"type":"string"}}}}`

// hardAnyOfDescriptor is hardAnyOf's descriptor label: its config schema
// uses anyOf.
var hardAnyOfDescriptor = `{"name":"` + hardAnyOf + `","version":"` + hardVersion + `","category":"source","recovery":"replay",
"configSchema":{"type":"object","properties":{"n":{"anyOf":[{"type":"string"},{"type":"integer"}]}}}}`

// TestHardening: two rill images built by the test and pushed to the kind
// cluster's local registry, scanned and installed through the console:
// the one whose config schema uses anyOf is listed with the subset's
// refusal and not installed. Runs of the other, its node's command a
// program that cannot start, so that the run's failure message quotes
// it, and its sensitive config field holding the same text: the Run
// freezes the field's location, and the console's run view, the runs list
// and the stored record show *** in the config and in the message, for a
// literal value and for one rendered from a param (whose value then reads
// *** in params too). A Run whose params nest 33 deep fails at start with
// the limit's text, and the operator has not restarted. Two PUTs of a
// Bundle object with the same If-Match: the second is 412 with the
// current revision.
func TestHardening(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(cluster.root, rillsRegistryFile))
	require.NoError(t, err, "the local registry's address: run make kind-up")
	regHost := strings.TrimSpace(string(raw))
	require.NotEmpty(t, regHost, "%s is empty: run make kind-up", rillsRegistryFile)
	regURL := regHost + "/" + hardPrefix

	removeHardeningLeftovers(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, hardProject, hardEnv)
		}
		deleteNamedProject(t, hardProject, hardNamespace)
		removeHardeningLeftovers(t)
	})

	pushHardeningRill(t, hardLeak, hardLeakDescriptor)
	pushHardeningRill(t, hardAnyOf, hardAnyOfDescriptor)

	c := openConsole(t)

	// 1. The registry, scanned: the anyOf rill is listed with the
	// subset's refusal; install refuses it with the same text.
	code, body := c.call(http.MethodPut, "api/registries/"+hardRegistry, map[string]any{"url": regURL, "insecure": true})
	require.Contains(t, []int{http.StatusCreated, http.StatusOK}, code, "PUT api/registries/%s: %s", hardRegistry, body)
	code, body = c.call(http.MethodPost, "api/registries/"+hardRegistry+"/scan?wait=1", struct{}{})
	require.Equal(t, http.StatusOK, code, "scan: %s", body)
	var scan struct {
		Candidates []struct {
			Repository string `json:"repository"`
			Tag        string `json:"tag"`
			Problem    string `json:"problem"`
		} `json:"candidates"`
	}
	require.NoError(t, json.Unmarshal(body, &scan), "scan: %s", body)
	problems := map[string]string{}
	for _, cd := range scan.Candidates {
		problems[cd.Repository] = cd.Problem
		t.Logf("scan: %s:%s problem %q", cd.Repository, cd.Tag, cd.Problem)
	}
	require.Contains(t, problems, hardLeak, "the scan found %s: %s", hardLeak, body)
	require.Empty(t, problems[hardLeak], "candidate %s", hardLeak)
	require.Contains(t, problems, hardAnyOf, "the scan found %s: %s", hardAnyOf, body)
	require.Contains(t, problems[hardAnyOf], hardAnyOfRefusal, "candidate %s", hardAnyOf)

	code, body = c.call(http.MethodPost, "api/rills/install", map[string]string{
		"registry": hardRegistry, "repository": hardAnyOf, "tag": hardVersion,
	})
	require.NotEqual(t, http.StatusOK, code, "install %s: %s", hardAnyOf, body)
	var refusal struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &refusal), "install %s: %s", hardAnyOf, body)
	require.Contains(t, refusal.Error, hardAnyOfRefusal, "install %s", hardAnyOf)
	require.True(t, apierrors.IsNotFound(cluster.c.Get(ctx(t), types.NamespacedName{Name: hardAnyOf}, &v1.Rill{})),
		"rill %s exists after a refused install", hardAnyOf)

	code, body = c.call(http.MethodPost, "api/rills/install", map[string]string{
		"registry": hardRegistry, "repository": hardLeak, "tag": hardVersion,
	})
	require.Equal(t, http.StatusOK, code, "install %s: %s", hardLeak, body)

	// 2. The Project, Ready.
	code, body = c.call(http.MethodPost, "api/projects", map[string]any{
		"name":         hardProject,
		"environments": []map[string]string{{"name": hardEnv}},
	})
	require.Equal(t, http.StatusCreated, code, "POST api/projects: %s", body)
	envPath := "api/envs/" + hardProject + "/" + hardEnv
	waitFor(t, environmentReadyWait, "GET "+envPath+" to show phase Ready", func() bool {
		code, body := c.call(http.MethodGet, envPath, nil)
		if code != http.StatusOK {
			return false
		}
		var env consoleEnvView
		require.NoError(t, json.Unmarshal(body, &env), "GET %s: %s", envPath, body)
		return env.Phase == string(v1.EnvironmentReady)
	})
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, hardNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	t.Run("sensitive-literal", func(t *testing.T) {
		secret := "hardening-literal-" + randHex(8)
		leak := v1.Node{ID: "leak", Rill: hardLeak + "@" + hardVersion, Command: []string{secret},
			Config: rawJSON(`{"token":"` + secret + `","mode":"plain"}`)}
		run := startRun(t, hardNamespace, "leak-literal", v1.PipelineSpec{Nodes: []v1.Node{leak}}, "", nil)
		r := requireLeakFailed(t, run, secret)

		rec := hardRunView(t, c, string(r.UID))
		requireMaskedRecord(t, rec, secret)
		require.JSONEq(t, `{"token":"***","mode":"plain"}`, string(rec.PipelineSpec.Nodes[0].Config.Raw))

		// A row of the runs list holds no field that shows the command
		// or the spec, so no part of it may hold the literal.
		row, rowJSON := hardRunRow(t, c, string(r.UID))
		require.NotContains(t, string(rowJSON), secret, "the runs list's row")
		require.Contains(t, row.Message, "***", "the runs list's message")

		stored := hardStoredRecord(t, c, string(r.UID))
		require.NotContains(t, str(stored["message"]), secret, "the stored record's message")
		require.Contains(t, str(stored["message"]), "***", "the stored record's message")
		var spec v1.PipelineSpec
		require.NoError(t, json.Unmarshal([]byte(str(stored["pipelineSpec"])), &spec), "pipelineSpec %s", stored["pipelineSpec"])
		require.Len(t, spec.Nodes, 1)
		require.JSONEq(t, `{"token":"***","mode":"plain"}`, string(spec.Nodes[0].Config.Raw))
	})

	t.Run("sensitive-param", func(t *testing.T) {
		// The secret reaches the config and the command only through the
		// param tok: no view may hold it anywhere.
		tok := randHex(12)
		leak := v1.Node{ID: "leak", Rill: hardLeak + "@" + hardVersion, Command: []string{"leak-{{$.tok}}"},
			Config: rawJSON(`{"token":"leak-{{$.tok}}","mode":"plain"}`)}
		run := startRun(t, hardNamespace, "leak-param", v1.PipelineSpec{Nodes: []v1.Node{leak}}, `{"tok":"`+tok+`"}`, nil)
		r := requireLeakFailed(t, run, "leak-"+tok)
		uid := string(r.UID)

		code, body := c.call(http.MethodGet, envPath+"/runs/"+uid, nil)
		require.Equal(t, http.StatusOK, code, "GET run %s: %s", uid, body)
		require.NotContains(t, string(body), tok, "GET run %s", uid)
		var rec history.Record
		require.NoError(t, json.Unmarshal(body, &rec), "GET run %s: %s", uid, body)
		requireMaskedRecord(t, &rec, tok)
		require.JSONEq(t, `{"tok":"***"}`, string(rec.Params))
		require.JSONEq(t, `{"token":"***","mode":"plain"}`, string(rec.PipelineSpec.Nodes[0].Config.Raw))

		row, rowJSON := hardRunRow(t, c, uid)
		require.NotContains(t, string(rowJSON), tok, "the runs list's row")
		require.Contains(t, row.Message, "***", "the runs list's message")

		stored := hardStoredRecord(t, c, uid)
		storedJSON, err := json.Marshal(stored)
		require.NoError(t, err)
		require.NotContains(t, string(storedJSON), tok, "the stored record")
		require.Contains(t, str(stored["message"]), "***", "the stored record's message")
	})

	t.Run("deep-params", func(t *testing.T) {
		before := operatorContainers(t)
		require.NotEmpty(t, before, "no operator pod")
		deep := strings.Repeat(`{"a":`, 33) + "1" + strings.Repeat("}", 33)
		ns := newNamespace(t)
		run := startRun(t, ns, "deep-params", v1.PipelineSpec{Nodes: []v1.Node{
			source("say", busybox, v1.RecoveryReplay, "true"),
		}}, deep, nil)
		r := waitFinished(t, run, hardRunWait)
		requirePhase(t, v1.RunFailed, r)
		require.Contains(t, r.Status.Message, hardDepthRefusal)
		require.Empty(t, runPods(t, run), "pods of a run refused at start")
		require.Equal(t, before, operatorContainers(t), "operator pods and their restarts")
	})

	t.Run("if-match", func(t *testing.T) {
		objPath := envPath + "/bundle/pipeline/" + hardPipeline
		pipelineObj := func(word string) v1.Pipeline {
			return v1.Pipeline{
				TypeMeta:   metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "Pipeline"},
				ObjectMeta: metav1.ObjectMeta{Name: hardPipeline},
				Spec:       v1.PipelineSpec{Nodes: []v1.Node{source("say", busybox, v1.RecoveryReplay, "echo", word)}},
			}
		}
		var first writeAnswer
		waitFor(t, bundleAppliedWait, "PUT "+objPath+" to be accepted", func() bool {
			code, h, body := hardCall(t, c, http.MethodPut, objPath, pipelineObj("one"), nil)
			if code == http.StatusConflict { // the Bundle not there yet
				t.Logf("PUT %s: %d %s; retrying", objPath, code, body)
				return false
			}
			first = requireWritten(t, code, h, body)
			return true
		})

		// A create of the same name is refused.
		code, _, body := hardCall(t, c, http.MethodPut, objPath, pipelineObj("again"), http.Header{"If-None-Match": {"*"}})
		require.Equal(t, http.StatusPreconditionFailed, code, "PUT If-None-Match: *: %s", body)
		var exists struct {
			Message        string `json:"message"`
			ObjectRevision string `json:"objectRevision"`
		}
		require.NoError(t, json.Unmarshal(body, &exists), "412: %s", body)
		require.Equal(t, "Pipeline "+hardPipeline+" already exists", exists.Message)
		require.Equal(t, first.ObjectRevision, exists.ObjectRevision, "the create's refusal carries the stored revision")

		// Two writes against the same revision: the first is written,
		// the second refused with the revision the first left.
		ifMatch := http.Header{"If-Match": {`"` + first.ObjectRevision + `"`}}
		code, h, body := hardCall(t, c, http.MethodPut, objPath, pipelineObj("two"), ifMatch)
		second := requireWritten(t, code, h, body)
		require.NotEqual(t, first.ObjectRevision, second.ObjectRevision)

		code, _, body = hardCall(t, c, http.MethodPut, objPath, pipelineObj("three"), ifMatch)
		require.Equal(t, http.StatusPreconditionFailed, code, "second PUT with the same If-Match: %s", body)
		var refused struct {
			Error          string `json:"error"`
			Message        string `json:"message"`
			ObjectRevision string `json:"objectRevision"`
		}
		require.NoError(t, json.Unmarshal(body, &refused), "412: %s", body)
		require.Equal(t, "Pipeline "+hardPipeline+" was changed since it was read", refused.Message)
		require.Equal(t, refused.Message, refused.Error)
		require.Equal(t, second.ObjectRevision, refused.ObjectRevision)

		// The stored object is the first write's.
		code, h, body = hardCall(t, c, http.MethodGet, envPath+"/pipelines/"+hardPipeline, nil, nil)
		require.Equal(t, http.StatusOK, code, "GET pipeline %s: %s", hardPipeline, body)
		require.Equal(t, `"`+second.ObjectRevision+`"`, h.Get("ETag"))
		require.Contains(t, string(body), `"two"`)
		require.NotContains(t, string(body), `"three"`)
	})
}

// requireLeakFailed waits for run, a run of hardLeak whose command is
// text, to fail, and checks what the operator froze and wrote: the Run's
// message quotes text (the program could not start), which makes the
// masking checks that follow meaningful, and the node's sensitive config
// location is /token.
func requireLeakFailed(t *testing.T, run *v1.Run, text string) *v1.Run {
	t.Helper()
	r := waitFinished(t, run, hardRunWait)
	requirePhase(t, v1.RunFailed, r)
	require.Contains(t, r.Status.Message, text, "the Run's own message quotes the command (Run.status is not masked)")
	require.Len(t, r.Status.Resolved, 1)
	require.Equal(t, []string{"/token"}, r.Status.Resolved[0].SensitiveConfig)
	t.Logf("run %s/%s failed: %s", r.Namespace, r.Name, r.Status.Message)
	return r
}

// requireMaskedRecord checks the message and every node failure of rec:
// none quotes secret, and the message shows *** in its place.
func requireMaskedRecord(t *testing.T, rec *history.Record, secret string) {
	t.Helper()
	require.Equal(t, history.PhaseFailed, rec.Phase)
	require.NotContains(t, rec.Message, secret, "message")
	require.Contains(t, rec.Message, "***", "message")
	for _, n := range rec.Nodes {
		if n.LastFailure != nil {
			require.NotContains(t, n.LastFailure.Message, secret, "node %s's last failure", n.ID)
		}
	}
	require.NotNil(t, rec.PipelineSpec)
	require.Len(t, rec.PipelineSpec.Nodes, 1)
}

// hardRunView is run uid as the console's run view (GET .../runs/{run})
// shows it.
func hardRunView(t *testing.T, c *consoleClient, uid string) *history.Record {
	t.Helper()
	path := "api/envs/" + hardProject + "/" + hardEnv + "/runs/" + uid
	code, body := c.call(http.MethodGet, path, nil)
	require.Equal(t, http.StatusOK, code, "GET %s: %s", path, body)
	var rec history.Record
	require.NoError(t, json.Unmarshal(body, &rec), "GET %s: %s", path, body)
	return &rec
}

// hardRunRow is run uid's row in GET api/runs?project=hardProject, waited
// for until it shows the run failed, decoded and as the list answered it.
func hardRunRow(t *testing.T, c *consoleClient, uid string) (hardRow, json.RawMessage) {
	t.Helper()
	var row hardRow
	var raw json.RawMessage
	waitFor(t, histMirrorWait, "run "+uid+" listed failed in GET api/runs", func() bool {
		code, body := c.call(http.MethodGet, "api/runs?project="+hardProject, nil)
		if code != http.StatusOK {
			t.Logf("GET api/runs: %d %s", code, body)
			return false
		}
		var list struct {
			Runs []json.RawMessage `json:"runs"`
		}
		require.NoError(t, json.Unmarshal(body, &list), "GET api/runs: %s", body)
		for _, rr := range list.Runs {
			var r hardRow
			require.NoError(t, json.Unmarshal(rr, &r), "GET api/runs row: %s", rr)
			if r.UID == uid && r.Phase == history.PhaseFailed {
				row, raw = r, rr
				return true
			}
		}
		return false
	})
	return row, raw
}

// hardRow is a row of GET api/runs, every field the list answers.
type hardRow struct {
	UID         string            `json:"uid"`
	Name        string            `json:"name"`
	Project     string            `json:"project"`
	Environment string            `json:"environment"`
	Pipeline    string            `json:"pipeline"`
	Phase       string            `json:"phase"`
	Message     string            `json:"message"`
	Summary     string            `json:"summary"`
	StartedBy   history.StartedBy `json:"startedBy"`
	Live        bool              `json:"live"`
}

// hardStoredRecord is the final record of run uid in the history (the
// runs table of the console's SQL), waited for.
func hardStoredRecord(t *testing.T, c *consoleClient, uid string) map[string]json.RawMessage {
	t.Helper()
	q := fmt.Sprintf(`SELECT * FROM runs WHERE uid = '%s'`, uid)
	var row map[string]json.RawMessage
	waitFor(t, histMirrorWait, "the final record of run "+uid, func() bool {
		row = c.sql(q).row()
		return row != nil && str(row["final"]) == "true"
	})
	return row
}

// writeAnswer is what the test reads of a PUT of a Bundle object.
type writeAnswer struct {
	ObjectRevision string `json:"objectRevision"`
}

// requireWritten checks a PUT's answer: written (202, or 200 when
// waited), its objectRevision 16 hex digits and the same as its ETag.
func requireWritten(t *testing.T, code int, h http.Header, body []byte) writeAnswer {
	t.Helper()
	require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, code, "PUT: %s", body)
	var a writeAnswer
	require.NoError(t, json.Unmarshal(body, &a), "PUT: %s", body)
	require.Regexp(t, `^[0-9a-f]{16}$`, a.ObjectRevision, "PUT: %s", body)
	require.Equal(t, `"`+a.ObjectRevision+`"`, h.Get("ETag"), "PUT: %s", body)
	return a
}

// hardCall sends method path through the console as consoleClient.call
// does, with header added, and returns the status, the answer's header
// and its body.
func hardCall(t *testing.T, c *consoleClient, method, path string, body any, header http.Header) (int, http.Header, []byte) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		rd = bytes.NewReader(b)
	}
	u := c.base.ResolveReference(&url.URL{Path: path})
	cctx, cancel := context.WithTimeout(ctx(t), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, method, u.String(), rd)
	require.NoError(t, err)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	if method != http.MethodGet {
		req.Header.Set("Origin", c.origin)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, vs := range header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	resp, err := c.hc.Do(req)
	require.NoError(t, err, "%s %s", method, path)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err, "%s %s: reading the body", method, path)
	return resp.StatusCode, resp.Header, b
}

// operatorContainers maps each operator pod's UID to its containers'
// restarts.
func operatorContainers(t *testing.T) map[types.UID]int32 {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace),
		client.MatchingLabels{appLabel: operatorApp}))
	out := map[types.UID]int32{}
	for _, p := range pods.Items {
		var n int32
		for _, cs := range p.Status.ContainerStatuses {
			n += cs.RestartCount
		}
		out[p.UID] = n
	}
	return out
}

// pushHardeningRill builds an image for the kind nodes' platform with
// descriptor as its descriptor label and pushes it to the local registry
// as hardPrefix/repo:hardVersion. Its one layer holds random bytes: the
// runs give the node a command that cannot start, so nothing of the image
// is run.
func pushHardeningRill(t *testing.T, repo, descriptor string) {
	t.Helper()
	var nodes corev1.NodeList
	require.NoError(t, cluster.c.List(ctx(t), &nodes))
	require.NotEmpty(t, nodes.Items)
	arch := nodes.Items[0].Status.NodeInfo.Architecture
	img, err := random.Image(256, 1)
	require.NoError(t, err)
	cf, err := img.ConfigFile()
	require.NoError(t, err)
	cf = cf.DeepCopy()
	cf.OS, cf.Architecture = "linux", arch
	cf.Config.Entrypoint = []string{"/" + repo}
	cf.Config.User = "65532:65532"
	cf.Config.Labels = map[string]string{names.DescriptorLabel: descriptor}
	img, err = mutate.ConfigFile(img, cf)
	require.NoError(t, err)
	ref, err := name.ParseReference(hardPushHost+"/"+hardPrefix+"/"+repo+":"+hardVersion, name.Insecure)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, img, remote.WithContext(ctx(t))), "push %s", ref)
	t.Logf("pushed %s (linux/%s)", ref, arch)
}

// removeHardeningLeftovers deletes the rills and the registry of
// TestHardening, left by an earlier run or by this one, and its Project
// left by a killed run. A rill of the same name from another registry is
// not the test's: the test fails rather than delete it.
func removeHardeningLeftovers(t *testing.T) {
	removeRegistryRills(t, hardRegistry, []string{hardLeak, hardAnyOf})
	bg := context.Background()
	// It may run at cleanup, where t's context has ended.
	projectGone := apierrors.IsNotFound(cluster.c.Get(bg, types.NamespacedName{Name: hardProject}, &v1.Project{}))
	nsGone := apierrors.IsNotFound(cluster.c.Get(bg, types.NamespacedName{Name: hardNamespace}, &corev1.Namespace{}))
	if !projectGone || !nsGone {
		t.Logf("removing project %s left by an earlier run", hardProject)
		deleteNamedProject(t, hardProject, hardNamespace)
	}
}
