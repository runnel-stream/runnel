//go:build kind

package kind

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// TestMain refuses to run unless bin/kind-kubeconfig passes Guard: the
// developer machine's default context is a real cluster.
func TestMain(m *testing.M) {
	e, err := setup()
	if err != nil {
		fmt.Fprintln(os.Stderr, "kind tests refuse to run:", err)
		os.Exit(1)
	}
	cluster = e
	if err := e.restoreManifestScale(); err != nil {
		fmt.Fprintln(os.Stderr, "kind tests: restoring the system Deployments:", err)
		os.Exit(1)
	}
	code := m.Run()
	e.fwd.stop()
	_ = os.RemoveAll(e.home)
	os.Exit(code)
}

// requireSameBytes compares by length and SHA-256, so that a mismatch of
// large streams does not flood the log.
func requireSameBytes(t *testing.T, want, got []byte, what string) {
	t.Helper()
	require.Equal(t, len(want), len(got), "%s: length", what)
	require.Equal(t, sha256.Sum256(want), sha256.Sum256(got), "%s: sha256", what)
}

// TestThreeNodePlainImages (done-criterion 1): busybox nodes seq → tr →
// cat, all declared inline. The run succeeds, cat's stream is the locally
// computed bytes, status shows every port sealed with its length, and each
// of the three pods has the shim-install init container.
func TestThreeNodePlainImages(t *testing.T) {
	ns := newNamespace(t)
	nodes := []string{"seq", "tr", "cat"}
	run := startRun(t, ns, "three", chain(nil,
		source("seq", busybox, v1.RecoveryReplay, "seq", "1", "200000"),
		sink("tr", busybox, v1.RecoveryReplay, "tr", "0-9", "a-j"),
		sink("cat", busybox, v1.RecoveryReplay, "cat"),
	), "", nil)
	r := waitFinished(t, run, 5*time.Minute)
	requirePhase(t, v1.RunSucceeded, r)

	want := SeqTr(200000)
	requireSameBytes(t, want, streamBytes(t, run, "tr", pipeline.DefaultPort), "tr's stream")
	requireSameBytes(t, want, streamBytes(t, run, "cat", pipeline.DefaultPort), "cat's stream")
	// seq writes as many bytes as tr, which maps one byte to one.
	require.Equal(t, uint64(len(want)), streamLen(t, run, "seq", pipeline.DefaultPort))
	for _, n := range nodes {
		require.True(t, sealed(t, run, n, pipeline.DefaultPort), "%s's stream sealed", n)
	}

	// Progress reaches status at most one interval after the run ended.
	r = waitRun(t, run, 30*time.Second, "every port sealed in status with its length", func(r *v1.Run) bool {
		for _, n := range nodes {
			p := portOf(r, n, pipeline.DefaultPort)
			if p == nil || !p.Sealed || p.Bytes != int64(len(want)) {
				return false
			}
		}
		return true
	})
	for _, n := range nodes {
		require.Equal(t, 1, attempt(r, n), n)
	}

	pods := runPods(t, run)
	require.Len(t, pods, 3)
	seen := map[string]bool{}
	for _, p := range pods {
		seen[p.Labels[names.LabelNode]] = true
		require.Len(t, p.Spec.InitContainers, 1, p.Name)
		require.Equal(t, names.ShimInitContainer, p.Spec.InitContainers[0].Name, p.Name)
		require.Equal(t, corev1.PodSucceeded, p.Status.Phase, p.Name)
	}
	require.Equal(t, map[string]bool{"seq": true, "tr": true, "cat": true}, seen)
}

// TestParams: parameters reach a node as data, never as script text: one
// through an env var, one as a whole argv element, one in the config file.
// The second case's value holds shell metacharacters and a $(...) sequence
// and must come out byte for byte.
func TestParams(t *testing.T) {
	const tricky = `a b; $(id) $HOME`
	for _, tc := range []struct {
		name   string
		params map[string]any
		word   string // what the script prints for $WORD
		n      string // what it prints for its argument
		config any    // the config file's content
	}{
		{name: "plain", params: map[string]any{"word": "hi", "n": 5}, word: "hi", n: "5", config: map[string]any{"n": 5}},
		{name: "metacharacters", params: map[string]any{"word": tricky, "n": tricky}, word: tricky, n: tricky,
			config: map[string]any{"n": tricky}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := newNamespace(t)
			n := source("say", busybox, v1.RecoveryReplay,
				"sh", "-c", `echo "$WORD"; echo "$1"; cat `+names.ConfigFile, "sh", "{{$.n}}")
			n.Env = []corev1.EnvVar{{Name: "WORD", Value: "{{$.word}}"}}
			n.Config = rawJSON(`{"n":"{{$.n}}"}`)
			params, err := json.Marshal(tc.params)
			require.NoError(t, err)
			run := startRun(t, ns, "params", v1.PipelineSpec{Nodes: []v1.Node{n}}, string(params), nil)
			r := waitFinished(t, run, 3*time.Minute)
			requirePhase(t, v1.RunSucceeded, r)

			out := streamBytes(t, run, "say", pipeline.DefaultPort)
			prefix := tc.word + "\n" + tc.n + "\n"
			require.True(t, bytes.HasPrefix(out, []byte(prefix)), "stream %q, want it to start with %q", out, prefix)
			wantConfig, err := json.Marshal(tc.config)
			require.NoError(t, err)
			require.JSONEq(t, string(wantConfig), string(out[len(prefix):]))
		})
	}
}

// TestDeniedNamespace: a Run in the system namespace fails at once, and no
// pod is created for it.
func TestDeniedNamespace(t *testing.T) {
	run := startRun(t, names.SystemNamespace, "denied-"+randHex(4), v1.PipelineSpec{Nodes: []v1.Node{
		source("say", busybox, v1.RecoveryReplay, "echo", "hi"),
	}}, "", nil)
	r := waitFinished(t, run, time.Minute)
	requirePhase(t, v1.RunFailed, r)
	require.Contains(t, r.Status.Message, "not allowed in namespace")
	// Give a wrongly started supervision pass time to show itself.
	time.Sleep(5 * time.Second)
	require.Empty(t, runPods(t, run))
}

// TestImageCannotBePulled: a node whose image the kubelet tries and fails
// to pull. While it waits, the node message shows the kubelet's reason;
// after the 20 s pull deadline of the kind overlay the run fails naming
// the image.
func TestImageCannotBePulled(t *testing.T) {
	const image = "localhost:1/none:none"
	ns := newNamespace(t)
	run := startRun(t, ns, "nopull", v1.PipelineSpec{Nodes: []v1.Node{
		source("ghost", image, v1.RecoveryReplay, "sh", "-c", "true"),
	}}, "", nil)
	var waiting []string
	r := waitRun(t, run, 3*time.Minute, "a terminal phase", func(r *v1.Run) bool {
		if n := nodeOf(r, "ghost"); n != nil && n.Message != "" &&
			(len(waiting) == 0 || waiting[len(waiting)-1] != n.Message) {
			waiting = append(waiting, n.Message)
		}
		return terminal(r)
	})
	t.Logf("node messages seen: %q", waiting)
	requirePhase(t, v1.RunFailed, r)
	require.Contains(t, r.Status.Message, image)
	require.True(t, containsAny(waiting, "ErrImagePull", "ImagePullBackOff"),
		"no node message showed the kubelet's pull failure: %q", waiting)
	waitNoPodRunning(t, run, time.Minute)
}

// containsAny reports whether any of msgs contains any of subs.
func containsAny(msgs []string, subs ...string) bool {
	for _, m := range msgs {
		for _, s := range subs {
			if strings.Contains(m, s) {
				return true
			}
		}
	}
	return false
}
