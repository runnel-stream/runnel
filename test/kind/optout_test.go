//go:build kind

package kind

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/credential"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/pki"
)

// The Project of TestCredentialOptOutOnKind and its default static
// Credential.
const (
	optoutProject    = "optout-e2e"
	optoutEnv        = "dev"
	optoutNamespace  = optoutProject + "-" + optoutEnv
	optoutCredential = "optout-e2e-token"
	optoutNode       = "src"
	// brokerPort is the broker's port (deploy/base).
	brokerPort = "8443"
	// optoutSecretWait bounds the garbage collector removing the Secret of
	// the deleted Credential.
	optoutSecretWait = time.Minute
)

// optoutScript prints what the program finds of a static credential: the
// digest of its token (never the token), the directory of the credentials
// and the broker token its shim would mint with. Then it holds the run
// live until the test has asked the broker (/tmp/go), 3 minutes at most.
var optoutScript = fmt.Sprintf(`f=%s/%s/token
if [ -e "$f" ]; then echo "token $(sha256sum <"$f" | cut -d' ' -f1)"; else echo "token none"; fi
if [ -e %s ]; then echo "credentials dir"; else echo "credentials none"; fi
if [ -e %s ]; then echo "broker token"; else echo "broker none"; fi
i=0
while [ ! -e /tmp/go ]; do
  i=$((i+1))
  [ $i -le 180 ] || { echo "nobody wrote /tmp/go" >&2; exit 1; }
  sleep 1
done`, names.CredentialsDir, optoutCredential, names.CredentialsDir, names.BrokerTokenPath)

// TestCredentialOptOutOnKind: in a project with a default static
// Credential, a node with an optional static need gets the default when it
// names no Credential: it is frozen in the Run, the program reads the
// token's file, and the mint is audited. The same node with
// credentials: {static: ""} succeeds without it: nothing is frozen, its pod
// has no credential wiring, the program finds no file, no mint is audited,
// and the broker refuses the pod with 403 while the run is live.
func TestCredentialOptOutOnKind(t *testing.T) {
	removeOptout(t) // of a killed earlier run
	require.False(t, t.Failed(), "leftovers of an earlier run")
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, optoutProject, optoutEnv)
			dumpBroker(t)
		}
		removeOptout(t)
	})

	// 1. The Project, its environment Ready, and its default Credential.
	require.NoError(t, cluster.c.Create(ctx(t), &v1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: optoutProject},
		Spec:       v1.ProjectSpec{Environments: []v1.Environment{{Name: optoutEnv, Mode: v1.EnvironmentAuto}}},
	}))
	waitFor(t, environmentReadyWait, "environment "+optoutNamespace+" to be Ready", func() bool {
		var cur v1.Project
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: optoutProject}, &cur))
		return slices.ContainsFunc(cur.Status.Environments, func(s v1.EnvironmentStatus) bool {
			return s.Name == optoutEnv && s.Phase == v1.EnvironmentReady
		})
	})
	cred := &v1.Credential{
		ObjectMeta: metav1.ObjectMeta{Name: optoutCredential},
		Spec: v1.CredentialSpec{Kind: pipeline.NeedStatic, Source: v1.CredentialSource{Type: credential.SourceStatic},
			Projects: []string{optoutProject}, DefaultFor: []string{optoutProject},
			SecretName: credential.SecretName(optoutCredential), Description: "credential opt-out end to end"},
	}
	require.NoError(t, cluster.c.Create(ctx(t), cred))
	token := randHex(16) // never logged; the program prints its digest
	digest := sha256.Sum256([]byte(token))
	material := map[string][]byte{"token": []byte(token)}
	require.NoError(t, credential.CheckMaterial(credential.SourceStatic, material))
	require.NoError(t, credential.WriteSecret(ctx(t), cluster.c, credential.NewSecret(cred, material)))
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, optoutNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))

	// 2. Both runs, live at once under the same default. The mint audit
	// outlives the test, so their names are new each time.
	start := func(name string, creds map[string]v1.CredentialName) *v1.Run {
		n := source(optoutNode, busybox, v1.RecoveryReplay, "sh", "-c", optoutScript)
		n.Needs = []v1.NodeNeed{{Kind: pipeline.NeedStatic, Name: "token", Optional: true}}
		n.Credentials = creds
		return startRun(t, optoutNamespace, name+"-"+randHex(3), v1.PipelineSpec{Nodes: []v1.Node{n}}, "", restarts(0))
	}
	given := start("default", nil)
	refused := start("refused", map[string]v1.CredentialName{pipeline.NeedStatic: ""})
	givenPod := waitLivePod(t, given, optoutNode, 1, 3*time.Minute)
	refusedPod := waitLivePod(t, refused, optoutNode, 1, 3*time.Minute)

	// 3. The choices frozen in the Runs, and the pods' wiring.
	frozen := func(run *v1.Run) []v1.ResolvedCredential {
		r := getRun(t, run)
		require.Len(t, r.Status.Resolved, 1)
		return r.Status.Resolved[0].Credentials
	}
	require.Equal(t, []v1.ResolvedCredential{{Kind: pipeline.NeedStatic, Credential: optoutCredential, Optional: true}}, frozen(given))
	require.Empty(t, frozen(refused), "credentials frozen for the node that refuses the default")
	var stored v1.Pipeline
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: optoutNamespace, Name: refused.Name}, &stored))
	require.Equal(t, map[string]v1.CredentialName{pipeline.NeedStatic: ""}, stored.Spec.Nodes[0].Credentials, "the empty name as stored")
	require.ElementsMatch(t, []string{names.EnvBrokerAddr, names.EnvCredentials, path.Dir(names.BrokerTokenPath), names.TokensDir, names.CredentialsDir},
		credentialWiring(givenPod))
	require.Empty(t, credentialWiring(refusedPod), "credential wiring of pod %s", refusedPod.Name)

	// 4. The broker, asked with a token bound to each live pod: it mints for
	// the one and refuses the other.
	code, _ := askBroker(t, givenPod)
	require.Equal(t, http.StatusOK, code, "the broker's answer to pod %s", givenPod.Name)
	code, reason := askBroker(t, refusedPod)
	require.Equal(t, http.StatusForbidden, code, "the broker's answer to pod %s: %s", refusedPod.Name, reason)
	wantReason := fmt.Sprintf("node %q has no static credential", optoutNode)
	require.Equal(t, wantReason, reason)

	// 5. Both succeed; what each program saw.
	for _, p := range []*corev1.Pod{givenPod, refusedPod} {
		out, err := cluster.kubectlOutput("-n", p.Namespace, "exec", p.Name, "-c", p.Spec.Containers[0].Name, "--", "touch", "/tmp/go")
		require.NoError(t, err, out)
	}
	requirePhase(t, v1.RunSucceeded, waitFinished(t, given, 3*time.Minute))
	requirePhase(t, v1.RunSucceeded, waitFinished(t, refused, 3*time.Minute))
	require.Equal(t, "token "+hex.EncodeToString(digest[:])+"\ncredentials dir\nbroker token\n",
		string(streamBytes(t, given, optoutNode, pipeline.DefaultPort)))
	require.Equal(t, "token none\ncredentials none\nbroker none\n",
		string(streamBytes(t, refused, optoutNode, pipeline.DefaultPort)))

	// 6. The audit: the shim's mint and the test's for the one; for the
	// other only the refusal the test provoked in step 4, whose arrival
	// also shows that the audit of that run has been read.
	c := openConsole(t)
	outcomes := func(run *v1.Run) []string {
		var out []string
		for _, row := range c.sql(fmt.Sprintf(`SELECT outcome FROM mints WHERE namespace = '%s' AND "run" = '%s' ORDER BY ts`, optoutNamespace, run.Name)).Rows {
			out = append(out, str(row[0]))
		}
		return out
	}
	var got []string
	waitFor(t, histMirrorWait, "the mints of run "+given.Name, func() bool {
		got = outcomes(given)
		return len(got) >= 2
	})
	require.Equal(t, []string{names.BrokerOutcomeOK, names.BrokerOutcomeOK}, got, "mints of run %s", given.Name)
	waitFor(t, histMirrorWait, "the refusal of run "+refused.Name, func() bool {
		got = outcomes(refused)
		return len(got) >= 1
	})
	require.Equal(t, []string{names.BrokerOutcomeRefused + ":" + wantReason}, got, "mints of run %s", refused.Name)
	t.Logf("run %s minted; run %s: %v", given.Name, refused.Name, got)
}

// credentialWiring lists the environment variables and mount paths pod's
// program container has for credentials.
func credentialWiring(pod *corev1.Pod) []string {
	var out []string
	c := pod.Spec.Containers[0]
	for _, e := range c.Env {
		if e.Name == names.EnvBrokerAddr || e.Name == names.EnvCredentials {
			out = append(out, e.Name)
		}
	}
	for _, m := range c.VolumeMounts {
		switch m.MountPath {
		case path.Dir(names.BrokerTokenPath), names.TokensDir, names.CredentialsDir:
			out = append(out, m.MountPath)
		}
	}
	return out
}

// askBroker asks the broker for a static credential as pod: with a token of
// its service account for the broker's audience, bound to it, as the
// kubelet projects one into the pod of a node with credentials. It returns
// the status and the refusal's text; a minted answer is not returned.
func askBroker(t *testing.T, pod *corev1.Pod) (int, string) {
	t.Helper()
	cmd := cluster.kubectl("-n", pod.Namespace, "create", "token", pod.Spec.ServiceAccountName, "--audience", names.BrokerAudience,
		"--bound-object-kind", "Pod", "--bound-object-name", pod.Name, "--bound-object-uid", string(pod.UID))
	var stderr strings.Builder
	cmd.Stderr = &stderr
	tok, err := cmd.Output()
	require.NoError(t, err, "kubectl create token for pod %s: %s", pod.Name, stderr.String())

	pool, err := pki.Pool(caBundle(t))
	require.NoError(t, err)
	pf, err := startPortForward(cluster, names.SystemNamespace, "svc/"+names.BrokerName, brokerPort)
	require.NoError(t, err)
	defer pf.stop()
	tr := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: names.BrokerName + "." + names.SystemNamespace + ".svc",
	}}
	defer tr.CloseIdleConnections()
	a := &readAPI{base: "https://127.0.0.1:" + strconv.Itoa(pf.port), client: &http.Client{Transport: tr, Timeout: apiTimeout}}
	code, _, body := a.send(t, http.MethodPost, strings.TrimSpace(string(tok)), "/v1/mint", []byte(`{"kind":"`+pipeline.NeedStatic+`"}`))
	if code == http.StatusOK {
		return code, ""
	}
	var e struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &e), "the broker's answer %d: %s", code, body)
	return code, e.Error
}

// removeOptout deletes the test's Project and Credential and waits until
// they, the environment's namespace and the Credential's Secret are gone;
// it reports with t.Errorf (it runs at cleanup too). The Project goes
// first, so that no live pod meets a missing Credential.
func removeOptout(t *testing.T) {
	t.Helper()
	bg := context.Background()
	deleteNamedProject(t, optoutProject, optoutNamespace)
	err := cluster.c.Delete(bg, &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: optoutCredential}})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting credential %s: %v", optoutCredential, err)
		return
	}
	key := types.NamespacedName{Namespace: names.CredentialsNamespace, Name: credential.SecretName(optoutCredential)}
	for deadline := time.Now().Add(optoutSecretWait); ; time.Sleep(pollEvery) {
		err := cluster.c.Get(bg, key, &corev1.Secret{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("secret %s still there %v after deleting its credential: %v", key, optoutSecretWait, err)
			return
		}
	}
}
