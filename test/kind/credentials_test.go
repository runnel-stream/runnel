//go:build kind

package kind

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/credential"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// envKindCompat gates the credential compatibility matrix: it needs the
// images broker-fake and compat, which only make kind-up KIND_COMPAT=1
// builds and loads, and takes about 12 minutes.
var envKindCompat = names.EnvPrefix + "KIND_COMPAT" // 1 runs TestCredentialCompat

// The matrix: the broker mints credentials that expire after compatTTL;
// each client fetches every compatEvery for compatFor, and must see at
// least compatMinSerials different credentials (three forced expiries or
// more) and never an expired one.
const (
	compatTTL        = 2 * time.Minute
	compatFor        = 8 * time.Minute
	compatEvery      = 20 * time.Second
	compatMinSerials = 4
	// compatMinFetches is the fewest lines a client must print: 24 fetches
	// fit into compatFor, and a slow CLI may lose a few to its own run
	// time.
	compatMinFetches = 20
	// compatRunWait bounds the Run: its pods' start (the compat image is
	// large, but loaded), compatFor, and the end.
	compatRunWait = compatFor + 7*time.Minute
)

// The Project of the matrix, and its Credentials.
const (
	compatProject     = "credcompat-e2e"
	compatEnvironment = "dev"
	compatNamespace   = compatProject + "-" + compatEnvironment
	compatAWS         = "compat-aws"
	compatGCP         = "compat-gcp"
	compatPipeline    = "credcompat"
)

// Images of the matrix (Dockerfile targets broker-fake and compat).
var (
	fakeBrokerImage = names.BrokerName + "-fake:dev"
	compatImage     = names.Product + "-compat:dev"
)

// compatPy is the Python clients' script in the compat image.
const compatPy = "/usr/local/lib/compat/compat.py"

// compatClient is one client of the matrix: a node of the Pipeline.
type compatClient struct {
	id      string // the node, and the client's name in its lines
	kind    string // the credential kind it uses
	command []string
}

func compatClients() []compatClient {
	every := strconv.Itoa(int(compatEvery.Seconds()))
	total := strconv.Itoa(int(compatFor.Seconds()))
	loop := func(name string, rest ...string) []string {
		return append([]string{"credcompat", "--name", name, "--every", compatEvery.String(), "--for", compatFor.String()}, rest...)
	}
	return []compatClient{
		// boto3: Session().get_credentials().get_frozen_credentials().
		{"boto3", pipeline.NeedAWS, []string{"python3", compatPy, "boto3", every, total}},
		// AWS CLI v2: aws configure export-credentials.
		{"aws-cli", pipeline.NeedAWS, loop("aws-cli", "exec", "--", "aws", "configure", "export-credentials", "--format", "process")},
		// AWS SDK for Go v2: config.LoadDefaultConfig + Credentials.Retrieve.
		{"go-aws", pipeline.NeedAWS, loop("go-aws", "go-aws")},
		// google-auth: google.auth.default() + refresh.
		{"google-auth", pipeline.NeedGCP, []string{"python3", compatPy, "google-auth", every, total}},
		// gcloud: gcloud auth print-access-token.
		{"gcloud", pipeline.NeedGCP, loop("gcloud", "exec", "--", "gcloud", "auth", "print-access-token")},
		// golang.org/x/oauth2/google: FindDefaultCredentials + Token().
		{"go-gcp", pipeline.NeedGCP, loop("go-gcp", "go-gcp")},
	}
}

// TestCredentialCompat: with the broker's test build minting credentials
// that live 2 minutes, six clients (boto3, AWS CLI v2, AWS SDK for Go v2,
// google-auth, gcloud, golang.org/x/oauth2/google), each a node of one
// Run, fetch their node's credentials every 20 s for 8 minutes through
// their default chain. Each sees at least 4 different credentials and
// never an expired one, and every mint is audited.
func TestCredentialCompat(t *testing.T) {
	if os.Getenv(envKindCompat) != "1" {
		t.Skipf("the credential compatibility matrix runs only with %s=1 (make kind-up KIND_COMPAT=1, then make test-kind-credentials)", envKindCompat)
	}
	removeLeftoverCompat(t)
	useFakeBroker(t)

	// 1. The Project, its environment Ready.
	p := &v1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: compatProject},
		Spec:       v1.ProjectSpec{Environments: []v1.Environment{{Name: compatEnvironment, Mode: v1.EnvironmentAuto}}},
	}
	require.NoError(t, cluster.c.Create(ctx(t), p))
	t.Cleanup(func() { deleteCompatProject(t) })
	waitFor(t, environmentReadyWait, "environment "+compatNamespace+" to be Ready", func() bool {
		var cur v1.Project
		require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Name: compatProject}, &cur))
		return slices.ContainsFunc(cur.Status.Environments, func(s v1.EnvironmentStatus) bool {
			return s.Name == compatEnvironment && s.Phase == v1.EnvironmentReady && s.Namespace == compatNamespace
		})
	})

	// 2. The Credentials, granted to the project, the aws one's material
	// written as the console writes it (owned by its Credential).
	awsCred := &v1.Credential{
		ObjectMeta: metav1.ObjectMeta{Name: compatAWS},
		Spec: v1.CredentialSpec{Kind: pipeline.NeedAWS, Source: v1.CredentialSource{Type: credential.SourceAWSKeys},
			Projects: []string{compatProject}, SecretName: credential.SecretName(compatAWS),
			Description: "credential compatibility matrix (fake broker)"},
	}
	gcpCred := &v1.Credential{
		ObjectMeta: metav1.ObjectMeta{Name: compatGCP},
		Spec: v1.CredentialSpec{Kind: pipeline.NeedGCP,
			Source:   v1.CredentialSource{Type: credential.SourceGCPImpersonate, ServiceAccount: "compat@runnel-fake.iam.gserviceaccount.com"},
			Projects: []string{compatProject}, Description: "credential compatibility matrix (fake broker)"},
	}
	for _, c := range []*v1.Credential{awsCred, gcpCred} {
		require.NoError(t, cluster.c.Create(ctx(t), c))
		t.Cleanup(func() {
			// After the Run is gone (its cleanup, registered later, runs
			// first and deletes it), so that no live pod of it minting
			// meets a missing Credential.
			waitCompatRunGone(t)
			err := cluster.c.Delete(context.Background(), &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: c.Name}})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("deleting credential %s: %v", c.Name, err)
			}
		})
	}
	material := map[string][]byte{
		credential.KeyAccessKeyID:     []byte("AKIAFAKEFAKEFAKE0001"),
		credential.KeySecretAccessKey: []byte("fake-secret-access-key-not-used-by-the-fake"),
	}
	require.NoError(t, credential.CheckMaterial(credential.SourceAWSKeys, material))
	require.NoError(t, credential.WriteSecret(ctx(t), cluster.c, credential.NewSecret(awsCred, material)))

	// 3. The Pipeline: one node per client, each naming its credential;
	// valid once the operator has resolved them for the project.
	var nodes []v1.Node
	for _, c := range compatClients() {
		n := source(c.id, compatImage, v1.RecoveryReplay, c.command...)
		need := v1.NodeNeed{Kind: c.kind, Name: c.id}
		cred := compatAWS
		if c.kind == pipeline.NeedGCP {
			need.Scopes = []string{"https://www.googleapis.com/auth/cloud-platform"}
			cred = compatGCP
		}
		n.Needs = []v1.NodeNeed{need}
		n.Credentials = map[string]v1.CredentialName{c.kind: v1.CredentialName(cred)}
		nodes = append(nodes, n)
	}
	require.NoError(t, WaitServiceAccount(ctx(t), cluster.c, compatNamespace, names.DefaultServiceAccount, serviceAccountWait, pollEvery))
	run := startRun(t, compatNamespace, compatPipeline, v1.PipelineSpec{Nodes: nodes}, "", restarts(0))
	t.Cleanup(func() {
		if t.Failed() {
			dumpBroker(t)
		}
	})

	// 4. Every client ran its 8 minutes and ended well.
	r := waitFinished(t, run, compatRunWait)
	requirePhase(t, v1.RunSucceeded, r)

	// 5. What each client saw.
	for _, c := range compatClients() {
		out := streamBytes(t, run, c.id, pipeline.DefaultPort)
		res, err := ParseCompat(c.id, out)
		require.NoError(t, err, "client %s: output:\n%s", c.id, out)
		t.Logf("client %s: %d fetches, %d different credentials", c.id, res.Fetches, len(res.Serials))
		require.Empty(t, res.Errors, "client %s: failed fetches", c.id)
		require.Empty(t, res.Expired, "client %s: expired credentials", c.id)
		require.GreaterOrEqual(t, res.Fetches, compatMinFetches, "client %s: fetches", c.id)
		require.GreaterOrEqual(t, len(res.Serials), compatMinSerials, "client %s: different credentials %v", c.id, res.Serials)
	}

	// 6. The broker audited the Run's mints.
	logs, err := cluster.kubectlOutput("-n", names.SystemNamespace, "logs", "-l", appLabel+"="+names.BrokerName,
		"--all-containers", "--prefix", "--tail", "-1")
	require.NoError(t, err, logs)
	audit := regexp.MustCompile(`credential mint run=` + regexp.QuoteMeta(compatNamespace+"/"+compatPipeline) +
		` node=(\S+) credential=(\S+) kind=(aws|gcp) expires=\S+ outcome=ok`)
	audited := map[string]bool{}
	for _, m := range audit.FindAllStringSubmatch(logs, -1) {
		audited[m[1]] = true
	}
	for _, c := range compatClients() {
		require.True(t, audited[c.id], "no audit line of an ok mint for node %s", c.id)
	}
}

// useFakeBroker switches the broker Deployment to its test build minting
// credentials of compatTTL, and at cleanup back to the image and arguments
// of the rendered overlay (so that a switch a killed earlier run left is
// undone too), waiting for each rollout.
func useFakeBroker(t *testing.T) {
	t.Helper()
	objs, err := Render(filepath.Join(cluster.root, OverlayDir))
	require.NoError(t, err)
	d := findIn(objs, names.SystemNamespace, "Deployment", names.BrokerName)
	require.NotNil(t, d, "the overlay has no Deployment %s", names.BrokerName)
	containers, _, err := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
	require.NoError(t, err)
	require.NotEmpty(t, containers)
	c0 := containers[0].(map[string]any)
	image, _ := c0["image"].(string)
	var args []string
	for _, a := range c0["args"].([]any) {
		args = append(args, a.(string))
	}
	require.NotEmpty(t, image)

	set := func(ctx context.Context, image string, args []string) error {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var dep appsv1.Deployment
			if err := cluster.c.Get(ctx, types.NamespacedName{Namespace: names.SystemNamespace, Name: names.BrokerName}, &dep); err != nil {
				return err
			}
			dep.Spec.Template.Spec.Containers[0].Image = image
			dep.Spec.Template.Spec.Containers[0].Args = args
			return cluster.c.Update(ctx, &dep)
		})
	}
	t.Cleanup(func() {
		if err := set(context.Background(), image, args); err != nil {
			t.Errorf("restoring the broker: %v", err)
			return
		}
		if out, err := cluster.rollout(names.BrokerName); err != nil {
			t.Errorf("rollout of the restored broker: %v: %s", err, out)
		}
	})
	fake := append(slices.Clone(args), "--fake-ttl="+compatTTL.String())
	require.NoError(t, set(ctx(t), fakeBrokerImage, fake))
	rolloutStatus(t, names.BrokerName)
	// Every pod left runs the fake.
	var pods corev1.PodList
	require.NoError(t, cluster.c.List(ctx(t), &pods, client.InNamespace(names.SystemNamespace), client.MatchingLabels{appLabel: names.BrokerName}))
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil {
			require.Equal(t, fakeBrokerImage, p.Spec.Containers[0].Image, "pod %s", p.Name)
		}
	}
	t.Logf("broker switched to %s with --fake-ttl=%v", fakeBrokerImage, compatTTL)
}

// compatRunGoneWait bounds waiting at cleanup for the Run to be deleted
// (its pods stopped and its finalizers done).
const compatRunGoneWait = 3 * time.Minute

// waitCompatRunGone waits until the matrix's Run no longer exists; it
// reports with t.Errorf (it runs at cleanup).
func waitCompatRunGone(t *testing.T) {
	bg := context.Background()
	deadline := time.Now().Add(compatRunGoneWait)
	for {
		err := cluster.c.Get(bg, types.NamespacedName{Namespace: compatNamespace, Name: compatPipeline}, &v1.Run{})
		switch {
		case apierrors.IsNotFound(err):
			return
		case err != nil:
			t.Errorf("reading run %s/%s: %v", compatNamespace, compatPipeline, err)
			return
		case time.Now().After(deadline):
			t.Errorf("run %s/%s still there %v after its cleanup", compatNamespace, compatPipeline, compatRunGoneWait)
			return
		}
		time.Sleep(pollEvery)
	}
}

// removeLeftoverCompat deletes the Project and the Credentials a killed
// earlier run left behind.
func removeLeftoverCompat(t *testing.T) {
	t.Helper()
	for _, name := range []string{compatAWS, compatGCP} {
		err := cluster.c.Delete(ctx(t), &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: name}})
		require.True(t, err == nil || apierrors.IsNotFound(err), "deleting credential %s: %v", name, err)
	}
	err := cluster.c.Get(ctx(t), types.NamespacedName{Name: compatProject}, &v1.Project{})
	if apierrors.IsNotFound(err) && namespaceGone(t, compatNamespace) {
		return
	}
	t.Logf("removing project %s left by an earlier run", compatProject)
	deleteCompatProject(t)
}

// deleteCompatProject deletes the Project and waits until it and its
// namespace are gone; it reports with t.Errorf (it runs at cleanup).
func deleteCompatProject(t *testing.T) {
	bg := context.Background()
	err := cluster.c.Delete(bg, &v1.Project{ObjectMeta: metav1.ObjectMeta{Name: compatProject}})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting project %s: %v", compatProject, err)
		return
	}
	deadline := time.Now().Add(environmentGoneWait)
	for {
		perr := cluster.c.Get(bg, types.NamespacedName{Name: compatProject}, &v1.Project{})
		nerr := cluster.c.Get(bg, types.NamespacedName{Name: compatNamespace}, &corev1.Namespace{})
		if apierrors.IsNotFound(perr) && apierrors.IsNotFound(nerr) {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("project %s or namespace %s still there %v after deleting the project", compatProject, compatNamespace, environmentGoneWait)
			return
		}
		time.Sleep(pollEvery)
	}
}

// dumpBroker prints the broker's pods and last log lines.
func dumpBroker(t *testing.T) {
	for _, args := range [][]string{
		{"-n", names.SystemNamespace, "get", "pods", "-l", appLabel + "=" + names.BrokerName, "-o", "wide"},
		{"-n", names.SystemNamespace, "logs", "-l", appLabel + "=" + names.BrokerName, "--all-containers", "--prefix", "--tail", systemLogTail},
		{"get", "credentials." + names.APIGroup, "-o", "yaml"},
	} {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== kubectl %s ====\n%s", strings.Join(args, " "), out)
	}
}
