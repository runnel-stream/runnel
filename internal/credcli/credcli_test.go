package credcli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/local/localtest"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// cli is one test's cluster and a kubeconfig for it.
type cli struct {
	t          *testing.T
	c          client.Client
	kubeconfig string
	dir        string
}

func start(t *testing.T) *cli {
	t.Helper()
	t.Parallel()
	cfg, c := envtest.Start(t)
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.CredentialsNamespace}}))
	return &cli{t: t, c: c, kubeconfig: envtest.WriteKubeconfig(t, cfg), dir: t.TempDir()}
}

// run runs `runnel credential args…` against the test's cluster.
func (k *cli) run(args ...string) (int, string, string) {
	k.t.Helper()
	var stdout, stderr bytes.Buffer
	args = append(args, "--kubeconfig", k.kubeconfig, "--context", "envtest")
	code := Main(k.t.Context(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

// file writes content to a file and returns its path.
func (k *cli) file(name, content string) string {
	k.t.Helper()
	p := filepath.Join(k.dir, name)
	require.NoError(k.t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func (k *cli) secret(name string) (*corev1.Secret, error) {
	var s corev1.Secret
	err := k.c.Get(k.t.Context(), client.ObjectKey{Namespace: names.CredentialsNamespace, Name: names.CredentialSecretPrefix + name}, &s)
	return &s, err
}

func TestCreateRotateListDelete(t *testing.T) {
	k := start(t)
	ctx := t.Context()
	id, key := k.file("id", "AKIAEXAMPLEID\n"), k.file("key", "topsecretvalue")
	code, out, errOut := k.run("create", "aws-prod", "--kind", "aws", "--source", "aws-keys", "--project", "cinelabs", "--project", "other",
		"--default-for", "cinelabs", "--description", "prod account", "--from-file", "accessKeyId="+id, "--from-file", "secretAccessKey="+key)
	require.Equal(t, 0, code, errOut)
	require.Contains(t, out, "aws-prod")
	require.Contains(t, out+errOut, "plain keys: sessions cannot be narrowed to the node's permissions")
	require.NotContains(t, out+errOut, "topsecretvalue")
	require.NotContains(t, out+errOut, "AKIAEXAMPLEID")

	var c v1alpha1.Credential
	require.NoError(t, k.c.Get(ctx, client.ObjectKey{Name: "aws-prod"}, &c))
	require.Equal(t, "aws", c.Spec.Kind)
	require.Equal(t, "aws-keys", c.Spec.Source.Type)
	require.Equal(t, []string{"cinelabs", "other"}, c.Spec.Projects)
	require.Equal(t, []string{"cinelabs"}, c.Spec.DefaultFor)
	require.Equal(t, "prod account", c.Spec.Description)
	require.Equal(t, names.CredentialSecretPrefix+"aws-prod", c.Spec.SecretName)
	s, err := k.secret("aws-prod")
	require.NoError(t, err)
	require.Equal(t, "topsecretvalue", string(s.Data["secretAccessKey"]))
	require.Equal(t, "AKIAEXAMPLEID\n", string(s.Data["accessKeyId"]), "the file's bytes, as given")
	require.Equal(t, "aws-prod", s.Labels[names.LabelCredential])

	// Not created twice.
	code, _, errOut = k.run("create", "aws-prod", "--kind", "aws", "--source", "aws-keys", "--from-file", "accessKeyId="+id, "--from-file", "secretAccessKey="+key)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "exists")

	// Rotate: replaced whole; a wrong key is refused, naming the key only.
	code, _, errOut = k.run("rotate", "aws-prod", "--from-file", "accessKeyId="+id, "--from-file", "secretAccessKey="+k.file("key2", "newsecretvalue"))
	require.Equal(t, 0, code, errOut)
	s, err = k.secret("aws-prod")
	require.NoError(t, err)
	require.Equal(t, "newsecretvalue", string(s.Data["secretAccessKey"]))
	code, _, errOut = k.run("rotate", "aws-prod", "--from-file", "accessKeyId="+id, "--from-file", "secretKey="+k.file("key3", "hunter2"))
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "secretKey")
	require.NotContains(t, errOut, "hunter2")
	s, err = k.secret("aws-prod")
	require.NoError(t, err)
	require.Equal(t, "newsecretvalue", string(s.Data["secretAccessKey"]), "a refused rotation writes nothing")

	// A static credential without a key file of a valid name is refused
	// before anything is written.
	code, _, errOut = k.run("create", "tok", "--kind", "static", "--source", "static", "--project", "cinelabs",
		"--from-file", "bad/key="+k.file("tok", "hunter2"))
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "bad/key")
	require.NotContains(t, errOut, "hunter2")
	require.True(t, apierrors.IsNotFound(k.c.Get(ctx, client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{})))
	code, _, errOut = k.run("create", "tok", "--kind", "static", "--source", "static", "--project", "cinelabs",
		"--from-file", "token="+k.file("tok", "abc"))
	require.Equal(t, 0, code, errOut)

	// list: names, kinds, grants; never values.
	code, out, errOut = k.run("list")
	require.Equal(t, 0, code, errOut)
	for _, want := range []string{"aws-prod", "aws-keys", "cinelabs,other", "tok", "static"} {
		require.Contains(t, out, want)
	}
	for _, v := range []string{"newsecretvalue", "AKIA", "abc"} {
		require.NotContains(t, out, v)
	}

	// delete: refused while a live Run froze it, naming the Run.
	require.NoError(t, k.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "cinelabs-dev"}}))
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: "cinelabs-dev", Name: "etl-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
	require.NoError(t, k.c.Create(ctx, run))
	run.Status.Phase = v1alpha1.RunRunning
	run.Status.Resolved = []v1alpha1.ResolvedNode{{ID: "a", Image: "example.com/a:1",
		Credentials: []v1alpha1.ResolvedCredential{{Kind: "static", Credential: "tok"}}}}
	require.NoError(t, k.c.Status().Update(ctx, run))
	code, _, errOut = k.run("delete", "tok")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "cinelabs-dev/etl-1")
	_, err = k.secret("tok")
	require.NoError(t, err, "nothing deleted")

	run.Status.Phase = v1alpha1.RunSucceeded
	require.NoError(t, k.c.Status().Update(ctx, run))
	code, _, errOut = k.run("delete", "tok")
	require.Equal(t, 0, code, errOut)
	require.True(t, apierrors.IsNotFound(k.c.Get(ctx, client.ObjectKey{Name: "tok"}, &v1alpha1.Credential{})))
	_, err = k.secret("tok")
	require.True(t, apierrors.IsNotFound(err), "%v", err)
	code, _, errOut = k.run("delete", "tok")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "does not exist")
}

// gcp-impersonate needs no key: without one the broker uses its own
// identity and the Credential names no Secret; rotating a key in points
// it at one.
func TestImpersonateWithoutKey(t *testing.T) {
	k := start(t)
	code, _, errOut := k.run("create", "gcp-dev", "--kind", "gcp", "--source", "gcp-impersonate",
		"--service-account", "sa@p.iam.gserviceaccount.com", "--project", "cinelabs")
	require.Equal(t, 0, code, errOut)
	var c v1alpha1.Credential
	require.NoError(t, k.c.Get(t.Context(), client.ObjectKey{Name: "gcp-dev"}, &c))
	require.Equal(t, "sa@p.iam.gserviceaccount.com", c.Spec.Source.ServiceAccount)
	require.Empty(t, c.Spec.SecretName)
	_, err := k.secret("gcp-dev")
	require.True(t, apierrors.IsNotFound(err), "%v", err)

	sa := `{"type":"service_account","client_email":"x@p.iam.gserviceaccount.com","private_key":"TOPSECRET"}`
	code, out, errOut := k.run("rotate", "gcp-dev", "--from-file", "key.json="+k.file("key.json", sa))
	require.Equal(t, 0, code, errOut)
	require.NotContains(t, out+errOut, "TOPSECRET")
	require.NoError(t, k.c.Get(t.Context(), client.ObjectKey{Name: "gcp-dev"}, &c))
	require.Equal(t, names.CredentialSecretPrefix+"gcp-dev", c.Spec.SecretName)

	// aws-assume-role takes its role and needs keys.
	code, _, errOut = k.run("create", "aws-role", "--kind", "aws", "--source", "aws-assume-role", "--role-arn", "arn:aws:iam::1:role/r")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "--from-file")
}

// Usage errors are decided before any kubeconfig is read.
func TestUsageErrors(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		args []string
		says string
	}{
		{nil, "create, rotate, delete or list"},
		{[]string{"bogus"}, `unknown command "credential bogus"`},
		{[]string{"create"}, "NAME"},
		{[]string{"create", "x", "--source", "static"}, "--kind"},
		{[]string{"create", "x", "--kind", "static"}, "--source"},
		{[]string{"create", "Bad_Name", "--kind", "static", "--source", "static", "--from-file", "a=b"}, "DNS label"},
		{[]string{"create", "x", "--kind", "static", "--source", "static", "--from-file", "nokey"}, "key=path"},
		{[]string{"create", "x", "y", "--kind", "static", "--source", "static"}, `unexpected argument "y"`},
		{[]string{"rotate", "x"}, "--from-file"},
		{[]string{"delete"}, "NAME"},
		{[]string{"list", "x"}, `unexpected argument "x"`},
	} {
		var stdout, stderr bytes.Buffer
		args := append(c.args, "--kubeconfig", "/nonexistent/kubeconfig", "--context", "x")
		code := Main(t.Context(), args, &stdout, &stderr)
		require.Equal(t, 2, code, "%v: %s", c.args, stderr.String())
		require.Contains(t, stderr.String(), c.says, c.args)
		require.True(t, strings.HasPrefix(stderr.String(), "runnel credential"), stderr.String())
	}
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, Main(t.Context(), []string{"--help"}, &stdout, &stderr))
	for _, want := range []string{"create NAME", "rotate NAME", "delete NAME", "list", "--from-file", "--role-arn", "--service-account", "--default-for"} {
		require.Contains(t, stdout.String(), want)
	}
}

func TestLocalFlag(t *testing.T) {
	localtest.CheckFlags(t, func(flags ...string) (int, string) {
		var out bytes.Buffer
		code := Main(t.Context(), append([]string{"list"}, flags...), &out, &out)
		return code, out.String()
	})
}
