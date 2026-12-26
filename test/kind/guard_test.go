package kind

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/clientcmd"
)

// kubeconfig writes a kubeconfig with one cluster, user and context, the
// context current, and returns its path.
func kubeconfig(t *testing.T, context, server, extraUser string) string {
	t.Helper()
	return kubeconfigWith(t, context, server, "", extraUser)
}

// kubeconfigWith is kubeconfig with extra lines in the cluster entry.
func kubeconfigWith(t *testing.T, context, server, extraCluster, extraUser string) string {
	t.Helper()
	data := `apiVersion: v1
kind: Config
clusters:
- name: ` + context + `
  cluster:
    server: ` + server + `
    insecure-skip-tls-verify: true
` + extraCluster + `contexts:
- name: ` + context + `
  context:
    cluster: ` + context + `
    user: ` + context + `
current-context: ` + context + `
users:
- name: ` + context + `
  user:
` + extraUser
	path := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
	return path
}

const tokenUser = "    token: kind-test-token\n"

// gkeUser is what a GKE kubeconfig holds: an exec credential plugin. The
// guard must refuse before anything would run it.
const gkeUser = `    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: gke-gcloud-auth-plugin
      provideClusterInfo: true
      interactiveMode: IfAvailable
`

func TestGuardRefusesGKE(t *testing.T) {
	path := kubeconfig(t, "gke_some-project_europe-west1_prod", "https://34.76.12.34", gkeUser)
	_, err := Guard(path)
	require.ErrorContains(t, err, `current context is "gke_some-project_europe-west1_prod", not "kind-runnel-e2e"`)
}

func TestGuardRefusesOtherKindCluster(t *testing.T) {
	path := kubeconfig(t, "kind-other", "https://127.0.0.1:6443", tokenUser)
	_, err := Guard(path)
	require.ErrorContains(t, err, `current context is "kind-other"`)
}

func TestGuardRefusesNonLoopbackServer(t *testing.T) {
	for _, server := range []string{"https://10.0.0.5:6443", "https://34.76.12.34", "https://kind.example.com:6443", "127.0.0.1:6443"} {
		t.Run(server, func(t *testing.T) {
			path := kubeconfig(t, KubeContext, server, tokenUser)
			_, err := Guard(path)
			// A server without a scheme does not even parse as a URL.
			require.ErrorContains(t, err, `server "`+server+`"`)
		})
	}
}

func TestGuardRefusesProxy(t *testing.T) {
	path := kubeconfigWith(t, KubeContext, "https://127.0.0.1:6443", "    proxy-url: http://proxy.example.com:3128\n", tokenUser)
	_, err := Guard(path)
	require.ErrorContains(t, err, "goes through proxy")
}

func TestGuardRefusesMissingFile(t *testing.T) {
	_, err := Guard(filepath.Join(t.TempDir(), "absent"))
	require.ErrorContains(t, err, "run `make kind-up`")
	_, err = Guard("")
	require.Error(t, err)
}

// TestGuardAcceptsKind: the valid file is accepted, and $KUBECONFIG, set to
// the GKE file, changes nothing.
func TestGuardAcceptsKind(t *testing.T) {
	t.Setenv("KUBECONFIG", kubeconfig(t, "gke_some-project_europe-west1_prod", "https://34.76.12.34", gkeUser))
	for _, server := range []string{"https://127.0.0.1:52345", "https://[::1]:52345", "https://localhost:52345"} {
		t.Run(server, func(t *testing.T) {
			cfg, err := Guard(kubeconfig(t, KubeContext, server, tokenUser))
			require.NoError(t, err)
			require.Equal(t, server, cfg.Host)
			require.Equal(t, "kind-test-token", cfg.BearerToken)
		})
	}
}

// TestPrivateKubeconfig: the private copy holds only the kind context, is
// mode 0600, and replacing the guarded file afterwards with a GKE-like one
// changes neither the path the kubectl command uses nor its content.
func TestPrivateKubeconfig(t *testing.T) {
	src := kubeconfig(t, KubeContext, "https://127.0.0.1:52345", tokenUser)
	// A second, unrelated context in the same file, as a merged kubeconfig has.
	cfg, err := clientcmd.LoadFromFile(src)
	require.NoError(t, err)
	gke, err := clientcmd.LoadFromFile(kubeconfig(t, "gke_some-project_europe-west1_prod", "https://34.76.12.34", gkeUser))
	require.NoError(t, err)
	for k, v := range gke.Clusters {
		cfg.Clusters[k] = v
	}
	for k, v := range gke.AuthInfos {
		cfg.AuthInfos[k] = v
	}
	for k, v := range gke.Contexts {
		cfg.Contexts[k] = v
	}
	require.NoError(t, clientcmd.WriteToFile(*cfg, src))

	dir := t.TempDir()
	private, rc, err := PrivateKubeconfig(src, dir)
	require.NoError(t, err)
	require.Equal(t, "https://127.0.0.1:52345", rc.Host)
	require.Equal(t, dir, filepath.Dir(private))
	info, err := os.Stat(private)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	before, err := os.ReadFile(private)
	require.NoError(t, err)
	got, err := clientcmd.Load(before)
	require.NoError(t, err)
	require.Equal(t, KubeContext, got.CurrentContext)
	require.Len(t, got.Contexts, 1)
	require.Len(t, got.Clusters, 1)
	require.Len(t, got.AuthInfos, 1)
	_, err = Guard(private)
	require.NoError(t, err)

	cmd := KubectlCommand("kubectl", private, dir, "get", "pods")
	gkeData, err := os.ReadFile(kubeconfig(t, "gke_some-project_europe-west1_prod", "https://34.76.12.34", gkeUser))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(src, gkeData, 0o600))
	_, err = Guard(src)
	require.Error(t, err, "the replaced source no longer passes")

	require.Equal(t, []string{"kubectl", "--kubeconfig", private, "--context", KubeContext, "get", "pods"}, cmd.Args)
	require.Contains(t, cmd.Env, "KUBECONFIG="+private)
	require.Contains(t, cmd.Env, "HOME="+dir)
	require.Len(t, cmd.Env, 3)
	after, err := os.ReadFile(private)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestPrivateKubeconfigRefuses(t *testing.T) {
	dir := t.TempDir()
	_, _, err := PrivateKubeconfig(kubeconfig(t, KubeContext, "https://10.0.0.5:6443", tokenUser), dir)
	require.ErrorContains(t, err, "is not a loopback address")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing is written for a refused file")
}
