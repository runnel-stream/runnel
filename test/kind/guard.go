// Package kind holds the end-to-end tests of the operator on a kind
// cluster (build tag kind; see `make kind-up` and `make test-kind`) and the
// helpers they use. The helpers in files without the build tag need no
// cluster and are unit-tested by a plain `go test`.
package kind

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"runnel.stream/runnel/internal/localguard"
	"runnel.stream/runnel/internal/names"
)

const (
	// ClusterName is the kind cluster the tests run on.
	ClusterName = names.Product + "-e2e"
	// KubeContext is the kubeconfig context kind writes for ClusterName.
	KubeContext = "kind-" + ClusterName
)

// KubeconfigPath is the kubeconfig `make kind-up` writes, relative to the
// module root. Nothing else is ever read: not $KUBECONFIG, not
// ~/.kube/config.
var KubeconfigPath = filepath.Join("bin", "kind-kubeconfig")

// Guard reads the kubeconfig at path and returns a REST config for
// KubeContext. It refuses unless the file exists, its current context is
// exactly KubeContext, and that context's API server is a loopback address
// reached without a proxy: the developer machine's default context points
// at a real cluster, and nothing here may ever talk to it. The config is
// built from the file's content alone, with the context named explicitly;
// no loading rules and no environment variable are consulted. The rule is
// internal/localguard's, which `runnel up` obeys too.
func Guard(path string) (*rest.Config, error) {
	cfg, err := guarded(path)
	if err != nil {
		return nil, err
	}
	return restConfig(path, cfg)
}

// guarded reads the kubeconfig at path and checks it as Guard describes.
func guarded(path string) (*clientcmdapi.Config, error) {
	if path == "" {
		return nil, errors.New("kind guard: no kubeconfig path")
	}
	cfg, err := clientcmd.LoadFromFile(path)
	if err != nil {
		return nil, fmt.Errorf("kind guard: reading %s (run `make kind-up`): %w", path, err)
	}
	if err := localguard.Verify(path, cfg, KubeContext); err != nil {
		return nil, fmt.Errorf("kind guard: %w", err)
	}
	return cfg, nil
}

// restConfig builds the REST config of KubeContext from cfg alone, with
// the context named explicitly.
func restConfig(path string, cfg *clientcmdapi.Config) (*rest.Config, error) {
	rc, err := localguard.RESTConfig(path, cfg, KubeContext)
	if err != nil {
		return nil, fmt.Errorf("kind guard: %w", err)
	}
	return rc, nil
}

// PrivateKubeconfig reads and checks the kubeconfig at path once, as Guard
// does, and writes what was checked, reduced to KubeContext and its
// cluster and user with every referenced file inlined, to a new file in
// dir with mode 0600. It returns that file's path and the REST config of
// the same content. Everything afterwards uses the private file, so a
// later change of path cannot redirect a command that already passed the
// guard.
func PrivateKubeconfig(path, dir string) (string, *rest.Config, error) {
	cfg, err := guarded(path)
	if err != nil {
		return "", nil, err
	}
	if err := clientcmdapi.FlattenConfig(cfg); err != nil {
		return "", nil, fmt.Errorf("kind guard: %s: inlining files: %w", path, err)
	}
	if err := clientcmdapi.MinifyConfig(cfg); err != nil {
		return "", nil, fmt.Errorf("kind guard: %s: %w", path, err)
	}
	rc, err := restConfig(path, cfg)
	if err != nil {
		return "", nil, err
	}
	data, err := clientcmd.Write(*cfg)
	if err != nil {
		return "", nil, err
	}
	f, err := os.CreateTemp(dir, "kubeconfig-")
	if err != nil {
		return "", nil, err
	}
	// CreateTemp makes the file with mode 0600.
	_, werr := f.Write(data)
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(f.Name())
		return "", nil, werr
	}
	return f.Name(), rc, nil
}

// KubectlCommand is a kubectl command bound to kubeconfig and KubeContext.
// Its environment holds only PATH, home as HOME and kubeconfig as
// KUBECONFIG, so nothing can point it elsewhere.
func KubectlCommand(kubectl, kubeconfig, home string, args ...string) *exec.Cmd {
	cmd := exec.Command(kubectl, append([]string{"--kubeconfig", kubeconfig, "--context", KubeContext}, args...)...)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "KUBECONFIG=" + kubeconfig}
	return cmd
}

// requireLoopback accepts a server URL whose host is a loopback IP address
// or "localhost".
func requireLoopback(server string) error {
	return localguard.RequireLoopback(server)
}
