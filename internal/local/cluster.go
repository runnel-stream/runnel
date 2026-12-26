package local

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"sigs.k8s.io/kind/pkg/cluster"
	"sigs.k8s.io/kind/pkg/exec"
)

// Cluster creates and deletes the local cluster. Every call names the
// kubeconfig file it writes; no other file is touched.
type Cluster interface {
	// Create makes the cluster and writes its kubeconfig.
	Create(ctx context.Context, kubeconfigPath string) error
	// ExportKubeconfig writes the kubeconfig of the existing cluster.
	ExportKubeconfig(kubeconfigPath string) error
	// Delete removes the cluster with its volumes, and its entries from
	// the kubeconfig.
	Delete(kubeconfigPath string) error
}

// Kind is the kind cluster ClusterName in the user's Docker: one
// control-plane node of the kind library's default image, which the
// library pins by digest.
func Kind() Cluster { return kindCluster{} }

type kindCluster struct{}

// provider names Docker: left alone, kind would look for podman and
// nerdctl too.
func provider() *cluster.Provider {
	return cluster.NewProvider(cluster.ProviderWithDocker())
}

// Create does not stop early when ctx ends: kind removes what it made when
// a step of it fails, and that must not be cut short. A Ctrl-C in the
// terminal reaches the docker commands kind runs, so such a step does fail.
func (kindCluster) Create(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := needPath(path); err != nil {
		return err
	}
	err := kindError(provider().Create(ClusterName, cluster.CreateWithKubeconfigPath(path)))
	if err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (kindCluster) ExportKubeconfig(path string) error {
	if err := needPath(path); err != nil {
		return err
	}
	return kindError(provider().ExportKubeConfig(ClusterName, path, false))
}

func (kindCluster) Delete(path string) error {
	if err := needPath(path); err != nil {
		return err
	}
	return kindError(provider().Delete(ClusterName, path))
}

// needPath refuses the empty path, which to kind means KUBECONFIG or
// ~/.kube/config.
func needPath(path string) error {
	if path == "" {
		return errors.New("no kubeconfig path")
	}
	return nil
}

// kindError adds the end of what the failed command wrote, which kind's
// own message leaves out.
func kindError(err error) error {
	re := exec.RunErrorForError(err)
	if re == nil {
		return err
	}
	words := strings.Join(strings.Fields(string(re.Output)), " ")
	const most = 500
	if r := []rune(words); len(r) > most {
		words = "..." + string(r[len(r)-most:])
	}
	if words == "" {
		return err
	}
	return fmt.Errorf("%w: %s", err, words)
}
