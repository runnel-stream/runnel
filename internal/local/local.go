// Package local runs Runnel on this machine: a kind cluster of its own,
// runnel-local, in the user's Docker. It is what `runnel up`, `runnel down`
// and `runnel status` do, and where --local of the other commands leads.
//
// The cluster's kubeconfig lives in Runnel's own configuration directory.
// The user's kubeconfig is never read, written or merged.
package local

import (
	"fmt"
	"os"
	"path/filepath"

	"runnel.stream/runnel/internal/names"
)

const (
	// ClusterName is the kind cluster `runnel up` creates.
	ClusterName = "runnel-local"
	// KubeContext is the kubeconfig context kind writes for ClusterName.
	KubeContext = "kind-runnel-local"
	// NodeContainer is the Docker container of the cluster's one node.
	NodeContainer = "runnel-local-control-plane"
)

// KubeconfigPath is where the local cluster's kubeconfig is kept, in the
// user's configuration directory (os.UserConfigDir). It creates nothing.
func KubeconfigPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("finding the configuration directory: %w", err)
	}
	return filepath.Join(dir, names.Product, "local", "kubeconfig"), nil
}
