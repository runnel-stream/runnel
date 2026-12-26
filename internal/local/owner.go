package local

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Any container can have the node's name, and anyone can make a kind
// cluster called runnel-local. What says a cluster is ours is a file beside
// the kubeconfig, which holds the ID of the node container Up created; a
// container it does not name is left alone. It also holds the ID of the
// Docker daemon: in another one the container is absent, but not gone.

// creating is the marker while kind makes the cluster. Found later beside a
// container, it says that did not finish.
const creating = "creating"

func markerPath(kubeconfigPath string) string {
	return filepath.Join(filepath.Dir(kubeconfigPath), "owner")
}

// marker is the content of the file: one line each.
type marker struct {
	node   string // the container's ID, or creating; empty: no marker
	daemon string // the Docker daemon's ID; empty: not known
}

// readMarker returns the marker, the zero one when there is none.
func readMarker(kubeconfigPath string) (marker, error) {
	b, err := os.ReadFile(markerPath(kubeconfigPath))
	if errors.Is(err, fs.ErrNotExist) {
		return marker{}, nil
	}
	node, daemon, _ := strings.Cut(string(b), "\n")
	return marker{strings.TrimSpace(node), strings.TrimSpace(daemon)}, err
}

// writeMarker replaces the marker in one step.
func writeMarker(kubeconfigPath string, m marker) error {
	path := markerPath(kubeconfigPath)
	tmp := path + ".tmp"
	s := m.node + "\n"
	if m.daemon != "" {
		s += m.daemon + "\n"
	}
	if err := os.WriteFile(tmp, []byte(s), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// foreignError is a container with our node's name that Up did not make.
type foreignError struct{ why string }

func (e *foreignError) Error() string {
	return fmt.Sprintf("the Docker container %s exists, but Runnel did not create it (%s), so nothing was done to it; "+
		"if you do not need it, remove or rename it by hand (`docker rm -f -v %s` deletes it with its data; "+
		"a kind cluster named %s must be removed, renaming its container is not enough), then run runnel up",
		NodeContainer, e.why, NodeContainer, ClusterName)
}

// errHalfMade is a cluster whose creation was cut short. It is never deleted
// unasked: nothing recorded which container is ours, so it may be of a
// cluster the user made since.
var errHalfMade = errors.New("a previous `runnel up` did not finish creating the local cluster; " +
	"run `runnel down --delete-data` (it deletes the cluster named " + ClusterName + " and its data), then `runnel up`")

// otherDaemonError is a cluster recorded for another Docker daemon than the
// one the docker command talks to.
type otherDaemonError struct{ markerPath string }

func (e *otherDaemonError) Error() string {
	return fmt.Sprintf("the local cluster was created under another Docker context or daemon than the one in use now, so nothing was done; "+
		"switch back to it (`docker context use`, or the variable DOCKER_HOST) and run the command again; "+
		"if that Docker is gone for good, remove the file %s", e.markerPath)
}

// daemonID asks Docker which daemon it is.
func daemonID(ctx context.Context, d Docker) (string, error) {
	out, err := d.Run(ctx, "info", "--format", "{{.ID}}")
	if err != nil {
		return "", fmt.Errorf("docker info: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// ownNode asks Docker for the node container and checks that it is ours: a
// *foreignError when it is not, errHalfMade when creating it was cut short,
// an *otherDaemonError when it was made in another Docker, also when this
// one has no such container. The node is also returned with these errors.
func ownNode(ctx context.Context, d Deps) (node, error) {
	n, err := inspectNode(ctx, d.Docker)
	if err != nil {
		return n, err
	}
	m, err := readMarker(d.KubeconfigPath)
	if err != nil {
		return n, err
	}
	if m.daemon != "" {
		id, err := daemonID(ctx, d.Docker)
		if err != nil {
			return n, err
		}
		if id != m.daemon {
			return n, &otherDaemonError{markerPath(d.KubeconfigPath)}
		}
	}
	if n.State == Absent {
		return n, nil
	}
	if n.Label != ClusterName {
		return n, &foreignError{"it is not of a kind cluster named " + ClusterName}
	}
	switch m.node {
	case n.ID:
		return n, nil
	case creating:
		return n, errHalfMade
	case "":
		return n, &foreignError{"there is no record of it in " + markerPath(d.KubeconfigPath)}
	}
	return n, &foreignError{markerPath(d.KubeconfigPath) + " records another container"}
}

// createCluster has kind make the cluster, with the marker saying so before
// and naming the node after.
func createCluster(ctx context.Context, d Deps) (node, error) {
	daemon, err := daemonID(ctx, d.Docker)
	if err != nil {
		return node{}, err
	}
	if err := writeMarker(d.KubeconfigPath, marker{creating, daemon}); err != nil {
		return node{}, err
	}
	err = d.Cluster.Create(ctx, d.KubeconfigPath)
	// Also when ctx has ended: what is there now decides what the next
	// command may do.
	n, ierr := inspectNode(context.WithoutCancel(ctx), d.Docker)
	if err != nil {
		if ierr == nil && n.State == Absent {
			err = errors.Join(err, removeFile(markerPath(d.KubeconfigPath)))
		}
		return node{}, err
	}
	if ierr != nil {
		return node{}, ierr
	}
	if n.State == Absent {
		return node{}, fmt.Errorf("kind made no container %s", NodeContainer)
	}
	return n, writeMarker(d.KubeconfigPath, marker{n.ID, daemon})
}

// deleteCluster deletes the cluster, which the caller found to be ours, and
// the files about it.
func deleteCluster(d Deps) error {
	err := d.Cluster.Delete(d.KubeconfigPath)
	// Also after a failure: kind may have emptied the kubeconfig by then,
	// and the guard would refuse it from now on. Up writes a missing one
	// again. The marker stays, so that deleting can be tried again.
	if rerr := removeFile(d.KubeconfigPath); rerr != nil {
		err = errors.Join(err, rerr)
	}
	if err != nil {
		return fmt.Errorf("delete the local cluster: %w", err)
	}
	return removeFile(markerPath(d.KubeconfigPath))
}

// removeFile removes the file if there is one.
func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
