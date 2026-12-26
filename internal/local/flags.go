package local

import (
	"errors"
	"flag"

	"runnel.stream/runnel/internal/install"
)

// ClusterFlags are the flags that choose the cluster of a command that uses
// the user's kubeconfig: --kubeconfig and --context, or --local.
type ClusterFlags struct {
	Kubeconfig, Context string
	Local               bool
}

// Register adds the flags to fs.
func (c *ClusterFlags) Register(fs *flag.FlagSet) {
	fs.StringVar(&c.Kubeconfig, "kubeconfig", "", "the kubeconfig file (default: KUBECONFIG or ~/.kube/config)")
	fs.StringVar(&c.Context, "context", "", "the kubeconfig context (default: its current context)")
	fs.BoolVar(&c.Local, "local", false, "use the local cluster of runnel up, not a kubeconfig of yours")
}

// Check decides, before any file is read, whether the flags go together.
// Its error is a usage error.
func (c *ClusterFlags) Check() error {
	if c.Local && (c.Kubeconfig != "" || c.Context != "") {
		return errors.New("--local cannot be combined with --kubeconfig or --context")
	}
	return nil
}

// Target is the cluster the flags name. With --local it is the local
// cluster, once the guard has accepted its kubeconfig, and no other
// kubeconfig is read.
func (c *ClusterFlags) Target() (*install.KubeTarget, error) {
	if err := c.Check(); err != nil {
		return nil, err
	}
	if !c.Local {
		return install.LoadKubeconfig(c.Kubeconfig, c.Context)
	}
	path, err := KubeconfigPath()
	if err != nil {
		return nil, err
	}
	return Target(path)
}
