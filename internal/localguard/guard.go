// Package localguard decides whether a kubeconfig points at a kind cluster
// on this machine. `runnel up` and its companions, and the kind tests, act
// on a cluster only after it has said yes: the default context of the
// machine they run on may be a real cluster.
package localguard

import (
	"errors"
	"fmt"
	"net"
	"net/url"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

// Check reads the kubeconfig at kubeconfigPath and returns a REST config
// for wantContext. It refuses unless the file exists, its current context
// is exactly wantContext, and that context's API server is a loopback
// address reached without a proxy. The config is built from the file's
// content alone, with the context named explicitly; no loading rules and
// no environment variable are consulted. Every error names the path.
func Check(kubeconfigPath, wantContext string) (*rest.Config, error) {
	if kubeconfigPath == "" {
		return nil, errors.New("no kubeconfig path")
	}
	cfg, err := clientcmd.LoadFromFile(kubeconfigPath)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", kubeconfigPath, err)
	}
	if err := Verify(kubeconfigPath, cfg, wantContext); err != nil {
		return nil, err
	}
	return RESTConfig(kubeconfigPath, cfg, wantContext)
}

// Verify checks cfg, read from path, as Check describes. The path is only
// for the errors.
func Verify(path string, cfg *clientcmdapi.Config, wantContext string) error {
	if cfg.CurrentContext != wantContext {
		return fmt.Errorf("%s: current context is %q, not %q", path, cfg.CurrentContext, wantContext)
	}
	kctx := cfg.Contexts[wantContext]
	if kctx == nil {
		return fmt.Errorf("%s: context %q is not defined", path, wantContext)
	}
	cluster := cfg.Clusters[kctx.Cluster]
	if cluster == nil {
		return fmt.Errorf("%s: cluster %q of context %q is not defined", path, kctx.Cluster, wantContext)
	}
	if cluster.ProxyURL != "" {
		return fmt.Errorf("%s: cluster %q goes through proxy %q", path, kctx.Cluster, cluster.ProxyURL)
	}
	if err := RequireLoopback(cluster.Server); err != nil {
		return fmt.Errorf("%s: cluster %q: %w", path, kctx.Cluster, err)
	}
	return nil
}

// RESTConfig builds the REST config of wantContext from cfg alone, with
// the context named explicitly, and checks its host again. The path is
// only for the errors.
func RESTConfig(path string, cfg *clientcmdapi.Config, wantContext string) (*rest.Config, error) {
	rc, err := clientcmd.NewNonInteractiveClientConfig(*cfg, wantContext, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	// The built config again, in case anything in the file changed the host.
	if err := RequireLoopback(rc.Host); err != nil {
		return nil, fmt.Errorf("%s: REST config: %w", path, err)
	}
	return rc, nil
}

// RequireLoopback accepts a server URL whose host is a loopback IP address
// or "localhost".
func RequireLoopback(server string) error {
	u, err := url.Parse(server)
	if err != nil {
		return fmt.Errorf("server %q: %w", server, err)
	}
	host := u.Hostname()
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("server %q is not a loopback address", server)
}
