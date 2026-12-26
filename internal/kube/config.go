package kube

import (
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// RESTConfig returns the in-cluster config, or the config of the kubeconfig
// file at path when path is not empty, with the client-side request limit
// set to qps requests per second and bursts of burst (client-go's default,
// 5/s and 10, makes a few hundred runs queue for minutes). No other source
// is consulted: the KUBECONFIG variable and ~/.kube/config are never read.
func RESTConfig(path string, qps float32, burst int) (*rest.Config, error) {
	var cfg *rest.Config
	var err error
	if path == "" {
		if cfg, err = rest.InClusterConfig(); err != nil {
			return nil, fmt.Errorf("kube: in-cluster config: %w", err)
		}
	} else {
		rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: path}
		if cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig(); err != nil {
			return nil, fmt.Errorf("kube: kubeconfig %s: %w", path, err)
		}
	}
	cfg.QPS, cfg.Burst = qps, burst
	return cfg, nil
}

// Defaults of the client-side request limit of both binaries.
const (
	DefaultQPS   = 100
	DefaultBurst = 200
)

// NewScheme returns a scheme with the built-in Kubernetes types and the
// Runnel API types.
func NewScheme() (*runtime.Scheme, error) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := v1.AddToScheme(s); err != nil {
		return nil, err
	}
	return s, nil
}
