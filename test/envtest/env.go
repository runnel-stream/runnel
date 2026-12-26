// Package envtest starts a throwaway Kubernetes API server, with the Runnel
// CRDs installed, for package tests.
//
// It never reads a kubeconfig and ignores KUBECONFIG and
// USE_EXISTING_CLUSTER: the only cluster a test can reach is the one it
// started.
package envtest

import (
	_ "embed"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlenvtest "sigs.k8s.io/controller-runtime/pkg/envtest"

	runnelv1alpha1 "runnel.stream/runnel/api/v1alpha1"
)

//go:embed k8s-version
var k8sVersionFile string

// K8sVersion is the API server version the tests run against, read from the
// file k8s-version; `make envtest` downloads the same version.
var K8sVersion = strings.TrimSpace(k8sVersionFile)

// Scheme knows the built-in Kubernetes types and the Runnel API types.
var Scheme = newScheme()

func newScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := runnelv1alpha1.AddToScheme(s); err != nil {
		panic(err)
	}
	return s
}

// Start starts an API server with deploy/crd installed and returns its
// config and a client for it. The server is stopped when the test ends.
func Start(t testing.TB) (*rest.Config, client.Client) {
	t.Helper()
	s, err := StartServer()
	if err != nil {
		t.Fatalf("envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Errorf("envtest: %v", err)
		}
	})
	return s.Config, s.Client
}

// StartAs is Start that also returns a config authenticated as user, in
// groups: the API server authorizes its requests with RBAC, so the user may
// do only what the roles bound to it grant. The client returned is the
// admin's.
func StartAs(t testing.TB, user string, groups ...string) (*rest.Config, client.Client) {
	t.Helper()
	s, err := StartServer()
	if err != nil {
		t.Fatalf("envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Errorf("envtest: %v", err)
		}
	})
	u, err := s.env.AddUser(ctrlenvtest.User{Name: user, Groups: groups}, nil)
	if err != nil {
		t.Fatalf("envtest: adding user %s: %v", user, err)
	}
	return u.Config(), s.Client
}

// Server is a running API server with deploy/crd installed.
type Server struct {
	Config *rest.Config
	Client client.Client
	env    *ctrlenvtest.Environment
}

// StartServer starts an API server with deploy/crd installed; the caller
// stops it. It serves a TestMain that shares one server among all tests of
// a package; a single test uses Start.
func StartServer() (*Server, error) {
	root, err := RepoRoot()
	if err != nil {
		return nil, err
	}
	assets, err := assetsDir(root)
	if err != nil {
		return nil, fmt.Errorf("%w; run `make envtest`", err)
	}

	useExisting := false
	env := &ctrlenvtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(root, "deploy", "crd")},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: assets,
		UseExistingCluster:    &useExisting,
		Scheme:                Scheme,
	}
	cfg, err := env.Start()
	if err != nil {
		return nil, fmt.Errorf("start API server: %w", err)
	}
	c, err := client.New(cfg, client.Options{Scheme: Scheme})
	if err != nil {
		_ = env.Stop()
		return nil, fmt.Errorf("client: %w", err)
	}
	return &Server{Config: cfg, Client: c, env: env}, nil
}

// Stop stops the API server.
func (s *Server) Stop() error {
	if err := s.env.Stop(); err != nil {
		return fmt.Errorf("stop API server: %w", err)
	}
	return nil
}

// assetsDir finds the API server binaries: KUBEBUILDER_ASSETS if set,
// otherwise the K8sVersion binaries bin/setup-envtest has installed.
func assetsDir(root string) (string, error) {
	if dir := os.Getenv("KUBEBUILDER_ASSETS"); dir != "" {
		return dir, nil
	}
	tool := filepath.Join(root, "bin", "setup-envtest")
	if _, err := os.Stat(tool); err != nil {
		return "", errors.New("KUBEBUILDER_ASSETS is unset and bin/setup-envtest is missing")
	}
	out, err := exec.Command(tool, "use", "-i", K8sVersion, "--bin-dir", filepath.Join(root, "bin", "envtest"), "-p", "path").Output()
	if err != nil {
		return "", errors.New("bin/setup-envtest found no installed API server " + K8sVersion + ": " + err.Error())
	}
	dir := strings.TrimSpace(string(out))
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(root, dir)
	}
	return dir, nil
}

// RepoRoot walks up from the working directory to the directory holding
// go.mod.
func RepoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("go.mod not found above the working directory")
		}
		dir = parent
	}
}

// WriteKubeconfig writes a kubeconfig for cfg into a file in a temporary
// directory of t and returns its path, for code that takes --kubeconfig.
func WriteKubeconfig(t testing.TB, cfg *rest.Config) string {
	t.Helper()
	kc := clientcmdapi.NewConfig()
	kc.Clusters["envtest"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	kc.AuthInfos["envtest"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken}
	kc.Contexts["envtest"] = &clientcmdapi.Context{Cluster: "envtest", AuthInfo: "envtest"}
	kc.CurrentContext = "envtest"
	path := filepath.Join(t.TempDir(), "kubeconfig")
	if err := clientcmd.WriteToFile(*kc, path); err != nil {
		t.Fatalf("envtest: writing kubeconfig: %v", err)
	}
	return path
}
