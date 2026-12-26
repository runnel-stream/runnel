package localguard

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const wantContext = "kind-runnel-local"

// file is the parts of a kubeconfig the cases vary.
type file struct {
	current, server, cluster, extraCluster string
}

// write writes f as a kubeconfig with one cluster, user and context, both
// the context and its cluster entry named wantContext unless f says
// otherwise, and returns its path.
func write(t *testing.T, f file) string {
	t.Helper()
	if f.current == "" {
		f.current = wantContext
	}
	if f.cluster == "" {
		f.cluster = wantContext
	}
	data := `apiVersion: v1
kind: Config
clusters:
- name: ` + wantContext + `
  cluster:
    server: ` + f.server + `
    insecure-skip-tls-verify: true
` + f.extraCluster + `contexts:
- name: ` + wantContext + `
  context:
    cluster: ` + f.cluster + `
    user: ` + wantContext + `
current-context: ` + f.current + `
users:
- name: ` + wantContext + `
  user:
    token: local-test-token
`
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
	return path
}

func TestCheck(t *testing.T) {
	// The environment's kubeconfig is never read.
	t.Setenv("KUBECONFIG", write(t, file{server: "https://10.9.9.9:6443"}))

	for _, server := range []string{"https://127.0.0.1:6443", "https://localhost:6443", "https://[::1]:6443"} {
		t.Run("ok "+server, func(t *testing.T) {
			cfg, err := Check(write(t, file{server: server}), wantContext)
			require.NoError(t, err)
			require.Equal(t, server, cfg.Host)
			require.Equal(t, "local-test-token", cfg.BearerToken)
		})
	}

	const loopback = "https://127.0.0.1:6443"
	for name, tc := range map[string]struct {
		file file
		want string
	}{
		"not loopback": {file{server: "https://10.0.0.1:6443"}, `server "https://10.0.0.1:6443" is not a loopback address`},
		// A name that merely begins like a loopback address.
		"loopback look-alike": {file{server: "https://127.0.0.1.example.com:6443"}, "is not a loopback address"},
		"other context":       {file{server: loopback, current: "kind-other"}, `current context is "kind-other", not "kind-runnel-local"`},
		"missing cluster":     {file{server: loopback, cluster: "gone"}, `cluster "gone" of context "kind-runnel-local" is not defined`},
		"proxy":               {file{server: loopback, extraCluster: "    proxy-url: http://proxy.example.com:3128\n"}, "goes through proxy"},
	} {
		t.Run(name, func(t *testing.T) {
			path := write(t, tc.file)
			cfg, err := Check(path, wantContext)
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, path)
			require.Nil(t, cfg)
		})
	}

	t.Run("context not defined", func(t *testing.T) {
		path := write(t, file{server: loopback, current: "kind-other"})
		_, err := Check(path, "kind-other")
		require.ErrorContains(t, err, `context "kind-other" is not defined`)
		require.ErrorContains(t, err, path)
	})

	t.Run("missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent")
		_, err := Check(path, wantContext)
		require.ErrorIs(t, err, os.ErrNotExist)
		require.ErrorContains(t, err, path)
	})

	t.Run("no path", func(t *testing.T) {
		_, err := Check("", wantContext)
		require.Error(t, err)
	})
}
