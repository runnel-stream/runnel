// Package localtest checks the flags that choose a command's cluster,
// --kubeconfig, --context and --local, the same way for every command that
// takes them. It contacts only servers it starts itself.
package localtest

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/local"
)

// api is an API server that has nothing: every request is counted and
// answered 404.
func api(t *testing.T) (url string, hits *atomic.Int64) {
	t.Helper()
	hits = new(atomic.Int64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, hits
}

func write(t *testing.T, path, kubeContext, server string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "`+server+`"}}]
contexts: [{name: `+kubeContext+`, context: {cluster: c}}]
current-context: `+kubeContext+`
`), 0o600))
}

// CheckFlags runs a command through main, which adds the cluster flags it
// is given to a command line that needs the cluster, and returns the exit
// code and everything printed.
func CheckFlags(t *testing.T, main func(flags ...string) (code int, output string)) {
	t.Helper()
	// Nothing here may find this machine's own kubeconfig: KUBECONFIG is the
	// user's, and the local one is under a home of the test's own.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "xdg"))
	mine, mineHits := api(t)
	mineFile := filepath.Join(home, "mine")
	write(t, mineFile, "mine", mine)
	t.Setenv("KUBECONFIG", mineFile)
	localFile, err := local.KubeconfigPath()
	require.NoError(t, err)
	require.Contains(t, localFile, home)

	t.Run("local with kubeconfig or context", func(t *testing.T) {
		for _, flags := range [][]string{
			{"--local", "--context", "x"},
			{"--kubeconfig", mineFile, "--local"},
			{"--local", "--kubeconfig", mineFile, "--context", "mine"},
		} {
			code, out := main(flags...)
			require.Equal(t, 2, code, "%v: %s", flags, out)
			require.Contains(t, out, "--local cannot be combined with --kubeconfig or --context")
		}
	})
	t.Run("no local cluster", func(t *testing.T) {
		code, out := main("--local")
		require.Equal(t, 1, code, out)
		require.Contains(t, out, localFile)
		require.Contains(t, out, "runnel up")
	})
	t.Run("local kubeconfig refused", func(t *testing.T) {
		write(t, localFile, local.KubeContext, "https://10.0.0.1:6443")
		code, out := main("--local")
		require.Equal(t, 1, code, out)
		require.Contains(t, out, localFile)
		require.Contains(t, out, "is not a loopback address")
	})
	require.Zero(t, mineHits.Load(), "the user's cluster was contacted")

	t.Run("local", func(t *testing.T) {
		server, _ := api(t)
		write(t, localFile, local.KubeContext, server)
		_, out := main("--local")
		require.Contains(t, out, "ontext "+local.KubeContext+" (cluster "+server+")")
		require.Zero(t, mineHits.Load(), "the user's cluster was contacted")
	})
	t.Run("without local", func(t *testing.T) {
		server, localHits := api(t)
		write(t, localFile, local.KubeContext, server)
		for _, flags := range [][]string{nil, {"--kubeconfig", mineFile}, {"--context", "mine"}} {
			_, out := main(flags...)
			require.Contains(t, out, "ontext mine (cluster "+mine+")", "%v", flags)
		}
		require.Zero(t, localHits.Load(), "the local cluster was contacted")
	})
}
