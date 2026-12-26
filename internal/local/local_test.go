package local

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNames(t *testing.T) {
	require.Equal(t, "runnel-local", ClusterName)
	require.Equal(t, "kind-runnel-local", KubeContext)
	require.Equal(t, "runnel-local-control-plane", NodeContainer)
}

func TestKubeconfigPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "xdg"))
	t.Setenv("KUBECONFIG", filepath.Join(home, "elsewhere"))
	dir, err := os.UserConfigDir()
	require.NoError(t, err)
	path, err := KubeconfigPath()
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dir, "runnel", "local", "kubeconfig"), path)
	require.NoFileExists(t, path, "asking for the path creates nothing")

	t.Setenv("HOME", "")
	t.Setenv("XDG_CONFIG_HOME", "")
	_, err = KubeconfigPath()
	require.Error(t, err)
}
