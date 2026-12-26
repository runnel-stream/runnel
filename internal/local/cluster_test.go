package local

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/localguard"
)

// Kind is run against a script in place of docker: it exports and deletes
// runnel-local, and the user's own kubeconfig stays as it was.
func TestKind(t *testing.T) {
	log := filepath.Join(t.TempDir(), "log")
	t.Setenv("DOCKER_LOG", log)
	script(t, `echo "$@" >> "$DOCKER_LOG"
case "$1 $2" in
"ps -a") echo runnel-local-control-plane ;;
"inspect --format")
	case "$3" in
	*role*) echo control-plane ;;
	*desktop*) echo ;;
	*) printf '127.0.0.1\t40123\n' ;;
	esac ;;
"exec --privileged")
	cat <<'EOF'
apiVersion: v1
kind: Config
current-context: kubernetes-admin@kubernetes
clusters: [{name: kubernetes, cluster: {server: "https://runnel-local-control-plane:6443"}}]
contexts: [{name: kubernetes-admin@kubernetes, context: {cluster: kubernetes, user: kubernetes-admin}}]
users: [{name: kubernetes-admin, user: {token: t}}]
EOF
	;;
esac`)
	home := t.TempDir()
	theirs := filepath.Join(home, ".kube", "config")
	other := filepath.Join(home, "other")
	require.NoError(t, os.MkdirAll(filepath.Dir(theirs), 0o755))
	for _, f := range []string{theirs, other} {
		require.NoError(t, os.WriteFile(f, []byte("theirs"), 0o600))
	}
	t.Setenv("HOME", home)
	t.Setenv("KUBECONFIG", other)

	k := Kind()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, k.ExportKubeconfig(path))
	cfg, err := localguard.Check(path, KubeContext)
	require.NoError(t, err)
	require.Equal(t, "https://127.0.0.1:40123", cfg.Host)

	require.NoError(t, k.Delete(path))
	b, err := os.ReadFile(log)
	require.NoError(t, err)
	require.Contains(t, string(b), "label=io.x-k8s.kind.cluster=runnel-local ")
	require.Contains(t, string(b), "rm -f -v runnel-local-control-plane\n")

	// Without a path kind would take the user's.
	require.Error(t, k.Create(context.Background(), ""))
	require.Error(t, k.ExportKubeconfig(""))
	require.Error(t, k.Delete(""))
	for _, f := range []string{theirs, other} {
		b, err := os.ReadFile(f)
		require.NoError(t, err)
		require.Equal(t, "theirs", string(b))
	}

	// What docker said is part of the error; kind leaves it out.
	script(t, `echo 'port is already allocated' >&2; exit 1`)
	require.ErrorContains(t, k.Delete(path), "port is already allocated")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, k.Create(ctx, path), context.Canceled)
}
