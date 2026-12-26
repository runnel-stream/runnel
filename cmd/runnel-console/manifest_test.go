package main

import (
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/kind"
)

// TestManifestArgsParse: the console's args in deploy/base and in the kind
// overlay are flags this binary accepts, so a misspelled or removed flag
// fails here.
func TestManifestArgsParse(t *testing.T) {
	for _, dir := range []string{"deploy/base", "test/kind/overlay"} {
		objs, err := kind.Render(filepath.Join("..", "..", filepath.FromSlash(dir)))
		require.NoError(t, err)
		var args []string
		found := false
		for _, o := range objs {
			if o.GetKind() != "Deployment" || o.GetName() != names.ConsoleName {
				continue
			}
			var d appsv1.Deployment
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(o.Object, &d))
			// The console's container; its sidecar runnel-query beside it.
			for _, c := range d.Spec.Template.Spec.Containers {
				if c.Name == "console" {
					args, found = c.Args, true
				}
			}
		}
		require.True(t, found, "%s: no Deployment %s", dir, names.ConsoleName)
		c, err := parseFlags(args, io.Discard)
		require.NoError(t, err, "%s: %q", dir, args)
		require.Equal(t, "runnel-applier:dev", c.applierImage, dir)
		require.Equal(t, names.SystemNamespace, c.systemNamespace, dir)
		require.True(t, c.leaderElect, dir)
		require.Equal(t, names.ConsoleCoordinatorURL, c.coordinatorURL, dir)
		require.Equal(t, names.ConsoleCoordinatorTokenFile, c.coordinatorTokenFile, dir)
		require.Equal(t, names.ConsoleCAFile, c.caFile, dir)
		require.Equal(t, "http://127.0.0.1:8091", c.queryURL, dir, "the sidecar's --listen")
	}
}
