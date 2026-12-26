package v1alpha1_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/test/envtest"
)

// TestGeneratedUpToDate regenerates the CRDs and the deepcopy code into a
// temporary directory and fails when they differ from the committed files.
func TestGeneratedUpToDate(t *testing.T) {
	root, err := envtest.RepoRoot()
	require.NoError(t, err)
	gen := filepath.Join(root, "bin", "controller-gen")
	if _, err := os.Stat(gen); err != nil {
		t.Fatalf("bin/controller-gen is missing; run `make controller-gen`")
	}

	// Generation reads the markers in comments, which do not change the test
	// binary. Opening the sources makes them part of go test's cache key.
	sources, err := filepath.Glob(filepath.Join(root, "api", "v1alpha1", "*.go"))
	require.NoError(t, err)
	for _, f := range sources {
		_, err := os.ReadFile(f)
		require.NoError(t, err)
	}

	tmp := t.TempDir()
	run := func(args ...string) {
		cmd := exec.Command(gen, args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "controller-gen %v:\n%s", args, out)
	}
	run("crd", "paths=./api/...", "output:crd:dir="+filepath.Join(tmp, "crd"))
	run("object", "paths=./api/...", "output:object:dir="+filepath.Join(tmp, "object"))

	compare := func(fresh, committed string) {
		want, err := os.ReadFile(fresh)
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(root, committed))
		require.NoError(t, err)
		if !bytes.Equal(want, got) {
			t.Errorf("%s is stale; run `make generate manifests`", committed)
		}
	}

	crds, err := filepath.Glob(filepath.Join(tmp, "crd", "*.yaml"))
	require.NoError(t, err)
	committed, err := filepath.Glob(filepath.Join(root, "deploy", "crd", "*.yaml"))
	require.NoError(t, err)
	require.Len(t, committed, len(crds), "deploy/crd holds a different set of files; run `make manifests`")
	for _, f := range crds {
		compare(f, filepath.Join("deploy", "crd", filepath.Base(f)))
	}
	compare(filepath.Join(tmp, "object", "zz_generated.deepcopy.go"), filepath.Join("api", "v1alpha1", "zz_generated.deepcopy.go"))
}
