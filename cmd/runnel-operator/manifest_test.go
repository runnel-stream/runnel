package main

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"runnel.stream/runnel/internal/names"
)

// manifestArgs renders the kustomization dir (relative to the repository
// root) with `kubectl kustomize` (a client-side command, with an empty home
// and a kubeconfig path that does not exist, as in package deploy) and
// returns the args of the container named container of the Deployment
// named deployment.
func manifestArgs(t *testing.T, dir, deployment, container string) []string {
	t.Helper()
	kubectl, err := exec.LookPath("kubectl")
	require.NoError(t, err, "kubectl is required to render the manifests")
	home := t.TempDir()
	cmd := exec.Command(kubectl, "kustomize", filepath.Join("..", "..", filepath.FromSlash(dir)))
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "none")}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl kustomize: %s", stderr.String())
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var obj struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Template struct {
					Spec struct {
						Containers []struct {
							Name string   `json:"name"`
							Args []string `json:"args"`
						} `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		if obj.Kind != "Deployment" || obj.Metadata.Name != deployment {
			continue
		}
		for _, c := range obj.Spec.Template.Spec.Containers {
			if c.Name == container {
				require.NotEmpty(t, c.Args)
				return c.Args
			}
		}
	}
	t.Fatalf("no container %s in Deployment %s", container, deployment)
	return nil
}

// TestManifestArgsParse: the operator's args in deploy/base and in the kind
// overlay are flags this binary accepts, so a misspelled or removed flag
// fails here; the overlay's dispatcher polls every 500ms.
func TestManifestArgsParse(t *testing.T) {
	args := manifestArgs(t, "deploy/base", "runnel-operator", "operator")
	_, err := parseFlags(args, io.Discard)
	require.NoError(t, err, "%q", args)

	args = manifestArgs(t, "test/kind/overlay", "runnel-operator", "operator")
	c, err := parseFlags(args, io.Discard)
	require.NoError(t, err, "%q", args)
	require.Equal(t, 500*time.Millisecond, c.queuePoll, "%q", args)
}

// kustomize renders the kustomization dir (absolute) as manifestArgs does
// and returns the whole output.
func kustomize(t *testing.T, dir string) string {
	t.Helper()
	kubectl, err := exec.LookPath("kubectl")
	require.NoError(t, err, "kubectl is required to render the manifests")
	home := t.TempDir()
	cmd := exec.Command(kubectl, "kustomize", dir)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "none")}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "kubectl kustomize %s: %s", dir, stderr.String())
	return string(out)
}

// notifyFlagHits renders every kustomization under root/deploy and
// root/test/kind/overlay, a component on top of root/deploy/base, and
// returns, relative to root, those whose output holds the test-only flag's
// name anywhere: an arg, a command, an env value, any container.
func notifyFlagHits(t *testing.T, root string) []string {
	t.Helper()
	var dirs []string
	require.NoError(t, filepath.WalkDir(filepath.Join(root, "deploy"), func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == "kustomization.yaml" {
			dirs = append(dirs, filepath.Dir(p))
		}
		return err
	}))
	dirs = append(dirs, filepath.Join(root, "test", "kind", "overlay"))
	require.GreaterOrEqual(t, len(dirs), 6, "%q", dirs)
	var hits []string
	for _, dir := range dirs {
		k, err := os.ReadFile(filepath.Join(dir, "kustomization.yaml"))
		require.NoError(t, err)
		build := dir
		if regexp.MustCompile(`(?m)^kind:\s*Component\s*$`).Match(k) {
			// kustomize takes no absolute path: the wrapper names both
			// relative to itself.
			build, err = filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			base, err := filepath.Rel(build, filepath.Join(root, "deploy", "base"))
			require.NoError(t, err)
			comp, err := filepath.Rel(build, dir)
			require.NoError(t, err)
			wrap := "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n  - " +
				base + "\ncomponents:\n  - " + comp + "\n"
			require.NoError(t, os.WriteFile(filepath.Join(build, "kustomization.yaml"), []byte(wrap), 0o600))
		}
		if strings.Contains(kustomize(t, build), names.NotifyAnyAddressFlag) {
			rel, err := filepath.Rel(root, dir)
			require.NoError(t, err)
			hits = append(hits, filepath.ToSlash(rel))
		}
	}
	return hits
}

// TestManifestsNeverSetNotifyTestFlag: no kustomization of deploy/ (its
// components included) nor the kind overlay carries the flag that lifts
// the notifiers' address rules, anywhere in what it renders; the kind test
// adds it for its own run only. A copy whose operator gets the flag in a
// command: is caught, so the search is not blind.
func TestManifestsNeverSetNotifyTestFlag(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)
	require.Empty(t, notifyFlagHits(t, root))

	scratch, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, os.CopyFS(filepath.Join(scratch, "deploy"), os.DirFS(filepath.Join(root, "deploy"))))
	require.NoError(t, os.CopyFS(filepath.Join(scratch, "test", "kind", "overlay"), os.DirFS(filepath.Join(root, "test", "kind", "overlay"))))
	op := filepath.Join(scratch, "deploy", "base", "operator.yaml")
	b, err := os.ReadFile(op)
	require.NoError(t, err)
	const at = "        - name: operator\n"
	require.Contains(t, string(b), at)
	b = []byte(strings.Replace(string(b), at, at+"          command: [/runnel-operator, --"+names.NotifyAnyAddressFlag+"]\n", 1))
	require.NoError(t, os.WriteFile(op, b, 0o600))
	hits := notifyFlagHits(t, scratch)
	for _, want := range []string{"deploy/base", "deploy/dev", "deploy/gcs", "test/kind/overlay"} {
		require.Contains(t, hits, want)
	}
	require.NotContains(t, hits, "deploy/project")
}
