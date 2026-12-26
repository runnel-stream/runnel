package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// manifestArgs renders deploy/base with `kubectl kustomize` (a client-side
// command, with an empty home and a kubeconfig path that does not exist, as
// in package deploy) and returns the args of the container named container
// of the Deployment named deployment.
func manifestArgs(t *testing.T, deployment, container string) []string {
	t.Helper()
	kubectl, err := exec.LookPath("kubectl")
	require.NoError(t, err, "kubectl is required to render the manifests")
	home := t.TempDir()
	cmd := exec.Command(kubectl, "kustomize", filepath.Join("..", "..", "deploy", "base"))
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

// TestManifestArgsParse: the coordinator's args in deploy/base are flags this
// binary accepts, so a misspelled or removed flag fails here.
func TestManifestArgsParse(t *testing.T) {
	args := manifestArgs(t, "runnel-coordinator", "coordinator")
	// Kubernetes expands $(NAME) from the container's environment, which
	// comes from the cluster's configuration: stand-ins of the right kind.
	env := map[string]string{"S3_ENDPOINT": "http://s3.example:9000", "S3_BUCKET": "streams",
		"S3_REGION": "us-east-1", "S3_PATH_STYLE": "true", "MEMORY_LIMIT": "2147483648"}
	for i, a := range args {
		args[i] = os.Expand(strings.ReplaceAll(strings.ReplaceAll(a, "$(", "${"), ")", "}"), func(name string) string {
			v, ok := env[name]
			require.True(t, ok, "no stand-in for $(%s) in %q", name, a)
			return v
		})
	}
	_, err := parseFlags(args, kubeEnv, io.Discard)
	require.NoError(t, err, "%q", args)
}
