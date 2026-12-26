package main

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The shim stays a small static binary: it reports what only it knows to
// the coordinator and links no OpenTelemetry package.
func TestShimImportsNoOpenTelemetry(t *testing.T) {
	goTool, err := exec.LookPath("go")
	require.NoError(t, err, "the go tool is required to list the shim's packages")
	out, err := exec.Command(goTool, "list", "-deps", ".").Output()
	require.NoError(t, err)
	deps := strings.Fields(string(out))
	require.Contains(t, deps, "runnel.stream/runnel/internal/shim", "the listing is the shim's")
	for _, p := range deps {
		require.False(t, strings.HasPrefix(p, "go.opentelemetry.io"), "the shim imports %s", p)
	}
}
