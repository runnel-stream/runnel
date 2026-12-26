package main

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// The shim builds for Linux and macOS only; the operator, the coordinator,
// the applier and the tool runnel import nothing of it, so they build on
// every platform.
func TestBuildsForWindows(t *testing.T) {
	goTool, err := exec.LookPath("go")
	require.NoError(t, err, "the go tool is required to build for another platform")
	cmd := exec.Command(goTool, "build", "-o", os.DevNull, "runnel.stream/runnel/cmd/runnel-operator", "runnel.stream/runnel/cmd/runnel-coordinator", "runnel.stream/runnel/cmd/runnel", "runnel.stream/runnel/cmd/runnel-applier")
	cmd.Env = append(os.Environ(), "GOOS=windows", "GOARCH=amd64")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "GOOS=windows go build:\n%s", out)
}
