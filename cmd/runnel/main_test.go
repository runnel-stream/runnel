package main

import (
	"bytes"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func call(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(""), &stdout, &stderr, func(string) string { return "" })
	return code, stdout.String(), stderr.String()
}

func TestHelpNamesInstallAndQueue(t *testing.T) {
	code, out, _ := call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel install")
	require.Contains(t, out, "runnel queue push")
}

func TestInstallHelp(t *testing.T) {
	code, out, _ := call("install", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "--dev-minio")
	require.Contains(t, out, "--force-conflicts")
}

// Usage errors are decided before any kubeconfig is read.
func TestInstallUsageError(t *testing.T) {
	code, _, errOut := call("install", "--kubeconfig", "/nonexistent", "--context", "x")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "storage")
}

func TestQueueStillDispatched(t *testing.T) {
	code, _, errOut := call("queue", "nosuch")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, `unknown command "queue nosuch"`)
	code, _, errOut = call("bogus")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, `unknown command "bogus"`)
}

// Only help and usage errors: anything more would act on this machine.
func TestLocalDispatched(t *testing.T) {
	_, help, _ := call("help")
	for _, cmd := range []string{"up", "down", "status"} {
		code, out, _ := call(cmd, "--help")
		require.Equal(t, 0, code)
		require.Contains(t, out, "runnel "+cmd)
		require.Contains(t, help, "runnel "+cmd+" ")
		code, _, errOut := call(cmd, "--bogus")
		require.Equal(t, 2, code)
		require.Contains(t, errOut, "runnel "+cmd+": ")
	}
}

// Closing the terminal must let kind clean up a cluster half made.
func TestLocalSignals(t *testing.T) {
	require.Subset(t, localSignals(), []os.Signal{os.Interrupt, syscall.SIGTERM})
	if !signal.Ignored(syscall.SIGHUP) {
		require.Contains(t, localSignals(), os.Signal(syscall.SIGHUP))
	}
}

func TestConsoleDispatched(t *testing.T) {
	code, out, _ := call("console", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "--open")
	require.Contains(t, out, "--port")
	code, out, _ = call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel console")
}

// Usage errors are decided before any kubeconfig is read.
func TestConsoleUsageError(t *testing.T) {
	code, _, errOut := call("console", "--kubeconfig", "/nonexistent", "--context", "x", "extra")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, `unexpected argument "extra"`)
}

func TestConsoleMissingKubeconfig(t *testing.T) {
	code, _, errOut := call("console", "--kubeconfig", "/nonexistent/kubeconfig", "--context", "x")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "runnel console:")
}

func TestMCPDispatched(t *testing.T) {
	code, out, _ := call("mcp", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel mcp")
	require.Contains(t, out, "--context")
	code, out, _ = call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel mcp")

	code, out, errOut := call("mcp", "--kubeconfig", "/nonexistent/kubeconfig", "--context", "x")
	require.Equal(t, 1, code)
	require.Empty(t, out, "stdout carries only protocol lines")
	require.Contains(t, errOut, "runnel mcp:")
}

func TestCredentialDispatched(t *testing.T) {
	code, out, _ := call("credential", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel credential create NAME")
	code, out, _ = call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel credential")

	// Usage errors are decided before any kubeconfig is read.
	code, _, errOut := call("credential", "create", "x", "--kubeconfig", "/nonexistent", "--context", "x")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "--kind")
}

func TestRunsDispatched(t *testing.T) {
	code, out, _ := call("runs", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel runs list")
	require.Contains(t, out, "runnel runs logs RUN")
	code, out, _ = call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel runs")

	// Usage errors are decided before any kubeconfig is read.
	code, _, errOut := call("runs", "logs", "r1", "--project", "p", "--env", "e", "--kubeconfig", "/nonexistent")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "--node")
}

func TestCostDispatched(t *testing.T) {
	code, out, _ := call("cost", "--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel cost")
	require.Contains(t, out, "--by")
	code, out, _ = call("help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel cost")

	// Usage errors are decided before any kubeconfig is read.
	code, _, errOut := call("cost", "--by", "queue", "--kubeconfig", "/nonexistent")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "--project")
}

func TestVersion(t *testing.T) {
	code, out, errOut := call("version")
	require.Equal(t, 0, code)
	// A test binary is no release: it reports dev.
	require.Equal(t, "runnel dev\n", out)
	require.Empty(t, errOut)
}
