package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/shim"
)

func TestMain(m *testing.M) {
	// Never the container's file: a test that ends in a final exit writes
	// here unless it points terminationLog elsewhere itself.
	dir, err := os.MkdirTemp("", "shim-main")
	if err != nil {
		panic(err)
	}
	terminationLog = filepath.Join(dir, "termination-log")
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func selfBytes(t *testing.T) []byte {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	exe, err = filepath.EvalSymlinks(exe)
	require.NoError(t, err)
	b, err := os.ReadFile(exe)
	require.NoError(t, err)
	return b
}

func TestInstallCopiesSelf(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "a", "b", "shim")
	var stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"install", dest}, &stderr), stderr.String())

	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.True(t, bytes.Equal(selfBytes(t), got), "the installed file differs from the running executable")
	fi, err := os.Stat(dest)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o755), fi.Mode().Perm())
	entries, err := os.ReadDir(filepath.Dir(dest))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temporary file left behind")
}

func TestInstallOverwrites(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "shim")
	require.NoError(t, os.WriteFile(dest, []byte("old"), 0o600))
	var stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"install", dest}, &stderr), stderr.String())

	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.True(t, bytes.Equal(selfBytes(t), got), "the installed file differs from the running executable")
	fi, err := os.Stat(dest)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o755), fi.Mode().Perm())
}

func TestInstallFailureExits1(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	var stderr bytes.Buffer
	require.Equal(t, 1, run([]string{"install", filepath.Join(blocker, "shim")}, &stderr))
	require.NotEmpty(t, stderr.String())
}

func TestUsageErrorsExit2(t *testing.T) {
	for _, args := range [][]string{nil, {"install"}, {"install", "a", "b"}, {"cat"}, {"--"}} {
		var stderr bytes.Buffer
		require.Equal(t, 2, run(args, &stderr), "%q", args)
		require.Contains(t, stderr.String(), "usage", "%q", args)
	}
}

// TestTLSFlags: a CA bundle without the name to verify the coordinator
// under is refused.
func TestTLSFlags(t *testing.T) {
	t.Setenv(shim.EnvCoordinatorAddr, "127.0.0.1:1")
	t.Setenv(shim.EnvToken, "tok")
	t.Setenv(shim.EnvCAFile, filepath.Join(t.TempDir(), "ca.crt"))
	t.Setenv(shim.EnvServerName, "")
	tlog := filepath.Join(t.TempDir(), "termination-log")
	defer func(prev string) { terminationLog = prev }(terminationLog)
	terminationLog = tlog
	var stderr bytes.Buffer
	require.Equal(t, shim.ExitFatal, run([]string{"--", "true"}, &stderr))
	require.Contains(t, stderr.String(), shim.EnvServerName)
	got, err := os.ReadFile(tlog)
	require.NoError(t, err)
	require.Contains(t, string(got), shim.EnvServerName, "the reason reaches the termination log")
}
