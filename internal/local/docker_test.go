package local

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeDocker answers every call with out and err and records the calls.
type fakeDocker struct {
	out   string
	err   error
	calls [][]string
}

func (f *fakeDocker) Run(_ context.Context, args ...string) (string, error) {
	f.calls = append(f.calls, args)
	return f.out, f.err
}

func TestInspectNode(t *testing.T) {
	started := time.Date(2026, 12, 24, 10, 0, 0, 123, time.UTC)
	for name, tc := range map[string]struct {
		out  string
		err  error
		want node
	}{
		"running":           {out: "true 2026-12-24T10:00:00.000000123Z abc runnel-local\n", want: node{Running, started, "abc", "runnel-local"}},
		"stopped":           {out: "false 2026-12-24T10:00:00.000000123Z abc runnel-local\n", want: node{Stopped, started, "abc", "runnel-local"}},
		"no label":          {out: "true 2026-12-24T10:00:00.000000123Z abc \n", want: node{Running, started, "abc", ""}},
		"another label":     {out: "true 2026-12-24T10:00:00.000000123Z abc a b\n", want: node{Running, started, "abc", "a b"}},
		"no such object":    {out: "\n", err: errors.New("exit status 1: Error: No such object: runnel-local-control-plane")},
		"no such container": {err: errors.New("exit status 1: error: no such container: runnel-local-control-plane")},
	} {
		t.Run(name, func(t *testing.T) {
			d := &fakeDocker{out: tc.out, err: tc.err}
			got, err := inspectNode(context.Background(), d)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, [][]string{{"inspect", "--format",
				`{{.State.Running}} {{.State.StartedAt}} {{.Id}} {{index .Config.Labels "io.x-k8s.kind.cluster"}}`,
				"runnel-local-control-plane"}}, d.calls)
		})
	}

	// Anything else is an error, never "absent": up would create a second
	// cluster on it.
	down := errors.New("exit status 1: Cannot connect to the Docker daemon")
	_, err := inspectNode(context.Background(), &fakeDocker{err: down})
	require.ErrorIs(t, err, down)
	require.ErrorContains(t, err, NodeContainer)
	for _, out := range []string{"", "true", "maybe 2026-12-24T10:00:00Z abc x", "true yesterday abc x", "true 2026-12-24T10:00:00Z  x"} {
		_, err = inspectNode(context.Background(), &fakeDocker{out: out + "\n"})
		require.ErrorContains(t, err, "docker inspect "+NodeContainer+" answered", "%q", out)
	}
}

// script puts a shell script named docker first on PATH, in place of any
// real one.
func script(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte("#!/bin/sh\n"+body+"\n"), 0o755))
	t.Setenv("PATH", dir+":/bin:/usr/bin")
}

func TestCLI(t *testing.T) {
	ctx := context.Background()

	script(t, `echo "$@"; echo noise >&2`)
	out, err := CLI().Run(ctx, "info", "--format", "{{.NCPU}} x")
	require.NoError(t, err)
	require.Equal(t, "info --format {{.NCPU}} x\n", out, "stdout alone")

	script(t, `printf 'Cannot connect to the Docker daemon.\nIs it running?\n' >&2; exit 1`)
	_, err = CLI().Run(ctx, "info")
	require.EqualError(t, err, "exit status 1: Cannot connect to the Docker daemon. Is it running?")

	t.Setenv("PATH", t.TempDir())
	_, err = CLI().Run(ctx, "info")
	require.ErrorContains(t, err, "not found")
}

func TestCLITimeout(t *testing.T) {
	require.Equal(t, 30*time.Second, CLI().(cli).timeout)

	// The child holds the output open after its parent was killed.
	script(t, `sleep 20`)
	start := time.Now()
	_, err := cli{timeout: 100 * time.Millisecond}.Run(context.Background(), "info")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "no answer within 100ms")
	require.Less(t, time.Since(start), 10*time.Second)

	// The caller's own cancellation is not called a timeout.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = CLI().Run(ctx, "info")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, strings.Contains(err.Error(), "no answer"))
}
