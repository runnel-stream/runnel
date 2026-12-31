package localcli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"runnel.stream/runnel/internal/consolecli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local"
)

// fake is a Docker with a stopped node and an installer; its API server on
// loopback answers every request with an empty list.
type fake struct {
	path       string
	absent     bool
	calls      []string
	opt        install.Options
	installErr error
	console    *consolecli.Options
	consoleErr error
}

func (f *fake) Run(_ context.Context, args ...string) (string, error) {
	switch args[0] {
	case "info":
		return "4 8589934592\n", nil
	case "inspect":
		if f.absent {
			return "", errors.New("Error: No such object")
		}
		return "false 2026-12-24T10:00:00Z abc runnel-local\n", nil
	}
	f.calls = append(f.calls, "docker "+args[0])
	return "", nil
}

func (f *fake) Create(context.Context, string) error { panic("the node exists") }
func (f *fake) ExportKubeconfig(string) error        { panic("the kubeconfig exists") }
func (f *fake) Delete(string) error                  { f.calls = append(f.calls, "delete"); return nil }
func (f *fake) version(v string) (restore func()) {
	old := cliVersion
	cliVersion = func() string { return v }
	return func() { cliVersion = old }
}

func setup(t *testing.T, version string) *fake {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"kind":"DeploymentList","apiVersion":"apps/v1","items":[]}`)
	}))
	t.Cleanup(srv.Close)
	f := &fake{path: filepath.Join(t.TempDir(), "kubeconfig")}
	require.NoError(t, os.WriteFile(f.path, []byte(strings.NewReplacer("SERVER", srv.URL, "NAME", local.KubeContext).Replace(`apiVersion: v1
kind: Config
current-context: NAME
clusters: [{name: NAME, cluster: {server: "SERVER"}}]
contexts: [{name: NAME, context: {cluster: NAME, user: NAME}}]
users: [{name: NAME, user: {token: t}}]
`)), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(f.path), "owner"), []byte("abc\n"), 0o600))
	oldDeps, oldConsole := deps, runConsole
	oldSample := startSample
	startSample = func(context.Context, io.Writer) (string, error) { return "", nil }
	t.Cleanup(func() { startSample = oldSample })
	deps = func() (local.Deps, error) {
		return local.Deps{Docker: f, Cluster: f, KubeconfigPath: f.path,
			Install: func(_ context.Context, _ *rest.Config, opt install.Options, _ io.Writer) error {
				f.calls, f.opt = append(f.calls, "install"), opt
				return f.installErr
			}}, nil
	}
	runConsole = func(_ context.Context, opt consolecli.Options, _ io.Writer) error {
		f.console = &opt
		return f.consoleErr
	}
	restore := f.version(version)
	t.Cleanup(func() { deps, runConsole = oldDeps, oldConsole; restore() })
	return f
}

func call(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := Main(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestUpNeedsTag(t *testing.T) {
	f := setup(t, "dev")
	code, _, errOut := call("up")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "this build has no version; give --tag")
	require.Empty(t, f.calls)
}

func TestUpNoConsole(t *testing.T) {
	f := setup(t, "dev")
	code, out, errOut := call("up", "--tag", "0.1.0", "--no-console")
	require.Equal(t, 0, code, errOut)
	require.Contains(t, out, "For an agent: runnel mcp --local\n")
	require.Contains(t, out, "Stop it with: runnel down   (keeps your data; --delete-data removes it)\n")
	require.Contains(t, out, "runnel console --local")
	require.Equal(t, []string{"docker start", "install"}, f.calls)
	require.Equal(t, "0.1.0", f.opt.Tag)
	require.Equal(t, "dev", f.opt.Version)
	require.Equal(t, install.DefaultRegistry, f.opt.Registry)
	require.Equal(t, 5*time.Minute, f.opt.Wait)
	require.Nil(t, f.console)
}

func TestUpOpensConsole(t *testing.T) {
	f := setup(t, "v0.2.0")
	code, _, errOut := call("up", "--registry", "localhost:5000", "--wait", "1m")
	require.Equal(t, 0, code, errOut)
	require.Equal(t, "0.2.0", f.opt.Tag, "a release installs its own images")
	require.Equal(t, "v0.2.0", f.opt.Version)
	require.Equal(t, "localhost:5000", f.opt.Registry)
	require.NotNil(t, f.console)
	require.True(t, f.console.Open)
	require.Equal(t, time.Minute, f.console.Wait)
	require.Equal(t, local.KubeContext, f.console.Target.Name)
	require.Empty(t, f.console.Kubeconfig)

	f.consoleErr = errors.New("no pod")
	code, _, errOut = call("up")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "no pod")
}

func TestUpFails(t *testing.T) {
	f := setup(t, "v0.2.0")
	f.installErr = errors.New("boom")
	code, out, errOut := call("up")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "runnel up: ")
	require.Contains(t, errOut, "boom")
	require.NotContains(t, out, "For an agent")
	require.Nil(t, f.console)
}

func TestUsage(t *testing.T) {
	f := setup(t, "v0.2.0")
	for _, args := range [][]string{
		{"up", "--bogus"}, {"up", "extra"}, {"up", "--tag", "a b"}, {"up", "--registry", "A B"}, {"up", "--wait", "-1s"},
		{"down", "--bogus"}, {"down", "extra"}, {"status", "--bogus"}, {"status", "extra"},
	} {
		code, _, errOut := call(args...)
		require.Equal(t, 2, code, "%v", args)
		require.Contains(t, errOut, "runnel "+args[0]+" --help", "%v", args)
	}
	for cmd, want := range map[string]string{"up": "--no-console", "down": "--delete-data", "status": "runnel status"} {
		code, out, _ := call(cmd, "--help")
		require.Equal(t, 0, code)
		require.Contains(t, out, want)
	}
	require.Empty(t, f.calls)
}

func TestDown(t *testing.T) {
	f := setup(t, "dev")
	code, out, _ := call("down")
	require.Equal(t, 0, code)
	require.Contains(t, out, "Your data is kept")
	require.Equal(t, []string{"docker stop"}, f.calls)

	f.calls = nil
	code, out, _ = call("down", "--delete-data")
	require.Equal(t, 0, code)
	require.Contains(t, out, "all its data")
	require.Equal(t, []string{"delete"}, f.calls)

	f.absent = true
	code, out, _ = call("down", "--delete-data")
	require.Equal(t, 0, code)
	require.Contains(t, out, "Nothing to delete.")

	require.NoError(t, os.WriteFile(f.path, []byte("{}"), 0o600))
	code, _, errOut := call("down")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, f.path)
}

func TestForeignContainer(t *testing.T) {
	f := setup(t, "v0.2.0")
	require.NoError(t, os.Remove(filepath.Join(filepath.Dir(f.path), "owner")))
	for _, args := range [][]string{{"up"}, {"down"}, {"down", "--delete-data"}} {
		code, _, errOut := call(args...)
		require.Equal(t, 1, code, "%v", args)
		require.Contains(t, errOut, "Runnel did not create it", "%v", args)
	}
	code, out, _ := call("status")
	require.Equal(t, 0, code)
	require.Contains(t, out, "Runnel did not create it")
	require.Empty(t, f.calls)
}

func TestWaitHelp(t *testing.T) {
	setup(t, "v0.2.0")
	_, out, _ := call("up", "--help")
	require.Contains(t, out, "0 means do not wait")
}

func TestStatus(t *testing.T) {
	f := setup(t, "dev")
	code, out, _ := call("status")
	require.Equal(t, 0, code)
	require.Contains(t, out, "stopped")
	require.Empty(t, f.calls)
}

func TestInterrupted(t *testing.T) {
	f := setup(t, "v0.2.0")
	ctx, cancel := context.WithCancel(context.Background())
	f.installErr = context.Canceled
	cancel()
	var stdout, stderr bytes.Buffer
	require.Equal(t, 1, Main(ctx, []string{"up"}, &stdout, &stderr))
	require.Contains(t, stderr.String(), "run it again")
}

func TestUpSample(t *testing.T) {
	f := setup(t, "v0.2.0")
	var asked int
	startSample = func(_ context.Context, out io.Writer) (string, error) {
		asked++
		return "/projects/demo/dev/pipelines/first-pipeline/runs/r1", nil
	}
	code, _, errOut := call("up")
	require.Equal(t, 0, code, errOut)
	require.Equal(t, "/projects/demo/dev/pipelines/first-pipeline/runs/r1", f.console.Route, "the console opens on the Run")

	code, _, _ = call("up", "--no-sample")
	require.Equal(t, 0, code)
	require.Equal(t, 1, asked, "--no-sample starts none")
	require.Empty(t, f.console.Route)

	code, _, _ = call("up", "--wait", "0")
	require.Equal(t, 0, code)
	require.Equal(t, 1, asked, "without waiting for Runnel there is nothing to start a Run on")

	// A sample that does not start costs the installation nothing.
	startSample = func(context.Context, io.Writer) (string, error) { return "", errors.New("no rill") }
	code, out, errOut := call("up")
	require.Equal(t, 0, code, errOut)
	require.Contains(t, out, "The sample Run did not start (no rill); Runnel itself is installed.")
	require.Empty(t, f.console.Route)
}
