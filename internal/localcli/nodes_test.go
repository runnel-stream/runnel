package localcli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/install"
)

const nodesAnswer = `{"nodeClasses":[
 {"name":"gpu-l4-spot","description":"","resources":{},"nodes":2,"ready":2,"gpus":2,"oldestNodeCreatedAt":"2026-12-25T08:48:00Z","busyNodes":0,"idleSince":"2026-12-25T11:18:00Z"},
 {"name":"gpu-big","description":"","resources":{},"nodes":1,"ready":1,"gpus":8,"oldestNodeCreatedAt":"2026-12-25T11:00:00Z","busyNodes":0,"idleSince":"2026-12-25T11:45:00Z"},
 {"name":"gpu-new","description":"","resources":{},"nodes":1,"ready":0,"gpus":0,"oldestNodeCreatedAt":"2026-12-25T11:59:30Z","busyNodes":0,"idleSince":null},
 {"name":"fpga","description":"","resources":{},"nodes":1,"ready":1,"gpus":0,"extendedResources":{"example.com/fpga":2},"oldestNodeCreatedAt":"2026-12-22T12:00:00Z","busyNodes":0,"idleSince":"2026-12-24T12:00:00Z"},
 {"name":"none","description":"","resources":{},"nodes":0,"ready":0,"gpus":0,"oldestNodeCreatedAt":null,"busyNodes":0,"idleSince":null},
 {"name":"spot","description":"","resources":{},"nodes":3,"ready":3,"gpus":0,"oldestNodeCreatedAt":"2026-12-25T10:00:00Z","busyNodes":1,"idleSince":null}],
 "otherNodes":2,"nodesAsOf":"2026-12-25T12:00:00Z"}`

const nodesTable = `
NODE CLASS   NODES        GPUS                OLDEST  IDLE SINCE
gpu-l4-spot  2            2                   3h12m   42m ago
gpu-big      1            8                   60m     15m ago
gpu-new      1 (0 ready)  -                   30s     unknown
fpga         1            2 example.com/fpga  3d      24h ago
none         0            -                   -       -
spot         3            -                   120m    in use (1 of 3)
(other)      2
WARNING: GPU nodes of class gpu-l4-spot idle for 42m: the cluster's autoscaler normally removes them after its own delay; check what holds them (a minimum number of nodes, or other pods on them).
WARNING: nodes with example.com/fpga of class fpga idle for 24h: the cluster's autoscaler normally removes them after its own delay; check what holds them (a minimum number of nodes, or other pods on them).
`

func TestPrintNodes(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, printNodes([]byte(nodesAnswer), &out))
	require.Equal(t, nodesTable, out.String())
}

// The coordinators' line is there only with worker coordinators.
func TestPrintNodesCoordinators(t *testing.T) {
	with := func(c string) string {
		var out bytes.Buffer
		require.NoError(t, printNodes([]byte(strings.Replace(nodesAnswer, `"otherNodes"`, `"coordinators":`+c+`,"otherNodes"`, 1)), &out))
		return out.String()
	}
	require.Equal(t, "Coordinators: 3 worker coordinators on 3 machines, 1 base\n"+nodesTable, with(`{"workers":3,"machines":3,"base":1}`))
	require.Equal(t, "Coordinators: 0 worker coordinators on 1 machine, 1 base\n"+nodesTable, with(`{"workers":0,"machines":1,"base":1}`))
	require.Equal(t, nodesTable, with("null"))
}

func TestPrintNodesManyClasses(t *testing.T) {
	var cs []string
	for i := range fewClasses + 1 {
		cs = append(cs, fmt.Sprintf(`{"name":"c%d","nodes":%d,"ready":%d,"busyNodes":null,"idleSince":null}`, i, i/fewClasses, i/fewClasses))
	}
	var out bytes.Buffer
	require.NoError(t, printNodes([]byte(`{"nodeClasses":[`+strings.Join(cs, ",")+`],"otherNodes":0,"nodesAsOf":"2026-12-25T12:00:00Z","nodesMessage":"busyNodes and idleSince are unknown"}`), &out))
	require.Equal(t, `
NODE CLASS  NODES  GPUS  OLDEST  IDLE SINCE
c10         1      -     -       unknown
10 more node classes have no nodes.
Note: busyNodes and idleSince are unknown
`, out.String())
}

func TestPrintNodesNotCounted(t *testing.T) {
	require.ErrorContains(t, printNodes([]byte(`{"nodeClasses":[{"name":"a"}]}`), io.Discard), "does not count nodes")
	require.ErrorContains(t, printNodes([]byte(`{"nodeClasses":[],"nodesMessage":"may not list nodes"}`), io.Discard), "may not list nodes")
	require.Error(t, printNodes([]byte(`no`), io.Discard))
}

func TestGetNodeClasses(t *testing.T) {
	code := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/nodeclasses", r.URL.Path)
		require.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		w.WriteHeader(code)
		io.WriteString(w, `{"error":"boom"}`)
	}))
	defer srv.Close()
	b, err := getNodeClasses(t.Context(), srv.URL, "tok")
	require.NoError(t, err)
	require.Equal(t, `{"error":"boom"}`, string(b))
	code = http.StatusInternalServerError
	_, err = getNodeClasses(t.Context(), srv.URL, "tok")
	require.ErrorContains(t, err, "boom (HTTP 500)")
}

// fakeCluster is a cluster with an installed Runnel, by a kubeconfig of
// its own, and the console's answer to status.
func fakeCluster(t *testing.T, answer string, answerErr error) (kubeconfig string, asked *[]*install.KubeTarget) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"kind":"DeploymentList","apiVersion":"apps/v1","items":[]}`)
	}))
	t.Cleanup(srv.Close)
	kubeconfig = filepath.Join(t.TempDir(), "mine")
	require.NoError(t, os.WriteFile(kubeconfig, []byte(strings.ReplaceAll(`apiVersion: v1
kind: Config
current-context: mine
clusters: [{name: c, cluster: {server: "SERVER"}}]
contexts: [{name: mine, context: {cluster: c, user: u}}]
users: [{name: u, user: {token: t}}]
`, "SERVER", srv.URL)), 0o600))
	asked = &[]*install.KubeTarget{}
	old := readNodeClasses
	readNodeClasses = func(_ context.Context, target *install.KubeTarget) ([]byte, error) {
		*asked = append(*asked, target)
		return []byte(answer), answerErr
	}
	t.Cleanup(func() { readNodeClasses = old })
	return kubeconfig, asked
}

// With --kubeconfig or --context status is of that cluster; Docker and the
// local cluster are not asked.
func TestStatusOfACluster(t *testing.T) {
	f := setup(t, "dev")
	kubeconfig, asked := fakeCluster(t, nodesAnswer, nil)
	code, out, errOut := call("status", "--kubeconfig", kubeconfig, "--context", "mine")
	require.Equal(t, 0, code, errOut)
	require.Contains(t, out, "Context mine (cluster http://127.0.0.1:")
	require.NotContains(t, out, "Local cluster")
	require.Len(t, *asked, 1)
	require.Equal(t, "mine", (*asked)[0].Name)
	require.True(t, strings.HasSuffix(out, nodesTable), out)
	require.Empty(t, f.calls)

	fakeCluster(t, "", errors.New("no console"))
	code, _, errOut = call("status", "--kubeconfig", kubeconfig)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "no console")

	code, _, errOut = call("status", "--local", "--context", "mine")
	require.Equal(t, 2, code)
	require.Contains(t, errOut, "--local cannot be combined")
}

// Without a flag the user's kubeconfig is not read, and a stopped local
// cluster has no nodes to ask for.
func TestStatusLocalStopped(t *testing.T) {
	setup(t, "dev")
	_, asked := fakeCluster(t, nodesAnswer, nil)
	t.Setenv("KUBECONFIG", "/nonexistent")
	for _, args := range [][]string{{"status"}, {"status", "--local"}} {
		code, out, _ := call(args...)
		require.Equal(t, 0, code)
		require.Contains(t, out, "stopped")
		require.NotContains(t, out, "NODE CLASS")
	}
	require.Empty(t, *asked)
}

// The nodes are more than whether Runnel runs: when they cannot be read,
// status of the local cluster says so and succeeds.
func TestLocalNodes(t *testing.T) {
	f := setup(t, "dev")
	_, asked := fakeCluster(t, nodesAnswer, nil)
	var out bytes.Buffer
	localNodes(f.path)(t.Context(), &out)
	require.Equal(t, nodesTable, out.String())
	require.True(t, (*asked)[0].Local)

	fakeCluster(t, "", errors.New("no pod"))
	out.Reset()
	localNodes(f.path)(t.Context(), &out)
	require.Equal(t, "Node classes: not known (no pod)\n", out.String())
}
