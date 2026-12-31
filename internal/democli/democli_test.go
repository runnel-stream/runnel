package democli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/recipecli"
)

func rows(ids ...int) []byte {
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "{\"id\":%d,\"seen\":true}\n", id)
	}
	return []byte(b.String())
}

func TestCheck(t *testing.T) {
	require.NoError(t, check(rows(1, 2, 3), 3))
	require.NoError(t, check([]byte("{\"id\":1,\"seen\":true}\n\n{\"id\":2,\"seen\":true}"), 2), "an empty line and no last newline")
	require.ErrorContains(t, check(rows(1, 2, 2, 3), 3), "row 2 came twice")
	require.ErrorContains(t, check(rows(1, 3), 3), "row 2 is missing")
	require.ErrorContains(t, check(rows(1, 2), 3), "2 rows of 3")
	require.ErrorContains(t, check(rows(2, 1), 2), "row 1 is missing", "out of order")
	require.ErrorContains(t, check([]byte("{\"id\":1}\n"), 1), "not marked")
	require.ErrorContains(t, check([]byte("oops\n"), 1), "no JSON row")
	require.ErrorContains(t, check(nil, 1), "0 rows of 1")
}

func TestThousands(t *testing.T) {
	for n, want := range map[int]string{7: "7", 999: "999", 1000: "1,000", 20000: "20,000", 1234567: "1,234,567"} {
		require.Equal(t, want, thousands(n))
	}
}

// fakeSession plays a Run: work writes, loses its pod, and goes on.
type fakeSession struct {
	spec    map[string]any
	rills   []string
	states  []recipecli.RunState // one per read; the last is repeated
	reads   int
	out     []byte
	startOK error
}

func (f *fakeSession) StartPipeline(_ context.Context, p, e, name string, spec map[string]any, rills []string, _ io.Writer) (string, error) {
	f.spec, f.rills = spec, rills
	if p != project || e != env || name != pipeline {
		return "", fmt.Errorf("started %s/%s/%s", p, e, name)
	}
	return "survive-1", f.startOK
}

func (f *fakeSession) Run(context.Context, string, string, string) (recipecli.RunState, bool, error) {
	i := min(f.reads, len(f.states)-1)
	f.reads++
	return f.states[i], true, nil
}

func (f *fakeSession) Stream(_ context.Context, _, _, _, node, p string) ([]byte, error) {
	if node != victim || p != port {
		return nil, fmt.Errorf("read %s/%s", node, p)
	}
	return f.out, nil
}

func state(phase, workPhase string, attempt int, wrote int64) recipecli.RunState {
	n := recipecli.NodeState{ID: victim, Phase: workPhase, Attempt: attempt}
	n.Ports = append(n.Ports, struct {
		Name  string `json:"name"`
		Bytes int64  `json:"bytes"`
	}{port, wrote})
	return recipecli.RunState{Phase: phase, Namespace: "demo-dev", Nodes: []recipecli.NodeState{{ID: source, Phase: "running", Attempt: 1}, n}}
}

func setup(t *testing.T, f *fakeSession) *[]string {
	t.Helper()
	oldOpen, oldDelete, oldPoll, oldKill := open, deletePods, pollEvery, killAfter
	pollEvery, killAfter = time.Millisecond, time.Millisecond
	var deleted []string
	open = func(context.Context, io.Writer) (session, func(), error) { return f, func() {}, nil }
	deletePods = func(_ context.Context, ns, run, node string) ([]string, error) {
		deleted = append(deleted, ns+"/"+run+"/"+node)
		return []string{run + "-" + node + "-1"}, nil
	}
	t.Cleanup(func() { open, deletePods, pollEvery, killAfter = oldOpen, oldDelete, oldPoll, oldKill })
	return &deleted
}

func call(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := Main(context.Background(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestDemo(t *testing.T) {
	f := &fakeSession{out: rows(seq(1000)...), states: []recipecli.RunState{
		state("running", "pending", 1, 0),
		state("running", "running", 1, 100),
		state("running", "running", 1, 4096), // read again before the pod is deleted
		state("running", "backoff", 1, 4096),
		state("running", "running", 2, 5000),
		state("succeeded", "succeeded", 2, 9000),
	}}
	deleted := setup(t, f)
	code, out, errOut := call("--rows", "1000")
	require.Equal(t, 0, code, errOut)
	require.Equal(t, []string{"demo-dev/survive-1/work"}, *deleted, "one deletion, of work's pod, in the Run's namespace")
	require.Contains(t, out, "Deleted pod survive-1-work-1 without warning, after work had written 4.0 KiB")
	require.Contains(t, out, "work: backoff, attempt 1")
	require.Contains(t, out, "work: running, attempt 2")
	require.Contains(t, out, "rows 1 to 1,000, each once and in order. None lost, none twice.")
	require.Equal(t, rills, f.rills)
	nodes := f.spec["spec"].(map[string]any)["nodes"].([]any)
	require.Equal(t, 1000, nodes[0].(map[string]any)["config"].(map[string]any)["generate"].(map[string]any)["count"])
}

func TestDemoFindsALostRow(t *testing.T) {
	ids := seq(1000)
	f := &fakeSession{out: rows(append(ids[:500], ids[501:]...)...), states: []recipecli.RunState{
		state("running", "running", 1, 100),
		state("running", "running", 1, 100),
		state("succeeded", "succeeded", 2, 9000),
	}}
	setup(t, f)
	code, out, errOut := call("--rows", "1000")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "the check failed: row 501 is missing")
	require.NotContains(t, out, "None lost")
}

func TestDemoRunEndsTooSoonOrFails(t *testing.T) {
	f := &fakeSession{states: []recipecli.RunState{state("succeeded", "succeeded", 1, 9000)}}
	deleted := setup(t, f)
	code, _, errOut := call()
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "before the pod could be deleted")
	require.Empty(t, *deleted)

	f = &fakeSession{states: []recipecli.RunState{
		state("running", "running", 1, 100), state("running", "running", 1, 100),
		{Phase: "failed", Message: "node work failed"},
	}}
	setup(t, f)
	code, _, errOut = call()
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "failed: node work failed")
}

func TestDemoStartFails(t *testing.T) {
	f := &fakeSession{startOK: errors.New("the pipeline survive is not valid: no rill")}
	deleted := setup(t, f)
	code, _, errOut := call()
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "not valid")
	require.Empty(t, *deleted)
}

func TestUsage(t *testing.T) {
	setup(t, &fakeSession{})
	code, out, _ := call("--help")
	require.Equal(t, 0, code)
	require.Contains(t, out, "runnel demo shows a Run that survives the loss of a pod")
	require.Contains(t, out, "-rows")
	for _, args := range [][]string{{"--rows", "10"}, {"--rows", "20001"}, {"extra"}, {"--nope"}} {
		code, _, errOut := call(args...)
		require.Equal(t, 2, code, args)
		require.Contains(t, errOut, "runnel demo:")
	}
}

func seq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i + 1
	}
	return out
}
