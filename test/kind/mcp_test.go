//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/mcpcli"
)

// TestCinelabsStoryOnKind uses the Project of TestProjectEnvironmentOnKind
// (e2eProject, e2eEnvironment): the two tests run one after the other and
// each removes what an earlier run left.

// mcpPipeline is the three-node Pipeline the agent applies: read stands in
// for reading a dataset from Hugging Face, convert for converting it, and
// train for training on it: it counts the records it got and writes a
// summary line to stderr. Its runs keep their data for 10 minutes, longer
// than the test needs to read convert's stream (the kind overlay's default
// is 30 s). docs/guide/agents.md shows the same object.
const (
	mcpPipeline     = "hf-train"
	mcpRecords      = 100
	mcpFirstRecord  = "SAMPLE 1: HELLO FROM THE HUB"
	mcpTrainMarker  = "cinelabs-e2e-trained"
	mcpPipelineJSON = `{
  "apiVersion": "runnel.stream/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "hf-train"},
  "spec": {
    "nodes": [
      {"id": "read", "image": "%[1]s", "recovery": "replay", "outputs": ["output"],
       "command": ["sh", "-c", "for i in $(seq 1 100); do echo \"sample $i: hello from the hub\"; done"]},
      {"id": "convert", "image": "%[1]s", "recovery": "replay", "input": {}, "outputs": ["output"],
       "command": ["tr", "a-z", "A-Z"]},
      {"id": "train", "image": "%[1]s", "recovery": "replay", "input": {}, "outputs": ["output"],
       "command": ["sh", "-c", "n=$(wc -l | tr -d ' '); echo \"cinelabs-e2e-trained records=$n\" >&2; echo \"model trained on $n records\""]}
    ],
    "edges": [
      {"from": "read", "port": "output", "to": "convert"},
      {"from": "convert", "port": "output", "to": "train"}
    ],
    "retention": {"afterEnd": "10m"}
  }
}`
)

const (
	// mcpStartWait bounds runnel mcp's startup and the MCP handshake: the
	// kubeconfig, the console's token, the port-forward and initialize.
	mcpStartWait = time.Minute
	// mcpCallWait bounds one tool call; a Bundle write waits up to 60 s
	// for the applier and the operator.
	mcpCallWait = 90 * time.Second
	// mcpRunWait bounds the run reaching Succeeded.
	mcpRunWait = 5 * time.Minute
	// mcpStopWait bounds runnel mcp returning once its stdin ends.
	mcpStopWait = 15 * time.Second
	// mcpShown is how much of a tool result a failure prints.
	mcpShown = 4 << 10
	// mcpPollEvery is how often a wait calls its tool again.
	mcpPollEvery = 2 * time.Second
)

// mcpAgent is an MCP client session with runnel mcp, run in-process on
// pipes, as a coding agent would launch it.
type mcpAgent struct {
	t       *testing.T
	session *mcp.ClientSession
	stderr  *syncBuffer
}

// toolResult is one tool call's outcome: isError, and its text (the tool's
// JSON or its error message).
type toolResult struct {
	name    string
	isError bool
	text    string
}

// shown is r's text cut to mcpShown bytes, for a failure message.
func (r toolResult) shown() string {
	s := r.text
	if len(s) > mcpShown {
		s = s[:mcpShown] + fmt.Sprintf("... (%d bytes in all)", len(r.text))
	}
	if r.isError {
		return r.name + " (error result): " + s
	}
	return r.name + ": " + s
}

// decode unmarshals r's text into v; it fails the test when r is an
// error result or not JSON.
func (r toolResult) decode(t *testing.T, v any) {
	t.Helper()
	require.False(t, r.isError, "%s", r.shown())
	require.NoError(t, json.Unmarshal([]byte(r.text), v), "%s", r.shown())
}

// startMCP runs runnel mcp (mcpcli.Main) with the guarded kubeconfig and
// context on pipes, and connects an MCP client to it. At cleanup the
// session closes, which ends runnel mcp's stdin, and the test waits for it
// to return.
func startMCP(t *testing.T) *mcpAgent {
	t.Helper()
	inR, inW := io.Pipe()   // the client writes, runnel mcp reads
	outR, outW := io.Pipe() // runnel mcp writes, the client reads
	stderr := &syncBuffer{}
	done := make(chan int, 1)
	go func() {
		code := mcpcli.Main([]string{"--kubeconfig", cluster.kubeconfig, "--context", KubeContext}, inR, outW, stderr)
		outW.Close()
		inR.Close()
		done <- code
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "runnel-kind-e2e", Version: "1"}, nil)
	cctx, cancel := context.WithTimeout(ctx(t), mcpStartWait)
	defer cancel()
	session, err := client.Connect(cctx, &mcp.IOTransport{Reader: outR, Writer: inW}, nil)
	if err != nil {
		inW.Close()
		t.Fatalf("connecting to runnel mcp: %v\nits stderr:\n%s", err, stderr.String())
	}
	t.Cleanup(func() {
		_ = session.Close()
		inW.Close()
		select {
		case code := <-done:
			if code != 0 {
				t.Errorf("runnel mcp exited %d; stderr:\n%s", code, stderr.String())
			}
		case <-time.After(mcpStopWait):
			t.Errorf("runnel mcp still running %v after its stdin ended; stderr:\n%s", mcpStopWait, stderr.String())
		}
	})
	require.Contains(t, stderr.String(), "runnel mcp: context "+KubeContext, "runnel mcp names the context it uses")
	return &mcpAgent{t: t, session: session, stderr: stderr}
}

// call calls tool name with args. A transport or protocol failure fails
// the test; an error result is returned for the caller to judge.
func (a *mcpAgent) call(name string, args map[string]any) toolResult {
	a.t.Helper()
	cctx, cancel := context.WithTimeout(ctx(a.t), mcpCallWait)
	defer cancel()
	res, err := a.session.CallTool(cctx, &mcp.CallToolParams{Name: name, Arguments: args})
	require.NoError(a.t, err, "tools/call %s; runnel mcp stderr:\n%s", name, a.stderr.String())
	var text strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text.WriteString(tc.Text)
		}
	}
	return toolResult{name: name, isError: res.IsError, text: text.String()}
}

// poll calls tool name with args until done holds of its result, every
// mcpPollEvery; it fails the test after timeout, printing the last result.
func (a *mcpAgent) poll(timeout time.Duration, what, name string, args map[string]any, done func(toolResult) bool) toolResult {
	a.t.Helper()
	deadline := time.Now().Add(timeout)
	var last toolResult
	for {
		last = a.call(name, args)
		if done(last) {
			return last
		}
		if time.Now().After(deadline) {
			a.t.Fatalf("timed out after %v waiting for %s; last result: %s", timeout, what, last.shown())
		}
		time.Sleep(mcpPollEvery)
	}
}

// mcpNamed is an item of a tool's list, by name.
type mcpNamed struct {
	Name string `json:"name"`
}

// mcpGraphEnv is an environment of the graph tool's answer.
type mcpGraphEnv struct {
	Name  string `json:"name"`
	Nodes []struct {
		ID    string `json:"id"`
		Kind  string `json:"kind"`
		Phase string `json:"phase"`
	} `json:"nodes"`
	Edges []struct {
		From string `json:"from"`
		To   string `json:"to"`
	} `json:"edges"`
}

// TestCinelabsStoryOnKind: the story of a coding agent building a training
// pipeline in a dev environment, told through runnel mcp alone. Over stdio
// with the guarded kubeconfig and context, the agent creates a Project
// with a dev environment, waits for it to be Ready, applies a three-node
// Pipeline (read → convert → train) through the environment's Bundle,
// starts a Run, waits for it to succeed, reads the head of convert's
// stream, finds train's summary in its logs, sees the three nodes
// Succeeded in the project's graph, and removes the environment. The
// Project itself (no tool deletes one) is deleted at cleanup with the
// guarded client.
func TestCinelabsStoryOnKind(t *testing.T) {
	removeLeftoverProject(t)
	t.Cleanup(func() {
		if t.Failed() {
			dumpProject(t)
		}
		deleteProject(t)
	})

	agent := startMCP(t)
	env := map[string]any{"project": e2eProject, "environment": e2eEnvironment}
	with := func(kv ...any) map[string]any {
		m := map[string]any{"project": e2eProject, "environment": e2eEnvironment}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1]
		}
		return m
	}

	// 0. The tools the story uses are listed.
	lctx, lcancel := context.WithTimeout(ctx(t), mcpCallWait)
	tools, err := agent.session.ListTools(lctx, nil)
	lcancel()
	require.NoError(t, err, "tools/list")
	var listed []string
	for _, tl := range tools.Tools {
		listed = append(listed, tl.Name)
	}
	for _, want := range []string{"create_project", "get_environment", "apply_pipeline", "start_run", "get_run",
		"read_stream", "run_logs", "graph", "remove_environment", "get_project"} {
		require.Contains(t, listed, want, "tools/list")
	}

	// 1. The Project with its dev environment.
	r := agent.call("create_project", env)
	require.False(t, r.isError, "%s", r.shown())
	t.Logf("create_project: %s", r.shown())

	// 2. Ready. Until then get_environment answers an error result.
	var view struct {
		Namespace string `json:"namespace"`
		Phase     string `json:"phase"`
	}
	r = agent.poll(environmentReadyWait, "get_environment to show phase Ready", "get_environment", env, func(r toolResult) bool {
		if r.isError {
			return false
		}
		return json.Unmarshal([]byte(r.text), &view) == nil && view.Phase == string(v1.EnvironmentReady)
	})
	require.Equal(t, e2eNamespace, view.Namespace, "%s", r.shown())
	t.Logf("environment %s/%s is Ready in namespace %s", e2eProject, e2eEnvironment, view.Namespace)

	// 3. The Pipeline, through the Bundle.
	var pl map[string]any
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(mcpPipelineJSON, busybox)), &pl))
	r = agent.call("apply_pipeline", with("pipeline", pl))
	t.Logf("apply_pipeline: %s", r.shown())
	var applied struct {
		Revision     int64  `json:"revision"`
		Applied      *bool  `json:"applied"`
		Valid        *bool  `json:"valid"`
		ValidMessage string `json:"validMessage"`
		Written      bool   `json:"written"`
		ResultKnown  *bool  `json:"resultKnown"`
	}
	r.decode(t, &applied)
	if applied.ResultKnown != nil && !*applied.ResultKnown {
		// The 60 s wait ran out; the write stays. Look again, as the
		// tool's description says.
		t.Logf("apply_pipeline: outcome not known yet; polling get_pipeline")
		agent.poll(bundleAppliedWait, "get_pipeline to show "+mcpPipeline+" valid", "get_pipeline", with("name", mcpPipeline), func(r toolResult) bool {
			var g struct {
				Pipeline *struct {
					Valid bool `json:"valid"`
				} `json:"pipeline"`
			}
			return !r.isError && json.Unmarshal([]byte(r.text), &g) == nil && g.Pipeline != nil && g.Pipeline.Valid
		})
	} else {
		require.NotNil(t, applied.Applied, "%s", r.shown())
		require.True(t, *applied.Applied, "%s", r.shown())
		require.NotNil(t, applied.Valid, "%s", r.shown())
		require.True(t, *applied.Valid, "pipeline not valid: %s", applied.ValidMessage)
	}

	// 4. A run.
	r = agent.call("start_run", with("pipeline", mcpPipeline))
	var started struct {
		Name string `json:"name"`
	}
	r.decode(t, &started)
	require.NotEmpty(t, started.Name, "%s", r.shown())
	t.Logf("started run %s through runnel mcp", started.Name)

	// 5. Succeeded.
	var run struct {
		Phase   string `json:"phase"`
		Message string `json:"message"`
		Nodes   []struct {
			ID    string `json:"id"`
			Phase string `json:"phase"`
		} `json:"nodes"`
	}
	seen := ""
	r = agent.poll(mcpRunWait, "run "+started.Name+" to finish", "get_run", with("run", started.Name), func(r toolResult) bool {
		if r.isError || json.Unmarshal([]byte(r.text), &run) != nil {
			return false
		}
		if run.Phase != seen {
			t.Logf("get_run: run %s is %s", started.Name, run.Phase)
			seen = run.Phase
		}
		return run.Phase == history.PhaseSucceeded || run.Phase == history.PhaseFailed
	})
	require.Equal(t, history.PhaseSucceeded, run.Phase, "%s", r.shown())
	require.Len(t, run.Nodes, 3, "%s", r.shown())

	// 6. The head of convert's stream: the first record, converted. Read
	// first, while the run's data is surely kept.
	r = agent.call("read_stream", with("run", started.Name, "node", "convert", "mode", "head", "records", 5))
	var sample struct {
		Records   []string `json:"records"`
		Truncated bool     `json:"truncated"`
	}
	r.decode(t, &sample)
	require.NotEmpty(t, sample.Records, "%s", r.shown())
	require.Equal(t, mcpFirstRecord, sample.Records[0], "%s", r.shown())
	require.Len(t, sample.Records, 5, "%s", r.shown())
	require.True(t, sample.Truncated, "convert wrote %d records, more than 5: %s", mcpRecords, r.shown())

	// The tail ends with the last record.
	r = agent.call("read_stream", with("run", started.Name, "node", "convert", "mode", "tail", "records", 1))
	r.decode(t, &sample)
	require.Equal(t, []string{fmt.Sprintf("SAMPLE %d: HELLO FROM THE HUB", mcpRecords)}, sample.Records, "%s", r.shown())

	// 7. train's logs hold its summary.
	r = agent.call("run_logs", with("run", started.Name, "node", "train", "tail", 50))
	var logs struct {
		Log       string `json:"log"`
		Lines     int    `json:"lines"`
		Truncated bool   `json:"truncated"`
	}
	r.decode(t, &logs)
	require.Contains(t, logs.Log, mcpTrainMarker, "%s", r.shown())
	require.Regexp(t, mcpTrainMarker+` records=`+fmt.Sprint(mcpRecords)+`\b`, logs.Log, "%s", r.shown())

	// 8. The graph: the three nodes of the pipeline, Succeeded.
	r = agent.call("graph", map[string]any{"project": e2eProject})
	var graph struct {
		Environments []mcpGraphEnv `json:"environments"`
	}
	r.decode(t, &graph)
	i := slices.IndexFunc(graph.Environments, func(e mcpGraphEnv) bool { return e.Name == e2eEnvironment })
	require.GreaterOrEqual(t, i, 0, "%s", r.shown())
	phases := map[string]string{}
	for _, n := range graph.Environments[i].Nodes {
		if n.Kind == "node" {
			phases[n.ID] = n.Phase
		}
	}
	succeeded := string(v1.NodeSucceeded)
	require.Equal(t, map[string]string{
		mcpPipeline + "/read":    succeeded,
		mcpPipeline + "/convert": succeeded,
		mcpPipeline + "/train":   succeeded,
	}, phases, "%s", r.shown())
	require.Len(t, graph.Environments[i].Edges, 2, "%s", r.shown())

	// 9. The environment removed; get_project then lists it no more.
	r = agent.call("remove_environment", env)
	require.False(t, r.isError, "%s", r.shown())
	t.Logf("remove_environment: %s", r.shown())
	agent.poll(environmentGoneWait, "get_project to list no environment "+e2eEnvironment, "get_project",
		map[string]any{"project": e2eProject}, func(r toolResult) bool {
			var p struct {
				Environments []mcpNamed `json:"environments"`
			}
			if r.isError || json.Unmarshal([]byte(r.text), &p) != nil {
				return false
			}
			return !slices.ContainsFunc(p.Environments, func(e mcpNamed) bool { return e.Name == e2eEnvironment })
		})
	waitFor(t, environmentGoneWait, "namespace "+e2eNamespace+" to be gone", func() bool {
		return namespaceGone(t, e2eNamespace)
	})
}
