//go:build kind

package kind

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
)

// ncPipelineJSON is the one-node Pipeline TestNodeClassOnKind applies in
// both environments: hello prints a line and ends. It names no class, so
// the environment's default applies. Its runs keep their pods for 10
// minutes, longer than the test needs to see where they ran.
const (
	ncPipeline     = "hello"
	ncPipelineJSON = `{
  "apiVersion": "runnel.stream/v1alpha1",
  "kind": "Pipeline",
  "metadata": {"name": "hello"},
  "spec": {
    "nodes": [
      {"id": "hello", "image": "%s", "recovery": "replay", "outputs": ["output"],
       "command": ["sh", "-c", "echo hello from $(hostname)"]}
    ],
    "retention": {"afterEnd": "10m"}
  }
}`
)

// TestNodeClassOnKind: an admin's NodeClass places a run's pods. The test
// creates a NodeClass that selects (and tolerates) the kind worker, and,
// through runnel mcp alone, a Project whose environment names it as its
// default; the class is listed by list_node_classes; a one-node Pipeline
// applied there runs to Succeeded with its pod on runnel-e2e-worker. A
// second environment names a class that does not exist: its run fails,
// its message saying so. NodeClasses are cluster-wide, so the class, the
// missing class's name and the Project are named uniquely, and the
// Project and the class are deleted at cleanup, also on failure.
func TestNodeClassOnKind(t *testing.T) {
	suffix := randHex(3)
	class := "kind-worker-" + suffix
	absent := "absent-" + suffix
	project := "nc-e2e-" + suffix
	const goodEnv, badEnv = "placed", "missing"

	nc := &v1.NodeClass{
		ObjectMeta: metav1.ObjectMeta{Name: class},
		Spec: v1.NodeClassSpec{
			Description:  "the kind worker (end-to-end test " + t.Name() + ")",
			NodeSelector: map[string]string{corev1.LabelHostname: WorkerNode},
			Tolerations: []corev1.Toleration{{
				Key: SpotTaintKey, Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule,
			}},
		},
	}
	require.NoError(t, cluster.c.Create(ctx(t), nc))
	t.Logf("created node class %s", class)
	t.Cleanup(func() {
		err := cluster.c.Delete(context.Background(), &v1.NodeClass{ObjectMeta: metav1.ObjectMeta{Name: class}})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting node class %s: %v", class, err)
		}
	})
	t.Cleanup(func() {
		if t.Failed() {
			dumpNodeClassProject(t, project, goodEnv, badEnv)
		}
		deleteNamedProject(t, project, project+"-"+goodEnv, project+"-"+badEnv)
	})

	agent := startMCP(t)
	in := func(env string, kv ...any) map[string]any {
		m := map[string]any{"project": project, "environment": env}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1]
		}
		return m
	}

	// 1. The class is listed for the agent to pick.
	r := agent.call("list_node_classes", map[string]any{})
	type listed struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	var classes struct {
		NodeClasses []listed `json:"nodeClasses"`
	}
	r.decode(t, &classes)
	require.True(t, slices.ContainsFunc(classes.NodeClasses, func(c listed) bool {
		return c.Name == class && c.Description == nc.Spec.Description
	}), "%s", r.shown())

	// 2. The Project, its environment's default class the worker's, and a
	// second environment naming a class that does not exist (accepted:
	// the operator checks it at run start).
	r = agent.call("create_project", in(goodEnv, "nodeClass", class))
	require.False(t, r.isError, "%s", r.shown())
	r = agent.call("add_environment", in(badEnv, "nodeClass", absent))
	require.False(t, r.isError, "%s", r.shown())

	var pl map[string]any
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(ncPipelineJSON, busybox)), &pl))
	for _, env := range []string{goodEnv, badEnv} {
		ncWaitReady(t, agent, in(env))
		ncApply(t, agent, in(env, "pipeline", pl))
	}

	// The project shows each environment's class.
	r = agent.call("get_project", map[string]any{"project": project})
	var p struct {
		Environments []struct {
			Name      string `json:"name"`
			NodeClass string `json:"nodeClass"`
		} `json:"environments"`
	}
	r.decode(t, &p)
	got := map[string]string{}
	for _, e := range p.Environments {
		got[e.Name] = e.NodeClass
	}
	require.Equal(t, map[string]string{goodEnv: class, badEnv: absent}, got, "%s", r.shown())

	// 3. A run in the placed environment succeeds, its pod on the worker.
	name, run := ncRun(t, agent, in(goodEnv))
	require.Equal(t, history.PhaseSucceeded, run.Phase, "run %s: %s", name, run.Message)
	var cr v1.Run
	require.NoError(t, cluster.c.Get(ctx(t), types.NamespacedName{Namespace: project + "-" + goodEnv, Name: name}, &cr))
	pods := runPods(t, &cr)
	require.NotEmpty(t, pods, "pods of run %s", name)
	for _, pod := range pods {
		require.Equal(t, WorkerNode, pod.Spec.NodeName, "pod %s", pod.Name)
		require.Equal(t, WorkerNode, pod.Spec.NodeSelector[corev1.LabelHostname], "pod %s nodeSelector", pod.Name)
		t.Logf("pod %s ran on %s", pod.Name, pod.Spec.NodeName)
	}

	// 4. A run in the environment whose class does not exist fails, and
	// says why.
	name, run = ncRun(t, agent, in(badEnv))
	require.Equal(t, history.PhaseFailed, run.Phase, "run %s: %s", name, run.Message)
	require.Contains(t, run.Message, "does not exist", "run %s", name)
	require.Contains(t, run.Message, absent, "run %s", name)
	t.Logf("run %s failed: %s", name, run.Message)
}

// ncRunView is what TestNodeClassOnKind reads of get_run.
type ncRunView struct {
	Phase   string `json:"phase"`
	Message string `json:"message"`
}

// ncWaitReady polls get_environment until the environment is Ready.
func ncWaitReady(t *testing.T, agent *mcpAgent, env map[string]any) {
	t.Helper()
	agent.poll(environmentReadyWait, fmt.Sprintf("environment %v to be Ready", env["environment"]), "get_environment", env,
		func(r toolResult) bool {
			var view struct {
				Phase string `json:"phase"`
			}
			return !r.isError && json.Unmarshal([]byte(r.text), &view) == nil && view.Phase == string(v1.EnvironmentReady)
		})
}

// ncApply applies the Pipeline through the environment's Bundle and waits
// until the operator finds it valid.
func ncApply(t *testing.T, agent *mcpAgent, args map[string]any) {
	t.Helper()
	r := agent.call("apply_pipeline", args)
	require.False(t, r.isError, "%s", r.shown())
	t.Logf("apply_pipeline in %v: %s", args["environment"], r.shown())
	get := map[string]any{"project": args["project"], "environment": args["environment"], "name": ncPipeline}
	agent.poll(bundleAppliedWait, "get_pipeline to show "+ncPipeline+" valid", "get_pipeline", get, func(r toolResult) bool {
		var g struct {
			Pipeline *struct {
				Valid bool `json:"valid"`
			} `json:"pipeline"`
		}
		return !r.isError && json.Unmarshal([]byte(r.text), &g) == nil && g.Pipeline != nil && g.Pipeline.Valid
	})
}

// ncRun starts a run of the Pipeline in the environment and waits until it
// has ended; it returns the run's name and its last get_run view.
func ncRun(t *testing.T, agent *mcpAgent, env map[string]any) (string, ncRunView) {
	t.Helper()
	args := func(kv ...any) map[string]any {
		m := map[string]any{"project": env["project"], "environment": env["environment"]}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1]
		}
		return m
	}
	r := agent.call("start_run", args("pipeline", ncPipeline))
	var started struct {
		Name string `json:"name"`
	}
	r.decode(t, &started)
	require.NotEmpty(t, started.Name, "%s", r.shown())
	t.Logf("started run %s in %v", started.Name, env["environment"])
	var run ncRunView
	agent.poll(mcpRunWait, "run "+started.Name+" to end", "get_run", args("run", started.Name), func(r toolResult) bool {
		if r.isError || json.Unmarshal([]byte(r.text), &run) != nil {
			return false
		}
		return run.Phase == history.PhaseSucceeded || run.Phase == history.PhaseFailed || run.Phase == history.PhaseCancelled
	})
	return started.Name, run
}

// deleteNamedProject deletes Project project and waits, up to
// environmentGoneWait, for it and namespaces to be gone. It runs at
// cleanup, where t's context has ended, and reports with t.Errorf.
func deleteNamedProject(t *testing.T, project string, namespaces ...string) {
	bg := context.Background()
	err := cluster.c.Delete(bg, &v1.Project{ObjectMeta: metav1.ObjectMeta{Name: project}})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Errorf("deleting project %s: %v", project, err)
		return
	}
	deadline := time.Now().Add(environmentGoneWait)
	for {
		gone := apierrors.IsNotFound(cluster.c.Get(bg, types.NamespacedName{Name: project}, &v1.Project{}))
		for _, ns := range namespaces {
			if !apierrors.IsNotFound(cluster.c.Get(bg, types.NamespacedName{Name: ns}, &corev1.Namespace{})) {
				gone = false
			}
		}
		if gone {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("project %s or its namespaces %v still there %v after deleting the project", project, namespaces, environmentGoneWait)
			return
		}
		time.Sleep(pollEvery)
	}
}

// dumpNodeClassProject prints the Project, and each environment's Runs,
// pods and events, for a failed TestNodeClassOnKind.
func dumpNodeClassProject(t *testing.T, project string, envs ...string) {
	section := func(title string, args ...string) {
		out, err := cluster.kubectlOutput(args...)
		if err != nil {
			out += "\n(" + err.Error() + ")"
		}
		t.Logf("==== %s ====\n%s", title, out)
	}
	section("project "+project, "get", "projects."+names.APIGroup, project, "-o", "yaml")
	section("node classes", "get", "nodeclasses."+names.APIGroup, "-o", "yaml")
	for _, env := range envs {
		ns := project + "-" + env
		section("runs in "+ns, "-n", ns, "get", "runs."+names.APIGroup, "-o", "yaml")
		section("pods in "+ns, "-n", ns, "get", "pods", "-o", "wide")
		section("events in "+ns, "-n", ns, "get", "events", "--sort-by=.lastTimestamp")
	}
	section("logs of "+names.ConsoleName, "-n", names.SystemNamespace, "logs", "-l", names.LabelAppName+"="+names.ConsoleName,
		"--all-containers", "--prefix", "--tail", projectLogTail)
}
