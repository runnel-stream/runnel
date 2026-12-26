package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
)

type graphJSON struct {
	Environments []struct {
		Name  string `json:"name"`
		Nodes []struct {
			ID       string `json:"id"`
			Kind     string `json:"kind"`
			Pipeline string `json:"pipeline"`
			Label    string `json:"label"`
			Phase    string `json:"phase"`
		} `json:"nodes"`
		Edges []struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"edges"`
	} `json:"environments"`
}

func TestGraphShape(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	require.NoError(t, e.c.Create(ctx, pipeline(ns, "etl")))
	require.NoError(t, e.c.Create(ctx, &v1alpha1.Queue{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "inbox"},
		Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "etl"}}}))
	// An older Run, then the newest: the phases are the newest's.
	for i, nodes := range [][]v1alpha1.NodeStatus{
		{{ID: "read", Phase: v1alpha1.NodeFailed}, {ID: "write", Phase: v1alpha1.NodeFailed}},
		{{ID: "read", Phase: v1alpha1.NodeSucceeded}, {ID: "write", Phase: v1alpha1.NodeRunning}},
	} {
		run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "etl-" + string(rune('0'+i))},
			Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "etl"}}}
		require.NoError(t, e.c.Create(ctx, run))
		run.Status.Nodes = nodes
		require.NoError(t, e.c.Status().Update(ctx, run))
	}
	// An environment not Ready is listed, empty.
	p := e.project("cinelabs")
	p.Spec.Environments = append(p.Spec.Environments, v1alpha1.Environment{Name: "prod"})
	require.NoError(t, e.c.Update(ctx, p))

	w := e.do("GET", "/api/projects/cinelabs/graph", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	g := decodeBody[graphJSON](t, w)
	require.Len(t, g.Environments, 2)
	dev := g.Environments[0]
	require.Equal(t, "dev", dev.Name)
	require.Len(t, dev.Nodes, 3)
	type node struct{ id, kind, pipeline, label, phase string }
	var nodes []node
	for _, n := range dev.Nodes {
		nodes = append(nodes, node{n.ID, n.Kind, n.Pipeline, n.Label, n.Phase})
	}
	require.ElementsMatch(t, []node{
		{"etl/read", "node", "etl", "read", "Succeeded"},
		{"etl/write", "node", "etl", "write", "Running"},
		{"queue/inbox", "queue", "etl", "inbox", "idle"},
	}, nodes)
	require.Len(t, dev.Edges, 2)
	type edge struct{ from, to string }
	var edges []edge
	for _, x := range dev.Edges {
		edges = append(edges, edge{x.From, x.To})
	}
	require.ElementsMatch(t, []edge{{"etl/read", "etl/write"}, {"queue/inbox", "etl/read"}}, edges)

	require.Equal(t, "prod", g.Environments[1].Name)
	raw := decodeBody[struct {
		Environments []json.RawMessage `json:"environments"`
	}](t, w)
	require.JSONEq(t, `{"name":"prod","nodes":[],"edges":[]}`, string(raw.Environments[1]))

	w = e.do("GET", "/api/projects/nobody/graph", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	w = e.do("GET", "/api/projects/Bad..Name/graph", "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

// buildGraph survives what the API server would not let through or what
// is still being made: a Pipeline without nodes, an edge to a node that is
// not there, a queue without a pipeline or to one that is missing.
func TestGraphGuards(t *testing.T) {
	pipelines := []v1alpha1.Pipeline{
		{ObjectMeta: metav1.ObjectMeta{Name: "empty"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "one"}, Spec: v1alpha1.PipelineSpec{
			Nodes: []v1alpha1.Node{{ID: "a"}},
			Edges: []v1alpha1.Edge{{From: "a", To: "ghost"}, {From: "ghost", To: "a"}},
		}},
	}
	queues := []v1alpha1.Queue{
		{ObjectMeta: metav1.ObjectMeta{Name: "unset"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "missing"}, Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "nope"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "toempty"}, Spec: v1alpha1.QueueSpec{PipelineRef: &corev1.LocalObjectReference{Name: "empty"}}},
	}
	g := buildGraph("dev", pipelines, queues, nil)
	require.Equal(t, "dev", g.Name)
	require.Len(t, g.Nodes, 4) // one/a and three queues
	require.Empty(t, g.Edges)
	for _, n := range g.Nodes {
		require.Equal(t, "idle", n.Phase)
	}
	// Several ports between the same two nodes are one edge.
	g = buildGraph("dev", []v1alpha1.Pipeline{{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Spec: v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{{ID: "a"}, {ID: "b"}},
		Edges: []v1alpha1.Edge{{From: "a", Port: "x", To: "b"}, {From: "a", Port: "y", To: "b"}},
	}}}, nil, nil)
	require.Equal(t, []graphEdge{{From: "p/a", To: "p/b"}}, g.Edges)

	g = buildGraph("dev", nil, nil, nil)
	require.NotNil(t, g.Nodes)
	require.NotNil(t, g.Edges)
}

// A node of a Pipeline whose newest Run is active but has no phase for the
// node yet (Pending: no node statuses at all) shows the Run's phase, not
// idle; a Run that ended without reaching the node leaves it idle.
func TestGraphActiveRunWithoutNodePhase(t *testing.T) {
	p := v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Name: "p"}, Spec: v1alpha1.PipelineSpec{
		Nodes: []v1alpha1.Node{{ID: "a"}, {ID: "b"}}, Edges: []v1alpha1.Edge{{From: "a", To: "b"}}}}
	run := func(phase v1alpha1.RunPhase, nodes ...v1alpha1.NodeStatus) []v1alpha1.Run {
		return []v1alpha1.Run{{ObjectMeta: metav1.ObjectMeta{Name: "r"},
			Spec:   v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "p"}},
			Status: v1alpha1.RunStatus{Phase: phase, Nodes: nodes}}}
	}
	phases := func(runs []v1alpha1.Run) map[string]string {
		out := map[string]string{}
		for _, n := range buildGraph("dev", []v1alpha1.Pipeline{p}, nil, runs).Nodes {
			out[n.Label] = n.Phase
		}
		return out
	}
	require.Equal(t, map[string]string{"a": "Pending", "b": "Pending"}, phases(run("")))
	require.Equal(t, map[string]string{"a": "Pending", "b": "Pending"}, phases(run(v1alpha1.RunPending)))
	require.Equal(t, map[string]string{"a": "Succeeded", "b": "Running"},
		phases(run(v1alpha1.RunRunning, v1alpha1.NodeStatus{ID: "a", Phase: v1alpha1.NodeSucceeded})))
	require.Equal(t, map[string]string{"a": "idle", "b": "idle"}, phases(run(v1alpha1.RunFailed)))
	require.Equal(t, map[string]string{"a": "idle", "b": "idle"}, phases(nil))
}

// TestGraphRillNode: a rill node carries its rill and, once its
// Pipeline's newest Run resolved it, the pinned image; an image node its
// image.
func TestGraphRillNode(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	const ns = "cinelabs-dev"
	e.readyEnv("cinelabs", "dev", ns)
	p := &v1alpha1.Pipeline{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "flow"}}
	p.Spec.Nodes = []v1alpha1.Node{{ID: "a", Rill: "router@1.0.0"}, {ID: "b", Image: "busybox:1.36"}}
	require.NoError(t, e.c.Create(ctx, p))

	nodes := func() map[string]map[string]any {
		w := e.do("GET", "/api/projects/cinelabs/graph", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var g struct {
			Environments []struct {
				Nodes []map[string]any `json:"nodes"`
			} `json:"environments"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &g))
		out := map[string]map[string]any{}
		for _, n := range g.Environments[0].Nodes {
			out[n["id"].(string)] = n
		}
		return out
	}
	n := nodes()
	require.Equal(t, "router@1.0.0", n["flow/a"]["rill"])
	require.NotContains(t, n["flow/a"], "image", "not resolved yet")
	require.Equal(t, "busybox:1.36", n["flow/b"]["image"])
	require.NotContains(t, n["flow/b"], "rill")

	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "flow-1"},
		Spec: v1alpha1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: "flow"}}}
	require.NoError(t, e.c.Create(ctx, run))
	const pinned = "reg.example.com/org/router@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	run.Status.Resolved = []v1alpha1.ResolvedNode{{ID: "a", Rill: "router@1.0.0", Image: pinned}}
	require.NoError(t, e.c.Status().Update(ctx, run))
	n = nodes()
	require.Equal(t, "router@1.0.0", n["flow/a"]["rill"])
	require.Equal(t, pinned, n["flow/a"]["image"])
}
