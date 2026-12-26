package api

import (
	"net/http"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
)

// phaseIdle is the phase of a node no Run has reached, and of a queue with
// nothing running.
const phaseIdle = "idle"

// graphNode is a Pipeline's node (kind "node", id "<pipeline>/<node>") or
// a Queue (kind "queue", id "queue/<name>", pipeline the one its items
// run).
type graphNode struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Pipeline string `json:"pipeline"`
	Label    string `json:"label"`
	Phase    string `json:"phase"`
	// Rill is a rill node's <name>@<version>. Image is a node's image; for
	// a rill node the pinned image the newest Run of its Pipeline resolved
	// it to, left out until one has.
	Rill  string `json:"rill,omitempty"`
	Image string `json:"image,omitempty"`
}

type graphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type graphEnv struct {
	Name  string      `json:"name"`
	Nodes []graphNode `json:"nodes"`
	Edges []graphEdge `json:"edges"`
}

type graphView struct {
	Environments []graphEnv `json:"environments"`
}

// graph answers GET /api/projects/{name}/graph: every environment of the
// Project, in the order of its summary; one not Ready is listed empty.
func (a *api) graph(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !isLabel(name) {
		writeError(w, http.StatusNotFound, "no project %q", name)
		return
	}
	ctx := r.Context()
	var p v1alpha1.Project
	if err := a.Reader.Get(ctx, client.ObjectKey{Name: name}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "no project %s", name)
			return
		}
		writeAPIError(w, err)
		return
	}
	out := graphView{Environments: []graphEnv{}}
	for _, e := range summary(&p).Environments {
		s := readyStatus(&p, e.Name)
		if s == nil {
			out.Environments = append(out.Environments, buildGraph(e.Name, nil, nil, nil))
			continue
		}
		ns := client.InNamespace(s.Namespace)
		var pipelines v1alpha1.PipelineList
		if err := a.Reader.List(ctx, &pipelines, ns); err != nil {
			writeAPIError(w, err)
			return
		}
		var queues v1alpha1.QueueList
		if err := a.Reader.List(ctx, &queues, ns); err != nil {
			writeAPIError(w, err)
			return
		}
		var runs v1alpha1.RunList
		if err := a.Reader.List(ctx, &runs, ns); err != nil {
			writeAPIError(w, err)
			return
		}
		out.Environments = append(out.Environments, buildGraph(e.Name, pipelines.Items, queues.Items, runs.Items))
	}
	writeJSON(w, http.StatusOK, out)
}

// buildGraph is environment name's graph: each Pipeline's nodes, with an
// edge for each pair of nodes one of its edges joins, both ends existing
// (from the node whose output port feeds the input of the other; several
// ports between the same two nodes are one edge); each Queue, with an edge to
// the entry node of its Pipeline when that Pipeline exists and has nodes.
// A node's phase is its phase in the newest Run of its Pipeline, else
// that Run's phase while it is active (Pending or Running), else idle.
func buildGraph(name string, pipelines []v1alpha1.Pipeline, queues []v1alpha1.Queue, runs []v1alpha1.Run) graphEnv {
	g := graphEnv{Name: name, Nodes: []graphNode{}, Edges: []graphEdge{}}

	newest := map[string]*v1alpha1.Run{}
	runs = slices.Clone(runs)
	slices.SortFunc(runs, newestFirst)
	for i := range runs {
		if p := runs[i].Spec.PipelineRef.Name; newest[p] == nil {
			newest[p] = &runs[i]
		}
	}

	pipelines = slices.Clone(pipelines)
	slices.SortFunc(pipelines, func(x, y v1alpha1.Pipeline) int { return strings.Compare(x.Name, y.Name) })
	entry := map[string]string{} // pipeline → id of its entry node
	seen := map[graphEdge]bool{}
	addEdge := func(e graphEdge) {
		if !seen[e] {
			seen[e] = true
			g.Edges = append(g.Edges, e)
		}
	}
	for _, p := range pipelines {
		ids := map[string]bool{}
		for _, n := range p.Spec.Nodes {
			if n.ID == "" || ids[n.ID] {
				continue
			}
			ids[n.ID] = true
			gn := graphNode{ID: nodeID(p.Name, n.ID), Kind: "node", Pipeline: p.Name,
				Label: n.ID, Phase: nodePhase(newest[p.Name], n.ID), Rill: n.Rill, Image: n.Image}
			if n.Rill != "" && newest[p.Name] != nil {
				gn.Image = resolvedImage([]v1alpha1.Run{*newest[p.Name]}, p.Name, n.ID, n.Rill)
			}
			g.Nodes = append(g.Nodes, gn)
		}
		fed := map[string]bool{}
		for _, e := range p.Spec.Edges {
			if !ids[e.From] || !ids[e.To] {
				continue
			}
			fed[e.To] = true
			addEdge(graphEdge{From: nodeID(p.Name, e.From), To: nodeID(p.Name, e.To)})
		}
		// The entry node: the first node nothing feeds, else the first.
		for _, n := range p.Spec.Nodes {
			if ids[n.ID] && !fed[n.ID] {
				entry[p.Name] = nodeID(p.Name, n.ID)
				break
			}
		}
		if _, ok := entry[p.Name]; !ok && len(ids) > 0 {
			for _, n := range p.Spec.Nodes {
				if ids[n.ID] {
					entry[p.Name] = nodeID(p.Name, n.ID)
					break
				}
			}
		}
	}

	queues = slices.Clone(queues)
	slices.SortFunc(queues, func(x, y v1alpha1.Queue) int { return strings.Compare(x.Name, y.Name) })
	for _, q := range queues {
		n := graphNode{ID: "queue/" + q.Name, Kind: "queue", Label: q.Name, Phase: phaseIdle}
		if q.Spec.PipelineRef != nil {
			n.Pipeline = q.Spec.PipelineRef.Name
		}
		if q.Status.Running > 0 {
			n.Phase = string(v1alpha1.NodeRunning)
		}
		g.Nodes = append(g.Nodes, n)
		if to, ok := entry[n.Pipeline]; ok && n.Pipeline != "" {
			addEdge(graphEdge{From: n.ID, To: to})
		}
	}
	return g
}

func nodeID(pipeline, node string) string { return pipeline + "/" + node }

// nodePhase is node's phase in run; without one, the phase of an active
// run (Pending, as one not looked at yet is, or Running: the node's pods
// are being made), else idle.
func nodePhase(run *v1alpha1.Run, node string) string {
	if run == nil {
		return phaseIdle
	}
	for _, n := range run.Status.Nodes {
		if n.ID == node && n.Phase != "" {
			return string(n.Phase)
		}
	}
	switch run.Status.Phase {
	case "", v1alpha1.RunPending:
		return string(v1alpha1.NodePending)
	case v1alpha1.RunRunning:
		return string(v1alpha1.NodeRunning)
	}
	return phaseIdle
}

// readyStatus is the status of p's environment name when it is Ready with
// a namespace, else nil.
func readyStatus(p *v1alpha1.Project, name string) *v1alpha1.EnvironmentStatus {
	for i := range p.Status.Environments {
		s := &p.Status.Environments[i]
		if s.Name == name && s.Phase == v1alpha1.EnvironmentReady && s.Namespace != "" {
			return s
		}
	}
	return nil
}
